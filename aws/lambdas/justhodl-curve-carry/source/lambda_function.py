"""justhodl-curve-carry - Treasury carry and roll-down, the way rates desks rank maturities: what each Treasury maturity earns over
three-month money in three months if the yield curve holds still (its yield, plus rolling down to a shorter maturity, less funding), how
far yields can rise before that is lost, every month since 1972, and a test of whether more carry and roll-down earned more.

Khalid, 2026-12-31 16:45 UTC: "Add all the professional tools that hedge funds and institutions use thats missinf from my system".
Source: the Federal Reserve Board's fitted US Treasury zero-coupon curve (Gurkaynak, Sack and Wright; feds200628.csv, Nelson-Siegel-Svensson
parameters every trading day since 1961), public. Daily; writes only on change.
"""
from __future__ import annotations

from datetime import datetime, timezone
import csv
import gzip
import hashlib
import io
import json
import os
import time
import urllib.request

import cc_build as B

ENGINE = "justhodl-curve-carry"
VERSION = "1.0.1"
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
DOC = "data/curve-carry.json"
STATE = "data/curve-carry/_state.json"
GSW = "https://www.federalreserve.gov/data/yield-curve-tables/feds200628.csv"
UA = "Mozilla/5.0 (JustHodl curve carry)"
CREDIT = ("Source: Board of Governors of the Federal Reserve System, the US Treasury yield curve fitted by Refet Gurkaynak, Brian Sack and "
          "Jonathan Wright (2007), daily Nelson-Siegel-Svensson parameters. Carry, roll-down, breakevens and tests worked out by JustHodl.")


def s3():
    import boto3
    return boto3.client("s3")


def get_json(client, key):
    try:
        raw = client.get_object(Bucket=BUCKET, Key=key)["Body"].read()
        return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)
    except Exception:  # noqa: BLE001
        return None


def put_json(client, key, obj, gz=True, max_age=3600):
    body = json.dumps(obj, separators=(",", ":"), allow_nan=False).encode()
    extra = {"ContentType": "application/json", "CacheControl": "max-age=%d" % max_age}
    if gz:
        body = gzip.compress(body, 6)
        extra["ContentEncoding"] = "gzip"
    client.put_object(Bucket=BUCKET, Key=key, Body=body, **extra)
    return len(body)


def read_curve(text):
    """feds200628.csv -> [[YYYY-MM-DD, [b0, b1, b2, b3, t1, t2]], ...] in order"""
    lines = text.splitlines()
    i = next(k for k, x in enumerate(lines) if x.startswith("Date"))
    head = next(csv.reader([lines[i]]))
    w = [head.index(x) for x in ("Date", "BETA0", "BETA1", "BETA2", "BETA3", "TAU1", "TAU2")]

    def num(x):
        try:
            v = float(x)
            return v if v == v and abs(v) < 1e6 and v != -999.99 else None
        except (TypeError, ValueError):
            return None
    out = []
    for r in csv.reader(io.StringIO("\n".join(lines[i + 1:]))):
        if not r or len(r) <= max(w) or len(r[w[0]]) != 10:
            continue
        p = [num(r[j]) for j in w[1:]]
        if p[0] is None:
            continue
        out.append([r[w[0]], p])
    out.sort()
    return out


def fetch():
    last = None
    for k in range(3):
        try:
            with urllib.request.urlopen(urllib.request.Request(GSW, headers={"User-Agent": UA}), timeout=120) as r:
                return r.read().decode("latin-1")
        except Exception as e:  # noqa: BLE001
            last = e
            time.sleep(5 + 10 * k)
    raise last


def run(event=None, context=None, log=print):
    event = event or {}
    t0 = time.time()
    client = s3()
    now = datetime.now(timezone.utc)
    days = read_curve(fetch())
    log("curve days %d, %s to %s" % (len(days), days[0][0] if days else None, days[-1][0] if days else None))
    doc = B.build(days, now.date().isoformat())
    if not doc:
        raise RuntimeError("no curve")
    log("%.0f s; %s" % (time.time() - t0, doc["read"]))
    if event.get("dry"):
        return {"dry": True, "read": doc["read"], "now": doc["now"], "test": doc["test"], "day": doc["day"]}
    stamp = hashlib.sha256(json.dumps([doc["day"], doc["now"], VERSION]).encode()).hexdigest()[:16]
    old = get_json(client, STATE) or {}
    if old.get("stamp") == stamp and not event.get("force"):
        log("nothing new")
        return {"ok": True, "unchanged": True}
    generated = now.isoformat(timespec="seconds")
    doc.update({"engine": ENGINE, "version": VERSION, "generated_at": generated, "credit": CREDIT,
                "note": "Carry and roll-down of an n-year zero-coupon Treasury over three months: (n x its yield - (n - 0.25) x the (n - 0.25)-year yield - 0.25 x the three-month yield) / 0.25, % a year, on today's curve. Breakeven: how many basis points all yields can rise in three months before it is lost. The fitted curve is weakest under one year, so the funding rate is the curve's own three-month point."})
    size = put_json(client, DOC, doc, max_age=1800)
    state = {"engine": ENGINE, "version": VERSION, "at": generated, "stamp": stamp, "day": doc["day"], "doc_bytes": size, "elapsed_seconds": round(time.time() - t0, 1)}
    put_json(client, STATE, state, gz=False, max_age=300)
    log("wrote %d bytes" % size)
    return dict(state, ok=True)


def lambda_handler(event, context):
    return run(event, context)
