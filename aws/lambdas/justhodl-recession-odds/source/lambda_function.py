"""justhodl-recession-odds - US recession odds, the way macro desks read them: the chance of a recession within 12 months from the yield
curve on the New York Fed's published model (10-year less 3-month Treasury spread), the Sahm rule on the jobless rate, and JustHodl's own
model on both, re-fitted each year on what was known then, every month since 1960, scored against the recessions that followed (NBER).

Khalid, 2026-12-31 16:45 UTC: "Add all the professional tools that hedge funds and institutions use thats missinf from my system".
Sources: FRED (GS10, TB3MS, UNRATE, USREC; key already in the system). Daily; writes only on change.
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
import urllib.parse
import urllib.request

import ro_build as B

ENGINE = "justhodl-recession-odds"
VERSION = "1.0.0"
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
DOC = "data/recession-odds.json"
STATE = "data/recession-odds/_state.json"
FRED = "https://api.stlouisfed.org/fred/series/observations?"
UA = "Mozilla/5.0 (JustHodl recession odds)"
CREDIT = ("Sources: Federal Reserve Bank of St. Louis FRED (10-year Treasury yield and 3-month Treasury bill rate from the Federal Reserve "
          "Board, jobless rate from the BLS, recession months from the NBER); yield-curve model as published by the Federal Reserve Bank of New York. "
          "Own model fitted and scored by JustHodl.")


def secret(names, params):
    try:
        from managed_secret import managed_secret
        v = managed_secret(names, params)
        if v:
            return v
    except Exception:  # noqa: BLE001
        pass
    import boto3
    for p in params:
        try:
            return boto3.client("ssm", region_name="us-east-1").get_parameter(Name=p, WithDecryption=True)["Parameter"]["Value"]
        except Exception:  # noqa: BLE001
            continue
    return None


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


def fred(sid, key):
    with urllib.request.urlopen(urllib.request.Request(FRED + urllib.parse.urlencode({"series_id": sid, "api_key": key, "file_type": "json"}), headers={"User-Agent": UA}), timeout=90) as r:
        d = json.loads(r.read())
    out = {}
    for o in d.get("observations") or []:
        try:
            out[o["date"][:7]] = float(o["value"])
        except (TypeError, ValueError, KeyError):
            continue
    return out


def run(event=None, context=None, log=print):
    event = event or {}
    t0 = time.time()
    client = s3()
    now = datetime.now(timezone.utc)
    key = secret(["fred"], ["/justhodl/fred/api-key"])
    if not key:
        raise RuntimeError("no FRED key")
    g10, tb3, ur, rec = (fred(s, key) for s in ("GS10", "TB3MS", "UNRATE", "USREC"))
    spread = {m: g10[m] - tb3[m] for m in g10 if m in tb3}
    doc = B.build(spread, ur, {m: int(v) for m, v in rec.items()}, now.date().isoformat())
    log("months %d, %.0f s; %s" % (len(doc["rows"]), time.time() - t0, doc["read"]))
    if event.get("dry"):
        return {"dry": True, "read": doc["read"], "now": doc["now"], "score": doc["score"], "leads": doc["leads"], "own_model": doc["own_model"]}
    stamp = hashlib.sha256(json.dumps([doc["rows"][-3:], VERSION]).encode()).hexdigest()[:16]
    old = get_json(client, STATE) or {}
    if old.get("stamp") == stamp and not event.get("force"):
        log("nothing new")
        return {"ok": True, "unchanged": True}
    generated = now.isoformat(timespec="seconds")
    doc.update({"engine": ENGINE, "version": VERSION, "generated_at": generated, "credit": CREDIT,
                "note": "New York Fed model: chance = normal distribution at (-0.5333 - 0.6330 x spread), spread = 10-year yield less 3-month bill rate, monthly average (the bank uses the bill's bond-equivalent yield; FRED's bill rate is on a discount basis, a small difference). Sahm rule: the 3-month average jobless rate 0.5 points or more above its lowest of the past year. JustHodl's model is a probit on both, re-fitted each January on months whose next 12 months were known."})
    size = put_json(client, DOC, doc, max_age=1800)
    state = {"engine": ENGINE, "version": VERSION, "at": generated, "stamp": stamp, "doc_bytes": size, "elapsed_seconds": round(time.time() - t0, 1)}
    put_json(client, STATE, state, gz=False, max_age=300)
    log("wrote %d bytes" % size)
    return dict(state, ok=True)


def lambda_handler(event, context):
    return run(event, context)
