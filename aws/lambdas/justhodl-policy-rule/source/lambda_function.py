"""justhodl-policy-rule - Fed policy rule monitor, the way macro desks check whether the Fed is loose or tight: the Fed's rate against the
rates the classic rules would set from core inflation (PCE less food and energy) and the output gap (real GDP against the Congressional
Budget Office's potential GDP): John Taylor's 1993 rule, the balanced approach (double weight on the gap) and an inertial rule that moves
15% of the way each month, every month since 1990, with a test of whether a rate far from the rule came before the Fed moving that way.

Khalid, 2026-12-31 16:45 UTC: "Add all the professional tools that hedge funds and institutions use thats missinf from my system".
Sources: FRED (FEDFUNDS, PCEPILFE, GDPC1, GDPPOT; key already in the system) and the S&P 500 month by month from the Shiller data set
(datasets/s-and-p-500, PDDL). Daily; writes only on change.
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

import pr_build as B

ENGINE = "justhodl-policy-rule"
VERSION = "1.0.0"
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
DOC = "data/policy-rule.json"
STATE = "data/policy-rule/_state.json"
FRED = "https://api.stlouisfed.org/fred/series/observations?"
SPX_CSV = "https://raw.githubusercontent.com/datasets/s-and-p-500/main/data/data.csv"
UA = "Mozilla/5.0 (JustHodl policy rule)"
CREDIT = ("Sources: Federal Reserve Bank of St. Louis FRED (effective federal funds rate, core PCE price index from the BEA, real GDP from "
          "the BEA, potential GDP from the Congressional Budget Office); S&P 500 monthly from Robert Shiller's data (datasets/s-and-p-500, PDDL). "
          "Rules worked out and tested by JustHodl.")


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


def spx_months():
    with urllib.request.urlopen(urllib.request.Request(SPX_CSV, headers={"User-Agent": UA}), timeout=60) as r:
        text = r.read().decode("utf-8", "replace")
    out = {}
    for row in csv.DictReader(io.StringIO(text)):
        try:
            out[row["Date"][:7]] = float(row["SP500"])
        except (KeyError, ValueError, TypeError):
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
    ff, core, gdp, pot = (fred(s, key) for s in ("FEDFUNDS", "PCEPILFE", "GDPC1", "GDPPOT"))
    doc = B.build(ff, core, gdp, pot, spx_months(), now.date().isoformat())
    log("months %d, %.0f s; %s" % (len(doc["rows"]), time.time() - t0, doc["read"]))
    if event.get("dry"):
        return {"dry": True, "read": doc["read"], "now": doc["now"], "test": doc["test"], "years": doc["years"][-6:]}
    stamp = hashlib.sha256(json.dumps([doc["rows"][-3:], VERSION]).encode()).hexdigest()[:16]
    old = get_json(client, STATE) or {}
    if old.get("stamp") == stamp and not event.get("force"):
        log("nothing new")
        return {"ok": True, "unchanged": True}
    generated = now.isoformat(timespec="seconds")
    doc.update({"engine": ENGINE, "version": VERSION, "generated_at": generated, "credit": CREDIT,
                "note": "Taylor (1993): neutral real rate 2% + core inflation + half of inflation over 2% + half of the output gap. Balanced approach: the same with the whole output gap. Inertial: each month the rate moves 15% of the way to the Taylor rule. The newest quarter's output gap is carried until real GDP for it is published."})
    size = put_json(client, DOC, doc, max_age=1800)
    state = {"engine": ENGINE, "version": VERSION, "at": generated, "stamp": stamp, "doc_bytes": size, "elapsed_seconds": round(time.time() - t0, 1)}
    put_json(client, STATE, state, gz=False, max_age=300)
    log("wrote %d bytes" % size)
    return dict(state, ok=True)


def lambda_handler(event, context):
    return run(event, context)
