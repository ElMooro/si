"""justhodl-fund-style - returns-based style analysis (Sharpe, 1992), the way institutional fund analysts check what a fund or a stock
really behaves like: every liquid US fund's and every S&P 500 stock's last three years of monthly returns explained by a mix of 13 plain
index funds (US large and small, value and growth, markets abroad, Treasuries short and long, company bonds, high yield, gold, property,
commodities), the drift of the most traded funds' mix over ten years, and how well a three-year mix explained the following year.

Khalid, 2026-12-31 16:45 UTC: "Add all the professional tools that hedge funds and institutions use thats missinf from my system". Built
from his private Sharadar bank's month-end prices (personal use): only the fitted weights and fit statistics leave it, never a price.
Runs daily and works only when the bank's month-end file has a new month.
"""
from __future__ import annotations

from datetime import datetime, timezone
import gzip
import json
import os
import time

import fs_build as B

ENGINE = "justhodl-fund-style"
VERSION = "1.1.0"   # 1.1.0: performance against the S&P 500 (capture, beta, alpha, information and Sortino ratios, falls) + capture test
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
DOC = "data/fund-style.json"
STATE = "data/fund-style/_state.json"
CREDIT = "Fitted by JustHodl from month-end prices in Khalid's Sharadar history (personal use): weights and fit statistics only, no licensed prices."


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


def run(event=None, context=None, log=print):
    event = event or {}
    t0 = time.time()
    client = s3()
    now = datetime.now(timezone.utc)
    sfp = get_json(client, "sharadar-bank/m/sfp.json.gz") or {}
    old = get_json(client, STATE) or {}
    stamp = "%s|%s" % (sfp.get("as_of"), VERSION)
    if old.get("stamp") == stamp and not event.get("force") and not event.get("dry"):
        log("no new month (%s)" % sfp.get("as_of"))
        return {"ok": True, "unchanged": True}
    sep = (get_json(client, "sharadar-bank/m/sep.json.gz") or {}).get("t") or {}
    members = (get_json(client, "sharadar-bank/sp500.json") or {}).get("current") or []
    if len(sfp.get("t") or {}) < 500 or len(members) < 400:
        raise RuntimeError("the Sharadar month-end files are not there or too small")
    doc = B.build(sfp["t"], sep, members, now.date().isoformat())
    doc["read"] = B.read_line(doc)
    log("funds %d, stocks %d, drift %d, %.0f s; %s" % (doc["counts"]["funds"], doc["counts"]["stocks"], len(doc["drift"]), time.time() - t0, doc["read"]))
    if event.get("dry"):
        return {"dry": True, "read": doc["read"], "counts": doc["counts"], "test": doc["test"], "month": doc["month"],
                "sample": {t: doc["rows"].get(t) for t in ("SPY", "QQQ", "TLT", "ARKK", "SCHD", "AAPL", "XOM")}, "active": doc["active"][:15]}
    generated = now.isoformat(timespec="seconds")
    doc.update({"engine": ENGINE, "version": VERSION, "generated_at": generated, "credit": CREDIT, "bank_as_of": sfp.get("as_of"),
                "note": "Each weight is the share of a plain index fund in the mix that best matches the fund's or stock's monthly returns over three years (weights at least zero, adding to 100%). Fit (R squared) is the share of the monthly moves the mix explains; tracking is how far the two drift apart in a year."})
    size = put_json(client, DOC, doc, max_age=3600)
    state = {"engine": ENGINE, "version": VERSION, "at": generated, "stamp": stamp, "doc_bytes": size, "month": doc["month"], "elapsed_seconds": round(time.time() - t0, 1)}
    put_json(client, STATE, state, gz=False, max_age=300)
    log("wrote %d bytes" % size)
    return dict(state, ok=True)


def lambda_handler(event, context):
    return run(event, context)
