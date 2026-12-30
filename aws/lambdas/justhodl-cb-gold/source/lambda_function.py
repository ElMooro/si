"""justhodl-cb-gold - central bank gold holdings by country (Bloomberg's central bank gold data, for JustHodl).

Khalid, 2026-12-30 14:41 UTC: "Keep adding whatever data and tools my system is missing from bloomberg". Data already in the system:
  the IMF International Liquidity table that justhodl-imf-full banks each week and justhodl-national-stats turns into series
  (data/warm/natstats/ns-imf-money/series.json.gz): gold held in reserves in fine troy ounces for every country and region,
  monthly since 1950, and reserves with and without gold in US dollars (for gold's share of reserves and a gold price).
Runs daily after national-stats; writes only when the bank has changed. Writes data/cb-gold.json.
"""
from __future__ import annotations

from datetime import datetime, timezone
import gzip
import json
import os
import time

import cg_build as B

ENGINE = "justhodl-cb-gold"
VERSION = "1.0.0"
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
SRC = "data/warm/natstats/ns-imf-money/series.json.gz"
DOC = "data/cb-gold.json"
STATE = "data/cb-gold/_state.json"
SOURCE = [{"name": "IMF International Financial Statistics, International Liquidity: gold held in reserves (fine troy ounces), total reserves with and without gold",
           "url": "https://data.imf.org/"}]


def s3():
    import boto3
    return boto3.client("s3")


def get_raw(client, key):
    o = client.get_object(Bucket=BUCKET, Key=key)
    raw = o["Body"].read()
    return (gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw), o.get("ETag", "").strip('"')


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
    raw, etag = get_raw(client, SRC)
    try:
        old = json.loads(get_raw(client, STATE)[0])
    except Exception:  # noqa: BLE001
        old = {}
    if old.get("source_etag") == etag and old.get("version") == VERSION and not event.get("force"):
        log("bank unchanged since %s; nothing new" % old.get("at"))
        return {"ok": True, "unchanged": True}
    bank = json.loads(raw)
    rows = bank.get("series") or []
    del raw
    gold = B.pick_series(rows)
    mv = B.usd_series(rows, "TRGMV_REVS_USD")
    ex = B.usd_series(rows, "RXF11_REVS_USD")
    del rows, bank
    log("gold series %d, market value %d, without gold %d" % (len(gold), len(mv), len(ex)))
    if "G001" not in gold or len(gold) < 80:
        raise RuntimeError("gold series missing: %d" % len(gold))
    doc = B.build(gold, mv, ex, now.date())
    generated = now.isoformat(timespec="seconds")
    doc.update({"engine": ENGINE, "version": VERSION, "generated_at": generated, "source": SOURCE,
                "note": "Holdings are what each central bank (or its government) reports to the IMF as gold held in reserves, in fine troy ounces, shown in tonnes. Countries report at different speeds, so each row says its own month. The gold price is worked out from countries' reserves at market value, not read from a market."})
    if event.get("dry"):
        return {"dry": True, "read": doc["read"], "test": (doc.get("test") or {}).get("verdict")}
    size = put_json(client, DOC, doc, max_age=1800)
    state = {"engine": ENGINE, "version": VERSION, "at": generated, "source_etag": etag, "doc_bytes": size, "countries": len(doc["countries"]),
             "elapsed_seconds": round(time.time() - t0, 1)}
    put_json(client, STATE, state, gz=False, max_age=300)
    log("wrote %d bytes in %.1f s; %s" % (size, time.time() - t0, doc["read"]))
    return dict(state, ok=True)


def lambda_handler(event, context):
    return run(event, context)
