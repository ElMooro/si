"""justhodl-world-confidence - consumer and business confidence in every country, the way Bloomberg's confidence monitors show them: each
country's latest reading ranked against its own history since 2001 (the surveys use different scales), the change over 3 and 12 months,
where business and consumers disagree, the stock market over 12 months, the world month by month (the middle country and the share in
its gloomiest fifth) and a test of whether gloomy consumers came before better stock markets.

Khalid, 2026-12-31 02:55 UTC: "Keep adding all the bloomberg tools to my system . The ones missing from my system". Reads only what the
system already keeps: the cycle feature store (data/cycle/features.json.gz from justhodl-cycle-features: OECD Key Economic Indicators,
CC BY 4.0) and the index bank the Global markets desk keeps (only percentage moves are published). Daily after the feature store;
writes only on change.
"""
from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import gzip
import hashlib
import json
import os
import time

import cf_build as B

ENGINE = "justhodl-world-confidence"
VERSION = "1.0.0"
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
DOC = "data/world-confidence.json"
STATE = "data/world-confidence/_state.json"
FEATURES = "data/cycle/features.json.gz"
IDX = "data/warm/fmp/historical-price-eod-full/%s.json.gz"
CREDIT = "Source: OECD Key Economic Indicators, consumer and business confidence (CC BY 4.0), as kept by the JustHodl cycle feature store. Ranked and tested by JustHodl."
SOURCE = [{"name": "OECD Key Economic Indicators (consumer and business confidence)", "url": "https://data-explorer.oecd.org/"},
          {"name": "Global business cycle (the cycle feature store)", "url": "/global-cycle.html"}]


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
    body = json.dumps(obj, separators=(",", ":"), allow_nan=False, ensure_ascii=False).encode()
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
    store = get_json(client, FEATURES) or {}
    months = (store.get("grid") or {}).get("months") or []
    feats = {c: (x.get("features") or {}) for c, x in (store.get("countries") or {}).items()}
    if len(months) < 120 or len(feats) < 20:
        raise RuntimeError("the cycle feature store is not there or too small (%d months, %d countries)" % (len(months), len(feats)))

    def closes(item):
        c, sym = item
        d = get_json(client, IDX % sym)
        return c, B.month_closes(d if isinstance(d, list) else [])
    with ThreadPoolExecutor(8) as pool:
        px = {c: v for c, v in pool.map(closes, B.INDEX.items()) if len(v) >= 24}
    doc = B.build(months, feats, px, now.date())
    log("countries %d, stock indexes %d, %.0f s" % (doc["counts"]["countries"], len(px), time.time() - t0))
    stamp = hashlib.sha256(json.dumps([doc["newest"], [(r["c"], (r["cons"] or {}).get("v"), (r["bus"] or {}).get("v"), r["stock12"]) for r in doc["rows"]], VERSION]).encode()).hexdigest()[:16]
    if event.get("dry"):
        return {"dry": True, "read": doc["read"], "counts": doc["counts"], "test": doc["test"], "newest": doc["newest"], "world": doc["world"][-3:], "rows": doc["rows"][:8]}
    old = get_json(client, STATE) or {}
    if old.get("stamp") == stamp and not event.get("force"):
        log("nothing new")
        return {"ok": True, "unchanged": True}
    generated = now.isoformat(timespec="seconds")
    doc.update({"engine": ENGINE, "version": VERSION, "generated_at": generated, "source": SOURCE, "credit": CREDIT, "store_at": store.get("generated_at"),
                "note": "Each country's survey has its own scale, so readings are ranked within the country's own history since 2001 (0 = gloomiest, 100 = most cheerful). Stock markets are each country's main index in its own currency, price only."})
    size = put_json(client, DOC, doc, max_age=1800)
    state = {"engine": ENGINE, "version": VERSION, "at": generated, "stamp": stamp, "doc_bytes": size, "newest": doc["newest"], "elapsed_seconds": round(time.time() - t0, 1)}
    put_json(client, STATE, state, gz=False, max_age=300)
    log("wrote %d bytes; %s" % (size, doc["read"]))
    return dict(state, ok=True)


def lambda_handler(event, context):
    return run(event, context)
