"""justhodl-ticker-views - everything JustHodl says about one ticker, in one place: for every stock and fund, each engine's current word
(picking models, combined score, earnings drift, sell rules, booms and busts ahead, best trades, regime board, opportunity finder, asset
picker, most explosive, where to hide, fund style and performance, risk and reward, ETF ownership), each beside that engine's own test
record from the tool verdicts engine. Shown on the symbol page (symbol.html?tab=views, tab=peers) and for each holding of his saved book.

Khalid, 2027-01-01 17:00 UTC: "add any features that would enhance my system", and 17:03 UTC: "Also all the important and popular
fetaures from these platforms to my system" (research platforms' company tearsheets). Reads only documents other engines publish in the
bucket; copies no price. Daily; writes only on change.
"""
from __future__ import annotations

from datetime import datetime, timezone
import gzip
import hashlib
import json
import os
import time

import tk_build as B

ENGINE = "justhodl-ticker-views"
VERSION = "1.1.0"
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
PREFIX = "data/ticker-views/"
STATE = "data/ticker-views/_state.json"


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


def clean(o):
    """drop NaN and infinities so the JSON stays valid"""
    if isinstance(o, float):
        return o if o == o and abs(o) != float("inf") else None
    if isinstance(o, dict):
        return {k: clean(v) for k, v in o.items()}
    if isinstance(o, list):
        return [clean(v) for v in o]
    return o


def run(event=None, context=None, log=print):
    event = event or {}
    t0 = time.time()
    client = s3()
    now = datetime.now(timezone.utc)
    docs, missing = {}, []
    for k, key in B.SOURCES.items():
        d = get_json(client, key)
        if d is None:
            missing.append(key)
        docs[k] = d or {}
    index, shards = B.build(docs, now.date().isoformat())
    index = clean(index)
    shards = {k: clean(v) for k, v in shards.items()}
    log("tickers %d in %d shards, missing %s, %.0f s" % (index["tickers"], len(shards), missing, time.time() - t0))
    if event.get("dry"):
        pick = {t: shards.get(B.shard(t), {}).get(t) for t in ("NVDA", "SPY", "XLU", "AAPL")}
        return {"dry": True, "tickers": index["tickers"], "missing": missing, "tools": index["tools"], "sample": pick}
    stamp = hashlib.sha256(json.dumps([shards, VERSION], sort_keys=True).encode()).hexdigest()[:16]
    old = get_json(client, STATE) or {}
    if old.get("stamp") == stamp and not event.get("force"):
        log("nothing new")
        return {"ok": True, "unchanged": True}
    generated = now.isoformat(timespec="seconds")
    index.update({"engine": ENGINE, "version": VERSION, "generated_at": generated, "missing": missing,
                  "note": "Each view is the engine's own reading today; the lean counts only engines whose own test passed (proven) or that cut risk. A lean is not a forecast."})
    size = 0
    for k, v in shards.items():
        size += put_json(client, PREFIX + "%s.json" % k, {"generated_at": generated, "t": v}, max_age=1800)
    size += put_json(client, PREFIX + "index.json", index, max_age=1800)
    state = {"engine": ENGINE, "version": VERSION, "at": generated, "stamp": stamp, "tickers": index["tickers"], "bytes": size, "elapsed_seconds": round(time.time() - t0, 1)}
    put_json(client, STATE, state, gz=False, max_age=300)
    log("wrote %d bytes" % size)
    return dict(state, ok=True)


def lambda_handler(event, context):
    return run(event, context)
