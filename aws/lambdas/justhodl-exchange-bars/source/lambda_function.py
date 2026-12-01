"""justhodl-exchange-bars - the daily bars Massive is asked for that the FMP price bank does not keep.

Nine coins and three currency crosses are asked of Massive (Polygon) as X:<coin> and C:<pair>.  Massive is about to close
the account (Khalid, 2026-11-29; 2026-12-01: "Crypto and currencies").  The FMP price bank keeps most pairs and every
index, but not these.  Once a day, after the UTC day has ended, this engine asks FMP - the subscription already paid
for - for each symbol the price bank lacks, and keeps its finished days in the price bank's own shape:

    data/warm/exchange-bars/<SYMBOL>.json.gz        [{"date", "open", "high", "low", "close", "volume"}, ...] newest first
    data/warm/exchange-bars/manifest.json           what is kept, through which day, what the last run did

A symbol the price bank itself keeps (fresh) is left to it.  The first run takes the history since 2015; every later
run asks only for the last days.  The day still running is never kept.  aws/shared/massive_standin.py reads this
folder when the price bank has no file, so a request for X:BTCUSD or C:AUDJPY is answered without Massive.

Events:  {}                       the daily run
         {"dry_run": true}        read, build and check; write nothing; return the summary
         {"symbols": [...]}       these symbols instead of the list
"""
from datetime import datetime, timedelta, timezone
import gzip
import json
import os
import time
import urllib.error
import urllib.request

import boto3
from managed_secret import managed_secret

import xb_build as B

ENGINE = "justhodl-exchange-bars"
S3_BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
ROOT = "data/warm/exchange-bars/"
MANIFEST = ROOT + "manifest.json"
PRICE_BANK = "data/warm/fmp/historical-price-eod-full/"
FMP = "https://financialmodelingprep.com/stable/historical-price-eod/full?symbol=%s&from=%s&to=%s&apikey=%s"
FRESH_DAYS = 4              # the price bank's own file counts as kept when its newest day is this recent
GAP_S = 0.4
BUDGET_S = 200

s3 = boto3.client("s3")


def _get(key):
    try:
        body = s3.get_object(Bucket=S3_BUCKET, Key=key)["Body"].read()
    except Exception:                                # noqa: BLE001
        return None
    try:
        return json.loads(gzip.decompress(body) if body[:2] == b"\x1f\x8b" else body)
    except Exception:                                # noqa: BLE001
        return None


def _put(key, doc, gz=True):
    raw = json.dumps(doc, separators=(",", ":") if gz else None, indent=None if gz else 1).encode()
    extra = {"ContentEncoding": "gzip"} if gz else {}
    s3.put_object(Bucket=S3_BUCKET, Key=key, Body=gzip.compress(raw, 6) if gz else raw, ContentType="application/json", CacheControl="no-store", **extra)


def ask(symbol, lo, hi, key):
    """(payload, None) or (None, why).  The address carries the key and is never printed, logged or returned."""
    req = urllib.request.Request(FMP % (symbol, lo, hi, key), headers={"User-Agent": "JustHodl-exchange-bars/1.0"})
    try:
        with urllib.request.urlopen(req, timeout=20) as resp:
            return json.loads(resp.read()), None
    except urllib.error.HTTPError as exc:
        return None, "HTTP %s" % exc.code
    except Exception as exc:                         # noqa: BLE001
        return None, type(exc).__name__


def lambda_handler(event, context):
    event = event if isinstance(event, dict) else {}
    dry = bool(event.get("dry_run"))
    started = time.time()
    now = datetime.now(timezone.utc)
    today = now.date().isoformat()
    asked = event.get("symbols")
    symbols = [str(s).upper() for s in asked][:40] if isinstance(asked, list) and asked else list(B.SYMBOLS)
    key = managed_secret(("FMP_KEY", "FMP_API_KEY"), ("/justhodl/fmp/api-key",))
    out, calls = {}, 0
    for symbol in symbols:
        rec = {}
        out[symbol] = rec
        if time.time() - started > BUDGET_S:
            rec["waiting"] = "the run's time was up"
            continue
        theirs = _get(PRICE_BANK + symbol + ".json.gz")
        newest_theirs = max((str(r.get("date"))[:10] for r in theirs if isinstance(r, dict) and r.get("date")), default=None) if isinstance(theirs, list) else None
        if newest_theirs and newest_theirs >= (now - timedelta(days=FRESH_DAYS)).date().isoformat():
            rec["left_to_the_price_bank"] = newest_theirs
            continue
        kept = _get(ROOT + symbol + ".json.gz")
        kept = kept if isinstance(kept, list) else None
        newest = max((r["date"] for r in kept), default=None) if kept else None
        fresh, why = {}, None
        for lo, hi in B.windows(newest, today):
            payload, why = ask(symbol, lo, hi, key)
            calls += 1
            time.sleep(GAP_S)
            if payload is None:
                break
            got = B.rows_of(payload, symbol)
            fresh.update(got)
            if not got:
                break                                # nothing older: the history starts here
        if why and not fresh:
            rec["not_read"] = why
            continue
        doc, added, changed = B.merge(kept, fresh, today)
        refused = B.check(doc, kept)
        rec.update({"days": len(doc), "first": doc[-1]["date"] if doc else None, "newest": doc[0]["date"] if doc else None, "added": added, "changed": changed})
        if refused:
            rec["refused"] = refused
            continue
        if not dry and (added or changed):
            _put(ROOT + symbol + ".json.gz", doc)
            rec["written"] = True
    summary = {"engine": ENGINE, "version": B.VERSION, "generated_at": now.isoformat(timespec="seconds"), "dry_run": dry, "symbols": out,
               "fmp_requests": calls, "seconds": round(time.time() - started, 1)}
    if not dry:
        _put(MANIFEST, {"schema": "exchange-bars-manifest.v1", "engine": ENGINE, "version": B.VERSION, "generated_at": summary["generated_at"],
                        "what": "Finished daily bars of the coins and currency crosses Massive is asked for and the FMP price bank does not keep, from FMP, in the price bank's own shape.",
                        "source": "fmp:historical-price-eod/full", "symbols": out, "last_run": {"fmp_requests": calls, "seconds": summary["seconds"]}}, gz=False)
    print("[exchange-bars] %s" % json.dumps({"version": B.VERSION, "dry_run": dry, "fmp_requests": calls, "seconds": summary["seconds"],
                                             "written": sorted(s for s, v in out.items() if v.get("written")), "not": sorted(s for s, v in out.items() if v.get("not_read") or v.get("refused"))}))
    return summary
