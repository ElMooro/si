"""justhodl-actions-index - every listed ticker's dividends and splits as one document each, on the stand-in's shelf.

Massive (Polygon) is about to close the account (Khalid, 2026-11-29; 2026-12-01: "Keep finishing the work to cover all
massive").  Three engines ask it for a ticker's dividends and one for its splits.  The warehouse holds those rows, but
by MONTH (the Polygon bank, 2.1 million rows): not something an engine can be answered from.  Once a day this engine
reads the months and keeps, for every ticker on the list of US listings:

    data/warm/massive-standin/dividends/<TICKER>.json.gz     {"ticker", "complete": true, "results": [...], "sources": [...]}
    data/warm/massive-standin/splits/<TICKER>.json.gz        the same
    data/warm/massive-standin/_index/actions-state.json.gz   one fingerprint a document, so only a changed one is written
    data/warm/massive-standin/_index/actions-manifest.json   what is kept and what the last run did

aws/shared/massive_standin.py (1.1.0, in 119 engines) answers /v3/reference/dividends?ticker= and /splits?ticker= from
these documents the day Massive refuses.  No provider is asked: this engine reads the bucket only.  While Massive feeds
the Polygon bank, a document is Massive's own rows.  When the bank's newest month has gone unwritten for three days,
FMP's calendar months (already banked) add the rows dated after that day.

A run that reads too few month files, too short a list, or far fewer rows than the run before writes nothing.

Events:  {}                    the daily run
         {"dry_run": true}     read and build; write nothing; return the summary (and, with "show": [tickers], their documents)
"""
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import gc
import gzip
import json
import os
import re
import time

import boto3
from botocore.config import Config

import ai_build as B

ENGINE = "justhodl-actions-index"
S3_BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
SHELF = "data/warm/massive-standin/"
STATE = SHELF + "_index/actions-state.json.gz"
MANIFEST = SHELF + "_index/actions-manifest.json"
RECENT = SHELF + "splits-recent/latest.json.gz"          # the whole market's recent splits as one list (1.1.0)
BANK = "data/warm/polygon-bank/"
FMP_BANK = "data/warm/fmp/"
LISTS = (SHELF + "tickers-stocks-active/latest.json.gz", BANK + "tickers-stocks-active/latest.json.gz")
MONTH_RE = re.compile(r"/(\d{4}-\d{2})\.json(?:\.gz)?$")
READERS, WRITERS = 12, 24

s3 = boto3.client("s3", config=Config(max_pool_connections=32, retries={"max_attempts": 4, "mode": "standard"}))


def _get(key):
    try:
        body = s3.get_object(Bucket=S3_BUCKET, Key=key)["Body"].read()
        return json.loads(gzip.decompress(body) if body[:2] == b"\x1f\x8b" else body)
    except Exception:                                # noqa: BLE001
        return None


def _put(key, raw, gz=True):
    extra = {"ContentEncoding": "gzip"} if gz else {}
    s3.put_object(Bucket=S3_BUCKET, Key=key, Body=gzip.compress(raw, 6) if gz else raw, ContentType="application/json", CacheControl="no-store", **extra)


def _months(prefix):
    """[(month, key, written)] of the month files under a folder, oldest first."""
    out, token = [], None
    while True:
        kw = {"Bucket": S3_BUCKET, "Prefix": prefix, "MaxKeys": 1000}
        if token:
            kw["ContinuationToken"] = token
        page = s3.list_objects_v2(**kw)
        for obj in page.get("Contents", []):
            m = MONTH_RE.search(obj["Key"])
            if m:
                out.append((m.group(1), obj["Key"], obj["LastModified"]))
        token = page.get("NextContinuationToken")
        if not token:
            return sorted(out)


def _listed():
    """The tickers on the list of US listings (a top-up bank's list first, then the Polygon bank's), and where it came from."""
    for key in LISTS:
        rows = B.rows_of(_get(key))
        tickers = {str(r.get("ticker")) for r in rows if r.get("ticker") and r.get("active", True)}
        if len(tickers) >= B.MIN_LISTED:
            return tickers, key
    return set(), None


def build(what, wanted, today):
    """({ticker: document}, account) for dividends or splits."""
    months = _months(BANK + what + "/")
    by_ticker, read = {}, 0
    with ThreadPoolExecutor(READERS) as pool:
        for doc in pool.map(lambda m: _get(m[1]), months):
            if doc is not None:
                read += 1
                B.collect(what, B.rows_of(doc), wanted, by_ticker)
    newest = max((w for _, _, w in months), default=None)
    newest_day = newest.astimezone(timezone.utc).date() if newest else None
    account = {"months": len(months), "months_read": read, "bank_last_written": newest.isoformat(timespec="minutes") if newest else None,
               "rows_from_the_bank": sum(len(v) for v in by_ticker.values()), "frozen": B.frozen(newest_day, today), "rows_from_fmp": 0}
    if account["frozen"] and newest_day:
        first = newest_day.isoformat()[:7]
        for month, key, _ in _months(FMP_BANK + B.FMP_SET[what] + "/"):
            if month >= first:
                account["rows_from_fmp"] += B.top_up(what, by_ticker, B.rows_of(_get(key)), wanted, newest_day)
    docs = {t: B.document(what, t, by_ticker.get(t, [])) for t in wanted}
    account.update({"tickers": len(docs), "with_rows": sum(1 for d in docs.values() if d["results"]), "rows": sum(len(d["results"]) for d in docs.values())})
    return docs, account


def lambda_handler(event, context):
    event = event if isinstance(event, dict) else {}
    dry, started = bool(event.get("dry_run")), time.time()
    now = datetime.now(timezone.utc)
    wanted, list_key = _listed()
    state = _get(STATE) or {}
    before = _get(MANIFEST) or {}
    summary = {"engine": ENGINE, "version": B.VERSION, "generated_at": now.isoformat(timespec="seconds"), "dry_run": dry,
               "listed": len(wanted), "list": list_key, "sets": {}, "not_written": []}
    new_state = {"version": B.VERSION}
    for what in ("dividends", "splits"):
        docs, account = build(what, wanted, now.date()) if wanted else ({}, {"months_read": 0, "rows": 0})
        kept_before = ((before.get("sets") or {}).get(what) or {}).get("rows_kept")
        why = B.check(what, len(wanted), account.get("months_read", 0), account.get("rows", 0), kept_before)
        prints = {t: B.digest(d) for t, d in docs.items()}
        old = state.get(what) if isinstance(state.get(what), dict) else {}
        changed = sorted(t for t, p in prints.items() if old.get(t) != p)
        account.update({"changed": len(changed), "written": 0, "rows_kept": kept_before if why else account.get("rows", 0)})
        if why:
            account["refused"] = why
            summary["not_written"].append(what)
            new_state[what] = old
        elif not dry:
            with ThreadPoolExecutor(WRITERS) as pool:
                list(pool.map(lambda t: _put("%s%s/%s.json.gz" % (SHELF, what, t), B.encode(docs[t])), changed))
            account["written"] = len(changed)
            new_state[what] = prints
        if what == "splits" and not why and docs:
            recent = B.recent_splits(docs, now.date())
            account["recent_list"] = {"since": recent["since"], "rows": recent["count"]}
            mark = B.digest(recent["results"])           # the rows alone: the window's first day moves every day, the list seldom
            if not dry and state.get("splits_recent") != mark:
                _put(RECENT, B.encode(recent))
                account["recent_list"]["written"] = True
            new_state["splits_recent"] = mark
        elif what == "splits":
            new_state["splits_recent"] = state.get("splits_recent")
        if dry and event.get("show"):
            account["shown"] = {t: docs.get(t) for t in list(event["show"])[:12]}
        summary["sets"][what] = account
        del docs, prints, changed                # one set at a time in memory: the first light peaked at 1,381 MB with both alive
        gc.collect()
    summary["seconds"] = round(time.time() - started, 1)
    if not dry:
        if any(summary["sets"][w].get("written") for w in summary["sets"]) or not state or new_state.get("splits_recent") != state.get("splits_recent"):
            _put(STATE, json.dumps(new_state, separators=(",", ":")).encode())
        _put(MANIFEST, json.dumps({"schema": "actions-index-manifest.v1", "engine": ENGINE, "version": B.VERSION, "generated_at": summary["generated_at"],
                                   "reads": "data/warm/polygon-bank/dividends|splits/<month>, data/warm/fmp/dividends-calendar|splits-calendar/<month> once the bank is frozen",
                                   "listed": summary["listed"], "sets": {w: {k: v for k, v in a.items() if k != "shown"} for w, a in summary["sets"].items()},
                                   "seconds": summary["seconds"]}, indent=1).encode(), gz=False)
    print("[actions-index] %s" % json.dumps({"version": B.VERSION, "dry_run": dry, "listed": summary["listed"], "seconds": summary["seconds"],
                                             "sets": {w: {k: a.get(k) for k in ("months_read", "rows", "with_rows", "frozen", "rows_from_fmp", "changed", "written", "refused")}
                                                      for w, a in summary["sets"].items()}}))
    return summary
