"""justhodl-reference-shelf - the list of US listings and every ticker's details, kept fresh on the stand-in's shelf.

Massive (Polygon) is about to close the account (Khalid, 2026-11-29).  The stand-in for Massive answers
/v3/reference/tickers and /v3/reference/tickers/<T> from the copies the Polygon bank keeps - and those stop being
refreshed the day Massive ends (a list or a details document older than 45 days is no longer an answer).  Khalid,
2026-12-02: "Ticker lists, company details ... Building their refreshers is next. there has to be either free sources
and cheap sources to get these".  Once a day this engine keeps, from what the warehouse already holds for free:

    data/warm/massive-standin/tickers-stocks-active/latest.json.gz    the list, in Massive's own row shape
    data/warm/massive-standin/ticker-details/<TICKER>.json.gz         {"results": {...}} in Massive's own shape
    data/warm/massive-standin/_index/reference-state.json.gz          each ticker's share counts, fingerprints, filings seen
    data/warm/massive-standin/_index/reference-manifest.json          what is kept and what the last run did
    data/ticker-changes.json                                          old ticker -> the one the same listing trades under now

THE LIST   While Massive feeds the Polygon bank, the list is Massive's own rows.  Once the bank's list has gone
           unwritten for three days, Nasdaq Trader's symbol directory (free; justhodl-us-eod keeps it daily) says who
           is listed: a ticker keeps the row Massive last gave it, a new listing gets a row from the directory.
DETAILS    Massive's last document of the ticker, with its share counts brought to today: splits applied (the banks'
           monthly files), and a NEWER count taken from the company's own filing with the SEC (free;
           justhodl-xbrl-fundamentals keeps them) or, for a fund, from the funds' ledger (justhodl-etf-assets) -
           whenever that count is newer than the one kept and within a tenth of it.

CHANGES    A company or fund that changes its ticker (Bank of New York, BK to BNY on 2026-05-21) keeps its history under the
           new one.  FMP's list of changes (justhodl-fmp-walker banks the newest hundred) is added to the ones already kept,
           and the chart, the series lane and the watchlist read the answer, so an old ticker goes on instead of stopping.

No provider is asked: this engine reads the bucket only.  No identifier (CIK, FIGI, CUSIP, ISIN) is kept on the shelf.
A run that reads too short a list, an old directory, or too few of Massive's documents writes nothing in their place.

Events:  {}                                   the daily run
         {"dry_run": true}                    read and build; write nothing; return the summary
                                              ("show": [tickers] = their documents; "as_if_frozen": true = build the list as if Massive
                                              had stopped; "list_only": true = stop after the list)
"""
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
import gzip
import json
import os
import time

import boto3
from botocore.config import Config

import rs_build as B

ENGINE = "justhodl-reference-shelf"
S3_BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
SHELF = "data/warm/massive-standin/"
BANK = "data/warm/polygon-bank/"
FMP_BANK = "data/warm/fmp/"
LIST = "tickers-stocks-active/latest.json.gz"
DIRECTORY = "data/warm/us-eod/universe/latest.txt.gz"          # Nasdaq Trader's nasdaqtraded.txt, kept daily by justhodl-us-eod
LEDGER = "data/warm/etf-assets/ledger.json.gz"                 # the funds' net assets / NAV, kept daily by justhodl-etf-assets
SEC = "data/xbrl-fundamentals/"                                # companies' own filed figures, kept by justhodl-xbrl-fundamentals
STATE = SHELF + "_index/reference-state.json.gz"
MANIFEST = SHELF + "_index/reference-manifest.json"
CHANGES_KEPT = SHELF + "_index/symbol-changes.json.gz"         # every change seen so far, FMP's own rows
CHANGES_NEW = FMP_BANK + "symbol-change/latest.json.gz"        # the newest hundred, kept by justhodl-fmp-walker
CHANGES = "data/ticker-changes.json"
READERS, WRITERS, SEC_READERS = 32, 24, 12
SEC_BUDGET_S = 300              # filings are read until this many seconds into the run; the rest wait for the next run
SEC_CHUNK = 300
SPLIT_DAYS = 62                 # the banks' monthly split files are read this far back (further when a run was missed)

s3 = boto3.client("s3", config=Config(max_pool_connections=40, retries={"max_attempts": 4, "mode": "standard"}))


def _raw(key):
    """(the object's bytes, when it was written) or (None, None)."""
    try:
        got = s3.get_object(Bucket=S3_BUCKET, Key=key)
        body = got["Body"].read()
        return (gzip.decompress(body) if body[:2] == b"\x1f\x8b" else body), got.get("LastModified")
    except Exception:                                # noqa: BLE001
        return None, None


def _doc(key):
    body, when = _raw(key)
    try:
        return (json.loads(body), when) if body is not None else (None, None)
    except Exception:                                # noqa: BLE001
        return None, None


def _put(key, raw, gz=True):
    extra = {"ContentEncoding": "gzip"} if gz else {}
    s3.put_object(Bucket=S3_BUCKET, Key=key, Body=gzip.compress(raw, 6) if gz else raw, ContentType="application/json", CacheControl="no-store", **extra)


def _written(prefix):
    """{key: when it was written} of every object under a folder."""
    out, token = {}, None
    while True:
        kw = {"Bucket": S3_BUCKET, "Prefix": prefix, "MaxKeys": 1000}
        if token:
            kw["ContinuationToken"] = token
        page = s3.list_objects_v2(**kw)
        for obj in page.get("Contents", []):
            out[obj["Key"]] = obj["LastModified"]
        token = page.get("NextContinuationToken")
        if not token:
            return out


def _day(when):
    return when.astimezone(timezone.utc).date().isoformat()


def _filings(tickers, kinds, state, started):
    """Each stock's newest filed share count: {ticker: [count, period end, filed, form]}.  Only a file written since it
    was last looked at is read."""
    sec, seen = dict(state.get("sec") or {}), dict(state.get("sec_seen") or {})
    want = {t.replace(".", "-"): t for t in tickers if kinds.get(t) not in B.FUND_TYPES}
    todo = []
    for key, when in sorted(_written(SEC).items()):
        name = key[len(SEC):-5] if key.endswith(".json") else None
        if name in want and seen.get(want[name]) != when.isoformat(timespec="seconds"):
            todo.append((name, when))
    account = {"files_changed_since_last_looked": len(todo), "read": 0, "left_for_the_next_run": 0}

    def one(item):
        doc, _ = _doc(SEC + item[0] + ".json")
        return item, doc
    for i in range(0, len(todo), SEC_CHUNK):
        if time.time() - started > SEC_BUDGET_S:
            account["left_for_the_next_run"] = len(todo) - i
            break
        with ThreadPoolExecutor(SEC_READERS) as pool:
            for (name, when), doc in pool.map(one, todo[i:i + SEC_CHUNK]):
                if doc is None:
                    continue
                t = want[name]
                seen[t] = when.isoformat(timespec="seconds")
                got = B.newest_count(doc)
                if got:
                    sec[t] = got
                else:
                    sec.pop(t, None)
                account["read"] += 1
    account["stocks_with_a_filed_count"] = sum(1 for t in tickers if t in sec)
    return sec, seen, account


def _ticker_changes(listed, now, dry):
    """Keep every change seen, and publish who trades under which ticker now.  A list that could not be read leaves the last answer."""
    kept, recent = _doc(CHANGES_KEPT)[0] or [], _doc(CHANGES_NEW)[0] or []
    rows = B.merge_changes(kept, recent)
    out = {"kept_before": len(kept), "read": len(recent), "changes": len(rows)}
    if len(rows) < B.CHANGES_MIN or len(rows) < len(kept) or len(listed) < B.MIN_LISTED:
        out["refused"] = "%d changes and %d listings read: the last answer stands" % (len(rows), len(listed))
        return out
    renamed = B.now_called(rows, listed)
    out["renamed"] = len(renamed)
    if not dry:
        if len(rows) > len(kept):
            _put(CHANGES_KEPT, json.dumps(rows, separators=(",", ":")).encode())
        _put(CHANGES, json.dumps({"schema": "ticker-changes.v1", "engine": ENGINE, "version": B.VERSION, "generated_at": now.isoformat(timespec="seconds"),
                                  "source": "Financial Modeling Prep, list of symbol changes; listed today per the US listings kept on the shelf",
                                  "newest_change": rows[-1]["date"], "since": B.CHANGES_FROM, "count": len(renamed),
                                  "renamed": dict(sorted(renamed.items()))}, separators=(",", ":")).encode(), gz=False)
    return out


def lambda_handler(event, context):
    event = event if isinstance(event, dict) else {}
    dry, started = bool(event.get("dry_run")), time.time()
    now = datetime.now(timezone.utc)
    today = now.date().isoformat()
    state = _doc(STATE)[0] or {}
    summary = {"engine": ENGINE, "version": B.VERSION, "generated_at": now.isoformat(timespec="seconds"), "dry_run": dry, "not_written": []}

    # ---- the list
    massive_doc, massive_when = _doc(BANK + LIST)
    shelf_rows = B.rows_of(_doc(SHELF + LIST)[0])
    text, dir_when = _raw(DIRECTORY)
    listing = B.directory(text.decode("utf-8", "replace") if text else "")
    is_frozen = B.frozen(massive_when.astimezone(timezone.utc).date() if massive_when else None, now.date()) or bool(dry and event.get("as_if_frozen"))
    rows, account = B.the_list(B.rows_of(massive_doc), shelf_rows, listing, is_frozen, dir_when.isoformat(timespec="seconds") if dir_when else None)
    account.update({"massive_list_written": massive_when.isoformat(timespec="minutes") if massive_when else None,
                    "directory_written": dir_when.isoformat(timespec="minutes") if dir_when else None, "frozen": is_frozen, "written": False})
    why = B.check_list(rows, len(shelf_rows) or None, is_frozen, (now - dir_when).days if dir_when else None, account.get("gone", 0))
    if why:
        account["refused"] = why
        summary["not_written"].append("list")
        rows = shelf_rows                              # the documents are still kept for the list as it stands
    summary["list"] = account
    summary["ticker_changes"] = _ticker_changes({r["ticker"] for r in rows}, now, dry)
    if dry and event.get("list_only"):
        summary["seconds"] = round(time.time() - started, 1)
        return summary
    tickers = [r["ticker"] for r in rows]
    row_of = {r["ticker"]: r for r in rows}
    kinds = {t: row_of[t].get("type") for t in tickers}

    # ---- details: Massive's last document of every ticker, its share counts brought to today
    def massive_details(t):
        doc, when = _doc("%sticker-details/%s.json.gz" % (BANK, t))
        res = doc.get("results") if isinstance(doc, dict) else None
        return t, ((res, _day(when)) if isinstance(res, dict) and res.get("ticker") == t and when else None)
    with ThreadPoolExecutor(READERS) as pool:
        bank = dict(pool.map(massive_details, tickers))
    read = sum(1 for v in bank.values() if v)
    described = {r.get("ticker") for r in B.rows_of(massive_doc)}                      # a listing newer than Massive's last list has no document of Massive's
    expected = sum(1 for t in tickers if t in described)
    det = {"tickers": len(tickers), "massive_documents_read": read, "changed": 0, "written": 0}
    summary["details"] = det
    if len(tickers) < B.MIN_LISTED or read < B.MIN_READ * expected:
        det["refused"] = ["%d of the %d documents Massive left could be read" % (read, expected)]
        summary["not_written"].append("details")
    else:
        through = state.get("through")
        first = min(through or today, (now - timedelta(days=SPLIT_DAYS)).date().isoformat())
        names = B.months(first, today)
        splits = B.splits_of([B.rows_of(_doc("%ssplits/%s.json.gz" % (BANK, m))[0]) for m in names],
                             [B.rows_of(_doc("%ssplits-calendar/%s.json.gz" % (FMP_BANK, m))[0]) for m in names])
        funds = (_doc(LEDGER)[0] or {}).get("funds") or {}
        sec, seen, det["filings"] = _filings(tickers, kinds, state, started)
        was, prints_before, tally = state.get("shares") or {}, state.get("prints") or {}, dict(state.get("tally") or {})
        docs, shares, counts = {}, {}, Counter()
        for t in tickers:
            if not bank.get(t):
                docs[t] = B.details_new(row_of[t])
                counts["tickers_massive_never_described"] += 1
                continue
            res, read_day = bank[t]
            is_fund = kinds.get(t) in B.FUND_TYPES
            cur, events = B.advance(was.get(t), B.base_of(res, read_day), through, today, splits.get(t), is_fund, sec.get(t), B.fund_reading(funds.get(t)), tally)
            docs[t] = B.details(res, cur)
            counts.update(events)
            if cur and (cur.get("w") or cur.get("c")):
                shares[t] = cur
                counts["count_from_" + cur["s"]] += 1
                counts["held_now"] += 1 if cur.get("held") else 0
        prints = {t: B.digest(d) for t, d in docs.items()}
        changed = [t for t in tickers if B.due(prints_before.get(t), prints[t], today, t)]
        det.update({"changed": len(changed), "split_months_read": names, "tickers_with_a_split_in_them": len(splits), "funds_in_the_ledger": len(funds),
                    "counts": dict(sorted(counts.items())), "beside_massive_when_it_next_read_the_ticker": tally})
        if dry and event.get("show"):
            det["shown"] = {t: {"document": docs.get(t), "counts": shares.get(t), "filed": sec.get(t), "ledger": B.fund_reading(funds.get(t))} for t in list(event["show"])[:14]}
        if not dry:
            with ThreadPoolExecutor(WRITERS) as pool:
                list(pool.map(lambda t: _put("%sticker-details/%s.json.gz" % (SHELF, t), B.encode(docs[t])), changed))
            det["written"] = len(changed)
            done = set(changed)
            _put(STATE, json.dumps({"version": B.VERSION, "through": today, "shares": shares, "sec": sec, "sec_seen": seen, "tally": tally,
                                    "prints": {t: ([prints[t], today] if t in done else prints_before[t]) for t in tickers}}, separators=(",", ":")).encode())
    if not dry and "list" not in summary["not_written"]:
        _put(SHELF + LIST, B.encode({"results": rows, "count": len(rows), "status": "OK", "request_id": "stand-in",
                                     "sources": ["polygon-bank tickers-stocks-active (Massive's own rows)"] + (["nasdaqtrader symbol directory (who is listed, since Massive stopped)"] if is_frozen else [])}))
        account["written"] = True
    summary["seconds"] = round(time.time() - started, 1)
    if not dry:
        _put(MANIFEST, json.dumps({"schema": "reference-shelf-manifest.v1", "engine": ENGINE, "version": B.VERSION, "generated_at": summary["generated_at"],
                                   "reads": "polygon-bank tickers-stocks-active + ticker-details + splits, us-eod universe (Nasdaq Trader), xbrl-fundamentals (SEC), etf-assets ledger, fmp splits-calendar",
                                   "list": summary["list"], "details": {k: v for k, v in det.items() if k != "shown"}, "not_written": summary["not_written"],
                                   "seconds": summary["seconds"]}, indent=1).encode(), gz=False)
    print("[reference-shelf] %s" % json.dumps({"version": B.VERSION, "dry_run": dry, "seconds": summary["seconds"], "not_written": summary["not_written"],
                                               "list": {k: account.get(k) for k in ("from", "rows", "frozen", "new_from_the_directory", "gone", "written", "refused")},
                                               "details": {k: det.get(k) for k in ("tickers", "massive_documents_read", "changed", "written", "counts", "filings", "refused")}}))
    return summary
