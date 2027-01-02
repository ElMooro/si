"""justhodl-fundamentals-history - every US filer's financial statements by fiscal year and by quarter, as far back
as it has filed them with the SEC, each figure as it was FIRST filed (with the day) and as it stands now.

Khalid, 2026-12-06 21:50 CT: "Continue with these: What I'd add, in order" - 5. fifteen years of fundamentals as filed.

It asks no provider anything.  It reads the warehouse:
  data/xbrl-raw/                       the SEC's company-facts documents, one a filer (kept fresh every night by
                                       justhodl-sec-ratios, once a week by justhodl-xbrl-fundamentals)
  data/xbrl-fundamentals-index.json    which ticker is which filer
  data/warm/fmp-bank/*-statement-bulk/ the paid source's yearly statements, only to score beside them (Sundays)
and keeps:
  data/warm/fundamentals-history/t/<TICKER>.json.gz   one company: years and quarters x up to ninety-four lines (fh_build.build), and
                                                      `statements`: its income statement, balance sheet and cash flow statement under the
                                                      field names engines ask the paid source for (aws/shared/sec_statement_rows)
  data/warm/fundamentals-history/panel.json.gz        every company's fiscal years x fourteen lines, for screens
  data/warm/fundamentals-history/_state.json.gz       which documents were read as of when (by ticker)
  data/warm/fundamentals-history/_heartbeat.json      when the bank last ran (what a reader holds its freshness to)
  data/fundamentals-history.json                      the index: every company's depth, the counts, the score

Only a document written since it was last read is read again, the largest first, until the time is up; the rest wait
for the next run (a first fill of the whole store takes two or three runs).  A filer is remembered by its ticker,
never by its registration number; no filing number is read or kept.  The figures are public filings: the folder is
readable like the rest of data/.

    {"dry_run": true}                      everything read and built, nothing written
    {"dry_run": true, "tickers": ["AAPL"]} only these, and each one's depth is returned
    {"beside": true}                       also score beside the paid source's statements in this run
"""
import csv
import gzip
import io
import json
import os
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone

import fh_build as B
import sec_statement_rows as R              # aws/shared: the three statements in the shape engines ask the paid source for

ENGINE = "justhodl-fundamentals-history"
S3_BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
ROOT = "data/warm/fundamentals-history/"
TICKER = ROOT + "t/%s.json.gz"
PANEL = ROOT + "panel.json.gz"
STATE = ROOT + "_state.json.gz"
HEARTBEAT = ROOT + "_heartbeat.json"                             # the bank's clock: a company's own document is rewritten only when it files
DOCUMENT = "data/fundamentals-history.json"
INDEX = "data/xbrl-fundamentals-index.json"                     # {"tickers": {ticker: {...}}}: who files, kept by justhodl-xbrl-fundamentals
RAW_PREFIX = "data/xbrl-raw/"
PAID = "data/warm/fmp-bank/"
PAID_BULKS = ("income-statement-bulk", "balance-sheet-statement-bulk", "cash-flow-statement-bulk")
PAGE = "/fundamentals-history.html"
BUDGET_S = 770                  # documents are read until this many seconds into the run; the rest wait for the next run
READERS, CHUNK = 4, 16
MIN_SHARE = 0.8                 # fewer companies than this share of the run before: the index and the table are not written
BESIDE_WEEKDAY = 6              # the score beside the paid source is worked out on Sundays (its history does not move)
BESIDE_LATEST_S = 600           # ... and only when the run is not this far in


def _client():
    import boto3
    from botocore.config import Config
    return boto3.client("s3", config=Config(max_pool_connections=16, retries={"max_attempts": 4, "mode": "standard"}))


def _raw(s3, key):
    try:
        return s3.get_object(Bucket=S3_BUCKET, Key=key)["Body"].read()
    except Exception:                                # noqa: BLE001
        return None


def _get(s3, key):
    body = _raw(s3, key)
    if body is None:
        return None
    try:
        return json.loads(gzip.decompress(body) if body[:2] == b"\x1f\x8b" else body)
    except Exception:                                # noqa: BLE001
        return None


def _put(s3, key, doc, gz=True, cache="public, max-age=3600"):
    raw = json.dumps(doc, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
    extra = {"ContentEncoding": "gzip"} if gz else {}
    s3.put_object(Bucket=S3_BUCKET, Key=key, Body=gzip.compress(raw, 6) if gz else raw, ContentType="application/json", CacheControl=cache, **extra)


def _written(s3, prefix):
    """{key: (when it was written, its size)} of every object under a folder."""
    out, token = {}, None
    while True:
        kw = {"Bucket": S3_BUCKET, "Prefix": prefix, "MaxKeys": 1000}
        if token:
            kw["ContinuationToken"] = token
        page = s3.list_objects_v2(**kw)
        for obj in page.get("Contents", []):
            when = obj["LastModified"]
            out[obj["Key"]] = (when.isoformat(timespec="seconds") if hasattr(when, "isoformat") else str(when), obj.get("Size", 0))
        token = page.get("NextContinuationToken")
        if not token:
            return out


def filers(index):
    """{the key of a filer's document: [its tickers]} from the filings index.  The key holds the filer's registration
    number because the warehouse files the document under it; nothing else of this engine does."""
    out = {}
    for t, v in (index.items() if isinstance(index, dict) else []):
        try:
            key = RAW_PREFIX + "CIK%010d.json" % int(v.get("cik"))
        except (AttributeError, TypeError, ValueError):
            continue
        out.setdefault(key, []).append(str(t).upper())
    return {k: sorted(v) for k, v in out.items()}


def paid_years(s3, symbols):
    """({symbol: {period end: {field: value}}}, the years read) of the paid source's yearly statements in US dollars."""
    fields = {their for _, their in B.BESIDE}
    theirs, years = {}, set()
    for bulk in PAID_BULKS:
        for key in sorted(_written(s3, PAID + bulk + "/")):
            if not key.endswith("/annual.csv.gz"):
                continue
            body = _raw(s3, key)
            if body is None:
                continue
            years.add(key.split("/")[-2])
            with gzip.GzipFile(fileobj=io.BytesIO(body)) as packed:
                for row in csv.DictReader(io.TextIOWrapper(packed, encoding="utf-8", errors="replace", newline="")):
                    sym, day = row.get("symbol"), (row.get("date") or "")[:10]
                    if sym not in symbols or (row.get("reportedCurrency") or "USD") != "USD":
                        continue
                    kept = theirs.setdefault(sym, {}).setdefault(day, {})
                    for f in fields:
                        try:
                            kept[f] = float(row[f])
                        except (KeyError, TypeError, ValueError):
                            continue
    return theirs, sorted(years)


def depth_bands(rows):
    bands = {"1 to 4 years": 0, "5 to 9 years": 0, "10 to 14 years": 0, "15 years or more": 0}
    for r in rows:
        n = r[4]
        bands["1 to 4 years" if n < 5 else "5 to 9 years" if n < 10 else "10 to 14 years" if n < 15 else "15 years or more"] += 1
    return bands


def run(s3, now, event=None, log=print, clock=time.time):
    event = event if isinstance(event, dict) else {}
    dry, started = bool(event.get("dry_run")), clock()
    stamp = now.isoformat(timespec="seconds")
    only = {str(t).upper() for t in event.get("tickers") or []} if dry else set()
    state = _get(s3, STATE) or {}
    rebuilt = state.get("version") != B.VERSION                  # a new builder reads every document again; what is already kept stays until its turn
    seen = {} if rebuilt else dict(state.get("seen") or {})
    rows = dict(state.get("rows") or {})                         # ticker -> its line in the index
    none = dict(state.get("none") or {})                         # ticker -> why it has no history
    by_file = filers((_get(s3, INDEX) or {}).get("tickers"))
    written = _written(s3, RAW_PREFIX)
    by_file = {k: v for k, v in by_file.items() if k in written and (not only or only & set(v))}
    name = lambda key: by_file[key][0]                                                       # noqa: E731  (a document is remembered by a ticker of its filer)
    todo = sorted((k for k in by_file if only or seen.get(name(k)) != written[k][0]), key=lambda k: -written[k][1])
    if dry and event.get("max_copies") is not None:
        todo = todo[:int(event["max_copies"])]
    panel = {} if only else dict((_get(s3, PANEL) or {}).get("tickers") or {})
    account = {"filers": len(by_file), "changed_since_last_read": len(todo), "read": 0, "unreadable": 0, "with_a_history": 0, "without": 0, "left_for_the_next_run": 0}
    shown = {}

    def one(key):
        facts = _get(s3, key)
        if facts is None:
            return key, None
        doc, why = B.build(facts, by_file[key][0], stamp)
        if doc is not None:
            doc["statements"] = R.block(doc)                                                   # what engines read through aws/shared/sec_statements
        out = []
        for t in by_file[key]:
            if doc is None:
                out.append((t, None, None, why))
                continue
            mine = doc if t == doc["ticker"] else dict(doc, ticker=t)
            if not dry:
                _put(s3, TICKER % t, mine)
            out.append((t, B.index_row(mine), B.panel_row(mine), None))
        return key, out

    for i in range(0, len(todo), CHUNK):
        if clock() - started > BUDGET_S:
            account["left_for_the_next_run"] = len(todo) - i
            break
        with ThreadPoolExecutor(READERS) as pool:
            for key, out in pool.map(one, todo[i:i + CHUNK]):
                if out is None:
                    account["unreadable"] += 1
                    continue
                seen[name(key)] = written[key][0]
                account["read"] += 1
                for t, row, years, why in out:
                    if row is None:
                        account["without"] += 1
                        none[t] = why
                        rows.pop(t, None)
                        panel.pop(t, None)
                    else:
                        account["with_a_history"] += 1
                        rows[t], panel[t] = row, years
                        none.pop(t, None)
                    if only:
                        shown[t] = row or why

    # ---- beside the paid source's statements
    score = state.get("beside")
    whole = account["left_for_the_next_run"] == 0
    if panel and not only and clock() - started < BESIDE_LATEST_S and (
            event.get("beside") or (not dry and whole and (now.weekday() == BESIDE_WEEKDAY or not score))):
        theirs, years = paid_years(s3, set(panel))
        pairs = [p for t, by_day in theirs.items() for p in B.beside(panel[t], by_day)]
        if pairs:                                    # nothing of the paid source read: the score kept stands, and the next whole run tries again
            score = {"as_of": stamp[:10], "companies": len(theirs), "company_years": len(pairs), "years_of_the_paid_source": years, "lines": B.score(pairs)}

    all_rows = [rows[t] for t in sorted(rows)]
    counts = {"companies": len(all_rows), "without_a_history": len(none), "fiscal_years": sum(r[4] for r in all_rows), "quarters": sum(r[5] for r in all_rows),
              "restated_cells": sum(r[8] for r in all_rows), "companies_with_a_split": sum(1 for r in all_rows if r[9]), "waiting_for_the_next_run": account["left_for_the_next_run"],
              "still_built_by_an_older_version": sum(1 for r in all_rows if len(r) <= 10)}
    depths = sorted(r[4] for r in all_rows)
    why_none = {}
    for w in none.values():
        why_none[w] = why_none.get(w, 0) + 1
    summary = {"engine": ENGINE, "version": B.VERSION, "generated_at": stamp, "dry_run": dry, "run": account, "counts": counts, "seconds": round(clock() - started, 1)}
    was = len(state.get("rows") or {})
    refused = []
    if not by_file:
        refused.append("the filings index or the raw store could not be read")
    if not only and was and len(all_rows) < MIN_SHARE * was:
        refused.append("a history for %d companies, %d the run before" % (len(all_rows), was))
    summary["refused"] = refused or None
    if only:
        summary["shown"] = shown
    if dry:
        summary["beside"] = score
        return summary
    if not refused:
        _put(s3, PANEL, {"schema": "fundamentals-history-panel.v1", "engine": ENGINE, "version": B.VERSION, "generated_at": stamp,
                         "what": "Every company's fiscal years: the figures as they stand now (share counts and per-share figures on today's shares); "
                                 "filed = the day each year was first filed; first = the value first filed, by line and place, only where it differs. "
                                 "From companies' own SEC filings.",
                         "lines": list(B.PANEL), "tickers": panel})
        _put(s3, STATE, {"version": B.VERSION, "seen": seen, "rows": rows, "none": none, "beside": score}, cache="no-store")
        _put(s3, HEARTBEAT, {"generated_at": stamp, "engine": ENGINE, "version": B.VERSION, "companies": len(all_rows),
                             "waiting_for_the_next_run": account["left_for_the_next_run"],
                             "statements": {"schema": R.SCHEMA, "mapping": R.VERSION, "paths": list(R.PATHS)},
                             "tickers": sorted(t for t in rows if len(rows[t]) > 10)},        # the documents built with every statement line: what a reader may ask for
             gz=False, cache="no-store")
        _put(s3, DOCUMENT, {
            "schema": "fundamentals-history-index.v1", "engine": ENGINE, "version": B.VERSION, "generated_at": stamp, "ok": True,
            "what": "Every US filer's financial statements by fiscal year and by quarter, as far back as it has filed them with the SEC: "
                    "each figure as it was first filed (with the day) and as it stands now when a later filing changed it.",
            "source": B.SOURCE, "page": PAGE,
            "files": {"one_company": TICKER % "<TICKER>", "every_company_by_year": PANEL},
            "statements_for_engines": {"schema": R.SCHEMA, "mapping": R.VERSION, "kept_in": "each company's document, under `statements`",
                                       "what": "The income statement, balance sheet and cash flow statement by fiscal year and by quarter under the field names engines ask "
                                               "the paid source for, worked out from the lines above. Read through aws/shared/sec_statements."},
            "companies": len(all_rows), "series_count": sum((r[10] if len(r) > 10 else 0) for r in all_rows),      # one series = one line of one company, by year and by quarter
            "counts": counts, "depth": {"companies_by_years_held": depth_bands(all_rows), "middle_years": depths[len(depths) // 2] if depths else None,
                                        "deepest_years": depths[-1] if depths else None},
            "without_a_history": why_none,
            "lines": [{"key": i["key"], "label": i["label"], "statement": i["statement"], "kind": i["kind"], "unit": i["unit"]} for i in B.ITEMS],
            "beside_the_paid_source": score, "run": dict(account, seconds=summary["seconds"]),
            "notes": ["Only what a company reports in US dollars under US accounting tags in 10-K and 10-Q filings is read: a foreign filer (20-F, 40-F) has no history here.",
                      "A fourth quarter is seldom filed on its own: it is the year less the first nine months, and is marked as worked out.",
                      "A company that changed its SEC registration has only the years filed under the one it has now.",
                      "A year from before a company first filed with tags is known from the later report that repeats it: its day is that report's.",
                      "Beside the paid source, a year counts by the nearer of the figure as it stands and the figure first filed (the paid source holds some of each). "
                      "Total debt is not compared: the paid source counts lease obligations as debt.",
                      "No score and no advice: these are the companies' own figures."],
            "columns": list(B.INDEX_COLUMNS), "rows": all_rows}, gz=False, cache="public, max-age=300")
    log("[fundamentals-history] %s" % json.dumps({"version": B.VERSION, "seconds": summary["seconds"], "run": account, "counts": counts, "refused": refused or None,
                                                  "beside": {k: v for k, v in (score or {}).items() if k != "lines"} or None}))
    return summary


def lambda_handler(event, context):
    return run(_client(), datetime.now(timezone.utc), event)
