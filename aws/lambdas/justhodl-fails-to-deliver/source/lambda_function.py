"""justhodl-fails-to-deliver - the fails-to-deliver desk's own engine.

Khalid, 2026-12-03: "the fails to deliver should have its own engine and its own tab easily accessible on chart.html".

The SEC's Fails-to-Deliver files are already kept whole by justhodl-squeeze-fuel (one summary, 256 record files, one
record per reported CUSIP with every dated observation). This engine asks no provider: it reads those kept records
and what the warehouse knows of each ticker, and publishes what a desk shows.

    data/fails-to-deliver.json              the desk: totals by settlement date, the latest date's headline, boards
    data/fails-to-deliver/table.json        every symbol on the list (or just off it) on the latest date, one row each
    data/fails-to-deliver/h/<xx>.json       every symbol's whole series, in 256 files (xx = ftd_build.bucket_of:
                                            the low byte of the symbol's FNV-1a hash), read when a symbol is opened
    data/fails-to-deliver/_state.json       what the last run read and wrote

Read from the warehouse, all optional (a missing one leaves its columns empty and is named in the document):
    data/warm/massive-standin/tickers-stocks-active/latest.json.gz    what each ticker is (stock, fund, ADR ...)
    data/warm/massive-standin/_index/reference-state.json.gz          shares outstanding
    data/warm/polygon-full/grouped/<Y>/<day>.json.gz                  the twenty sessions' volume to the latest date

The desk and the table are written every run (the freshness of the desk is the freshness of this engine); a history
file is written only when its content changed, so a day with no new SEC file writes two objects.
The documents are keyed by SYMBOL as the SEC reports it; the reported CUSIPs stay where they are kept
(data/squeeze-fuel.json and its record files) and are not copied here.

Events:  {}                   the daily run
         {"dry_run": true}    read and build, write nothing, return the summary
"""
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import gzip
import hashlib
import json
import os
import time

import boto3
from botocore.config import Config

import ftd_build as B

ENGINE = "justhodl-fails-to-deliver"
S3_BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
SUMMARY = "data/squeeze-fuel.json"
RECORDS = "data/sec-ftd-research/records/"
OUT = "data/fails-to-deliver.json"
FOLDER = "data/fails-to-deliver/"
TABLE, STATE = FOLDER + "table.json", FOLDER + "_state.json"
LIST = "data/warm/massive-standin/tickers-stocks-active/latest.json.gz"
SHARES = "data/warm/massive-standin/_index/reference-state.json.gz"
SPLITS = ("data/warm/polygon-bank/splits/%s.json.gz", "data/warm/fmp/splits-calendar/%s.json.gz")       # the banks' monthly split files
GROUPED = "data/warm/polygon-full/grouped/%s/%s.json.gz"
SESSIONS = 20
READERS, WRITERS = 16, 16
NOTES = [
    "A balance is the net number of shares that had failed to be delivered at the clearing house as of that settlement date. It is the balance outstanding, not that day's new fails.",
    "The file does not say why delivery failed. A fail is not a count of short sales, and a large balance in a fund often reflects how fund shares are created and settled.",
    "The SEC publishes each half month about two weeks after it ends. A date with no row for a security means none was reported; nothing is filled in.",
    "Dollars are shares at the SEC's own price column: the security's closing price on the day before. A price over ten times, or under a tenth of, the prices reported on both sides of it is a misprint in the file: it is set aside and that balance carries no dollar figure.",
    "A balance is in the shares of its own date, so the share count is taken back before any split executed after that date; where two readings of the count are held the larger is used. A balance above half the count is set aside and no figure is made from it.",
    "The threshold-like list applies Regulation SHO's test (10,000 shares or more and at least 0.5% of shares outstanding, five settlement days in a row) to these balances. It is this desk's arithmetic, not an exchange's official threshold list.",
]

s3 = boto3.client("s3", config=Config(max_pool_connections=40, retries={"max_attempts": 4, "mode": "standard"}))


def _raw(key):
    return s3.get_object(Bucket=S3_BUCKET, Key=key)["Body"].read()


def _doc(key):
    raw = _raw(key)
    return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)


def _optional(key, what, missing):
    try:
        return _doc(key)
    except Exception as e:  # noqa: BLE001
        missing.append("%s (%s)" % (what, type(e).__name__))
        return None


def _encode(value):
    return json.dumps(value, separators=(",", ":"), ensure_ascii=False, allow_nan=False).encode("utf-8")


def _put(key, raw):
    s3.put_object(Bucket=S3_BUCKET, Key=key, Body=raw, ContentType="application/json", CacheControl="no-cache")


def read_records(summary, fold):
    """Every record file, READERS at a time; each is folded and dropped. Returns the count of files read."""
    shards = summary.get("record_shards") or {}
    keys = []
    for name, ref in sorted(shards.items()):
        key = ref.get("key") if isinstance(ref, dict) else None
        if not isinstance(key, str) or not key.startswith(RECORDS):
            raise ValueError("record file outside the kept folder: %s" % name)
        keys.append(key)

    def load(key):
        return (_doc(key).get("records") or {})
    with ThreadPoolExecutor(READERS) as pool:
        for records in pool.map(load, keys):
            for record in (records.values() if isinstance(records, dict) else records):
                if isinstance(record, dict):
                    fold.add(record)
    return len(keys)


def share_counts(state, symbols, classes, dates, missing):
    """Each symbol's share count ON each settlement date -> ({symbol: count or [count by date]}, what was done).

    The shelf keeps a company's weighted count and a fund's class count, each brought to the shelf's `through` day
    with every split applied. Here the count is taken back before each split executed after a date (B.counts_on),
    and where the shelf holds a second, larger reading of the count the larger is used: a share of shares
    outstanding is never raised by an old or a too-new count."""
    kept = (state or {}).get("shares") or {}
    through = state.get("through") if isinstance((state or {}).get("through"), str) and len(state["through"]) == 10 else None
    did = {"through": through, "split_months": [], "taken_back": 0, "larger_reading_used": 0}
    if not kept or not dates:
        return {}, did
    through = through or dates[-1]
    names = B.months(dates[0], through)

    def month(pattern, name):
        try:
            return B.rows_of(_doc(pattern % name))
        except Exception:  # noqa: BLE001
            return None
    with ThreadPoolExecutor(8) as pool:
        first = list(pool.map(lambda m: month(SPLITS[0], m), names))
        second = list(pool.map(lambda m: month(SPLITS[1], m), names))
    unread = [m for m, a, b in zip(names, first, second) if a is None and b is None]
    if unread:
        missing.append("splits of %s" % ", ".join(unread))
    did["split_months"] = [m for m in names if m not in unread]
    splits = B.splits_of([x or [] for x in first], [x or [] for x in second])
    out = {}
    for t, row in kept.items():
        if t not in symbols or not isinstance(row, dict):
            continue
        order = ("c", "w") if classes.get(t) == "Fund" else ("w", "c")
        count = next((row[k] for k in order if isinstance(row.get(k), (int, float)) and not isinstance(row.get(k), bool) and row[k] > 0), None)
        if not count:
            continue
        held = row.get("held")
        if isinstance(held, list) and held and isinstance(held[0], (int, float)) and held[0] > count:
            count = held[0]
            did["larger_reading_used"] += 1
        out[t] = B.counts_on(count, dates, splits.get(t), through)
        did["taken_back"] += isinstance(out[t], list)
    return out, did


def enrichment(symbols, as_of, missing, dates=()):
    """What the warehouse knows of each symbol: its class and name, shares outstanding, mean volume of the SESSIONS
    sessions to the latest settlement date."""
    classes, listed_names, shares, volume, sessions_read, counted = {}, {}, {}, {}, [], {}
    listing = _optional(LIST, "the list of listings", missing)
    for r in (listing or {}).get("results") or []:
        t = r.get("ticker")
        if isinstance(t, str) and t in symbols:
            classes[t] = B.class_of(r.get("type"))
            if isinstance(r.get("name"), str):
                listed_names[t] = r["name"]
    state = _optional(SHARES, "share counts", missing)
    try:
        shares, counted = share_counts(state if isinstance(state, dict) else {}, symbols, classes, list(dates), missing)
    except Exception as e:  # noqa: BLE001
        shares = {}
        missing.append("share counts (%s)" % type(e).__name__)
    try:
        year = as_of[:4]
        days = []
        for y in (str(int(year) - 1), year):
            token = None
            while True:
                kw = {"Bucket": S3_BUCKET, "Prefix": "data/warm/polygon-full/grouped/%s/" % y}
                if token:
                    kw["ContinuationToken"] = token
                page = s3.list_objects_v2(**kw)
                days += [o["Key"].rsplit("/", 1)[1][:10] for o in page.get("Contents") or [] if o["Key"].endswith(".json.gz") and o["Size"] > 50000]
                token = page.get("NextContinuationToken")
                if not token:
                    break
        days = sorted(d for d in days if d <= as_of and datetime.strptime(d, "%Y-%m-%d").weekday() < 5)[-SESSIONS:]

        def load(day):
            return (_doc(GROUPED % (day[:4], day)).get("results") or [])
        with ThreadPoolExecutor(8) as pool:
            sessions = list(pool.map(load, days))
        volume = B.average_volume(sessions, symbols)
        sessions_read = days
    except Exception as e:  # noqa: BLE001
        missing.append("trading volume (%s)" % type(e).__name__)
    return classes, listed_names, shares, volume, sessions_read, counted


def lambda_handler(event=None, context=None):
    event = event if isinstance(event, dict) else {}
    dry = event.get("dry_run") is True
    t0 = time.time()
    generated = datetime.now(timezone.utc).isoformat()
    summary = _doc(SUMMARY)
    dates = summary.get("dates") or []
    if summary.get("contract") != "sec-ftd-original-research.v1" or len(dates) < 20 or dates != sorted(dates):
        raise ValueError("the kept fails-to-deliver summary is not what this engine reads")
    fold = B.Fold(summary.get("point_fields") or [], dates)
    files = read_records(summary, fold)
    counts = summary.get("counts") or {}
    if fold.records != counts.get("cusips") or fold.observations != counts.get("original_rows"):
        raise ValueError("records read (%d, %d observations) differ from the summary's count (%s, %s): nothing published" % (
            fold.records, fold.observations, counts.get("cusips"), counts.get("original_rows")))
    read_s = round(time.time() - t0, 1)
    misprints = B.set_aside_prices(fold)
    n = len(dates)
    as_of = dates[-1]
    missing = []
    symbols = set(fold.series)
    classes, listed_names, shares, volume, sessions, counted = enrichment(symbols, as_of, missing, dates)
    names = {s: (listed_names.get(s) or fold.name(s)) for s in symbols}
    rows = []
    for symbol, cells in fold.series.items():
        r = B.row(symbol, cells, n, names[symbol], classes.get(symbol), shares.get(symbol), volume.get(symbol))
        if r is not None:
            rows.append(r)
    tot = B.totals(fold.series, n, classes)
    head = B.headline(tot, rows, n)
    table = B.table(rows)
    buckets = B.history_buckets(fold.series, names, classes)
    archives = ["%s-%02d%s" % (s["archive_label"]["year"], s["archive_label"]["month"], s["archive_label"]["file"])
                for s in summary.get("sources") or [] if isinstance(s.get("archive_label"), dict)]
    desk = {
        "engine": ENGINE, "version": B.VERSION, "generated_at": generated, "as_of": as_of, "previous_date": dates[-2], "dates": dates,
        "source": {"publisher": "U.S. Securities and Exchange Commission", "file": "Fails-to-Deliver Data", "kept_by": "justhodl-squeeze-fuel",
                   "kept_at": summary.get("generated_at"), "archives": archives, "records": fold.records, "observations": fold.observations,
                   "symbols": len(symbols), "symbols_under_several_records": sum(1 for r in rows if r["recs"] > 1),
                   "observations_without_a_symbol": fold.no_symbol, "observations_not_read": fold.bad,
                   "prices_set_aside": len(misprints),
                   "prices_set_aside_list": [{"s": s, "date": dates[at], "reported_price": p} for s, at, p in misprints[:40]]},
        "warehouse": {"classes": len(classes), "share_counts": len(shares), "volume": len(volume), "volume_sessions": sessions, "missing": missing,
                      "share_counts_through": counted.get("through"), "split_months_read": counted.get("split_months") or [],
                      "counts_taken_back_before_a_split": counted.get("taken_back", 0), "larger_of_two_readings_used": counted.get("larger_reading_used", 0)},
        "rules": {"threshold_shares": B.THRESHOLD_SHARES, "threshold_share_of_shares_out_pct": 100 * B.THRESHOLD_SHARE, "threshold_days": B.THRESHOLD_DAYS,
                  "standing_days": B.STANDING_DAYS, "cleared_lookback_dates": B.CLEARED_LOOKBACK, "board_rows": B.BOARD,
                  "share_count_fits_up_to_pct": 100 * B.FIT_SHARE, "classes": list(B.CLASSES),
                  "price_far_times": B.PRICE_FAR, "price_near_dates": B.PRICE_NEAR_DATES,
                  "off_scale_times": B.OFF_SCALE, "off_scale_share": B.OFF_SCALE_SHARE, "off_scale_most": B.OFF_SCALE_MOST},
        "notes": NOTES, "headline": head, "totals": tot, "boards": B.boards(rows),
        "table": {"key": TABLE, "rows": len(table["rows"]), "cols": table["cols"]},
        "history": {"prefix": FOLDER + "h/", "files": len(buckets), "rule": "two hex digits: the low byte of the 32-bit FNV-1a hash of the symbol", "symbols": len(symbols)},
        "calls_eligible": False, "sizing_eligible": False, "forecast_qualified": False,
    }
    desk_raw = _encode(desk)
    table_raw = _encode({"engine": ENGINE, "version": B.VERSION, "generated_at": generated, "as_of": as_of, "dates": dates, **table})
    bucket_raw = {name: _encode({"as_of": as_of, "dates": dates, "symbols": body}) for name, body in buckets.items()}
    digests = {name: hashlib.sha256(raw).hexdigest() for name, raw in bucket_raw.items()}
    result = {"ok": True, "version": B.VERSION, "dry_run": dry, "as_of": as_of, "dates": n, "files_read": files, "records": fold.records,
              "observations": fold.observations, "symbols": len(symbols), "rows": len(rows), "read_s": read_s,
              "securities": head["securities"], "usd": head["usd"], "desk_bytes": len(desk_raw), "table_bytes": len(table_raw),
              "history_files": len(bucket_raw), "history_bytes": sum(len(v) for v in bucket_raw.values()), "missing": missing}
    if dry:
        result.update(history_written=None, seconds=round(time.time() - t0, 1), headline=head,
                      boards={k: [[r["s"], r["usd"], r["sh"], r["run"]] for r in v[:8]] for k, v in desk["boards"].items()})
        print(json.dumps({k: v for k, v in result.items() if k not in ("headline", "boards")}))
        return result
    try:
        was = (_doc(STATE).get("history") or {})
    except Exception:  # noqa: BLE001
        was = {}
    changed = [name for name in sorted(bucket_raw) if was.get(name) != digests[name]]
    with ThreadPoolExecutor(WRITERS) as pool:
        list(pool.map(lambda name: _put(FOLDER + "h/" + name + ".json", bucket_raw[name]), changed))
    _put(TABLE, table_raw)
    _put(OUT, desk_raw)                       # the desk last: it names the table and the history it stands on
    _put(STATE, _encode({"engine": ENGINE, "version": B.VERSION, "written_at": generated, "as_of": as_of,
                         "summary_generated_at": summary.get("generated_at"), "history": digests, "history_written": len(changed)}))
    result.update(history_written=len(changed), seconds=round(time.time() - t0, 1))
    print(json.dumps(result))
    return result
