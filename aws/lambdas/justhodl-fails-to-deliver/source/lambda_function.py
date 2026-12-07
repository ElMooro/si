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
    data/fails-to-deliver/dealers.json      Treasuries and primary dealers: fails to deliver and to receive, weekly
                                            from July 1990, with how unusual each week is (see dealer_fails.py)

Read from the warehouse, all optional (a missing one leaves its columns empty and is named in the document):
    data/warm/massive-standin/tickers-stocks-active/latest.json.gz    what each ticker is (stock, fund, ADR ...)
    data/warm/massive-standin/_index/reference-state.json.gz          shares outstanding
    data/warm/polygon-full/grouped/<Y>/<day>.json.gz                  the twenty sessions' volume to the latest date

The desk and the table are written every run (the freshness of the desk is the freshness of this engine); a history
file is written only when its content changed, so a day with no new SEC file writes two objects.
The documents are keyed by SYMBOL as the SEC reports it; the reported CUSIPs stay where they are kept
(data/squeeze-fuel.json and its record files) and are not copied here.

Khalid, 2026-12-03: "add also treasuries and primary dealers fails to receive and fails to deliver ... and go back
with all the data to 1996 so we can clearly see what happen during crisis". That layer too asks no provider. It reads
    data/warm/nyfed-research/dealer-fails-history.json   July 1990 - March 2013, banked once (ops 7242)
    data/settlement-fails.json                           April 2013 on, kept by justhodl-settlement-fails
    data/repo-history/DTCC-TREASURY-FAILS.json           the FICC's daily figure, kept by the repo board (optional)
and it never holds the equity desk back: if it cannot be built the desk says why and the last dealers document stays.

Khalid, 2026-12-06: "extend the stock and fund to go all the way back ... im more interest in the visual chart on
number of them failing more than anything im more in gaging stress". The SEC's file starts on 22 March 2004; the
whole archive is kept by justhodl-sec-ftd-history, and this engine reads its one table of counts
    data/warm/sec-ftd-history/joined.json.gz             every settlement date since 2004: how many securities failed
and publishes data/fails-to-deliver/market-history.json - the counts, how far each stands above its own normal, the
alarm level, every alarm since 2004 and each named stretch of stress (ftd_history.py). Like the dealers layer it
never holds the desk back.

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

import dealer_fails as D
import ftd_build as B
import ftd_history as H

try:
    import borrow_read as BR          # aws/shared, bundled beside this file: the one reader of the closed borrow bank
except Exception:  # noqa: BLE001 - the desk never waits for the borrow table
    BR = None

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
DEALERS = FOLDER + "dealers.json"
DEALER_HISTORY = "data/warm/nyfed-research/dealer-fails-history.json"
DEALER_PRESENT = "data/settlement-fails.json"
DEALER_DAILY = "data/repo-history/DTCC-TREASURY-FAILS.json"
DEALER_LATE_DAYS = 21          # the report is published eight days after its week; three weeks without one is late
MARKET_TABLE = "data/warm/sec-ftd-history/joined.json.gz"
MARKET = FOLDER + "market-history.json"
MARKET_LATE_DAYS = 50          # a half month is published about two weeks after it ends, so the newest date is two to five weeks old
MARKET_NOTES = [
    "Each figure is a count of securities on one settlement date, from the SEC's own Fails-to-Deliver files: every stock and fund with a balance of shares not delivered at the clearing house. The record starts on 22 March 2004, the SEC's first date; nothing earlier was published.",
    "Until 15 September 2008 the SEC listed only balances of 10,000 shares or more. 'Failing 10,000 shares or more' is therefore the one count that means the same thing over the whole record; 'All securities' starts on 16 September 2008.",
    "'5 dates in a row' and '13 dates in a row' count the securities at 10,000 shares or more on every one of the last five or thirteen settlement dates - fails that are not clearing. Thirteen dates is Regulation SHO's close-out horizon for a threshold security.",
    "The month's level is the average of the last twenty settlement dates without the two highest and the two lowest. A single date can stand far from its neighbours for a reason of the calendar - the day after a bank holiday on which the exchanges were open, an index reconstitution, a quarterly expiry - and is not stress.",
    "Times normal compares that level with the middle date of the year before it. The five-year rank says what share of the five years before were lower. Elevated: 1.25 times normal, or above 95% of the five years and at least 1.1 times. High: 1.5 times, or a five-year high and at least 1.25 times. Extreme: twice normal. An alarm also needs the level to stand at least 25 securities above normal. Dollars step at 1.5, 2 and 3 times.",
    "The count fell by two thirds in the autumn of 2008, when the SEC required fails to be closed out by the next morning (Rule 204T, 18 September 2008). Levels before and after that rule are not on the same footing; each date is compared with its own year.",
    "A fail can come from a long sale as well as a short one, and a fund's fails often reflect how its shares are created. The file does not say why delivery failed.",
    "This is a record of what was reported. It makes no forecast and is no advice to trade.",
]
DEALER_NOTES = [
    "These are the New York Fed's figures from the weekly report its primary dealers file (FR 2004). A week runs to Wednesday and is published on the Thursday of the week after.",
    "A week's figure adds up the fails outstanding on each day of that week: a $50 million delivery that is four days late counts as $200 million. It is not the amount failing on one day and not a count of securities.",
    "A fail to deliver is a sale a dealer did not deliver; a fail to receive is a purchase it did not receive. The same unsettled trade can be in both columns, and only trades with a primary dealer on one side are counted.",
    "Treasuries include TIPS throughout and Corporate includes non-agency mortgage securities throughout, as the report had them until March 2013; since April 2013 those parts are also shown on their own. Corporate fails have been collected since July 2001, so 'All four classes' starts there.",
    "Times normal compares the last four weeks' average with the middle week of the year before them. The five-year rank says what share of the five years' four-week averages before it were lower. Elevated: twice normal, or above 95% of the five years and at least 1.25 times normal. High: four times normal, or the highest in five years and at least 1.5 times normal. Extreme: eight times normal. A class averaging under $5bn a week raises no alarm: a doubling of so little is a handful of trades.",
    "A fails charge has applied to Treasuries since May 2009 and to agency debt and agency MBS since February 2012. Fails before and after those dates are not on the same footing.",
    "The daily series is the FICC's figure for Treasury fails as the repo board keeps it from DTCC's file: one day's fails at the clearing house, to deliver and to receive added together. It is the timelier of the two and its level does not compare with the weekly figures.",
    "This is a record of what was reported. It makes no forecast and is no advice to trade.",
]
NOTES = [
    "A balance is the net number of shares that had failed to be delivered at the clearing house as of that settlement date. It is the balance outstanding, not that day's new fails.",
    "The file does not say why delivery failed. A fail is not a count of short sales, and a large balance in a fund often reflects how fund shares are created and settled.",
    "The SEC publishes each half month about two weeks after it ends. A date with no row for a security means none was reported; nothing is filled in.",
    "Dollars are shares at the SEC's own price column: the security's closing price on the day before. A price over ten times, or under a tenth of, the prices reported on both sides of it is a misprint in the file: it is set aside and that balance carries no dollar figure.",
    "A balance is in the shares of its own date, so the share count is taken back before any split executed after that date; where two readings of the count are held the larger is used. A balance above half the count is set aside and no figure is made from it.",
    "The threshold-like list applies Regulation SHO's test (10,000 shares or more and at least 0.5% of shares outstanding, five settlement days in a row) to these balances. It is this desk's arithmetic, not an exchange's official threshold list.",
    "The borrow fee and the shares on offer beside a board's rows are one broker's indicative figures from its public file of shortable stocks, read once a day. They are not a quote and other lenders differ; they are of the day the file was read, while a balance is of its settlement date a few weeks earlier. They are shown for the rows on the boards only.",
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


def borrow_boards(rows, lists):
    """The boards with the borrow bank's reading on their rows and the dear-to-borrow board; the desk's `borrow` block.
    Without the table the boards are as they were and the block says why. The reading is published for the rows on the
    boards only (borrow_read.excerpt refuses more): the bank's table stays closed."""
    if BR is None:
        return dict(lists, dear_to_borrow=[]), {"ok": False, "why": "the reader is not in this build"}
    try:
        book = BR.load(s3, S3_BUCKET)
        if not book.get("ok"):
            return dict(lists, dear_to_borrow=[]), BR.source(book)
        out, summary, shown = B.borrow_layer(rows, lists, lambda symbol: BR.look(book, symbol))
        BR.excerpt(book, shown)                           # more tickers than an excerpt may carry: refused here, nothing published
        note = BR.source(book, shown=len(shown))
        note.update(summary, dear_from_pct=B.BORROW_DEAR, very_dear_from_pct=B.BORROW_VERY_DEAR, board_rows=B.BORROW_BOARD,
                    fields={"bf": "indicative borrow fee, percent a year", "ba": "shares on offer to borrow", "bc": "1 when the file says more than ten million",
                            "bf5": "change in the fee over five sessions, points"})
        return out, note
    except Exception as e:  # noqa: BLE001 - the desk publishes without the reading and says so
        return dict(lists, dear_to_borrow=[]), {"ok": False, "why": "the borrow reading was left out: %s" % type(e).__name__}


def dealer_layer(generated):
    """The Treasury and primary-dealer document, or the reason it could not be built: (document, None) or (None, why)."""
    try:
        bank = _doc(DEALER_HISTORY)
        kept = _doc(DEALER_PRESENT)
        weeks, cols = D.join(D.read_history(bank), D.present_weeks(kept.get("classes")))
        daily = None
        try:
            h = _doc(DEALER_DAILY)
            dates, values = h.get("dates") or [], h.get("values") or []
            if dates and len(dates) == len(values) and dates == sorted(dates):
                daily = {"dates": dates, "usd": values, "kept_by": "justhodl-repo", "publisher": "DTCC (FICC)", "document": DEALER_DAILY}
        except Exception:  # noqa: BLE001
            daily = None
        check = bank.get("file_against_service") or {}
        sources = dict(bank.get("sources") or {})
        sources["present"] = {"publisher": "Federal Reserve Bank of New York", "title": "Primary Dealer Statistics (FR 2004), settlement fails",
                              "kept_by": "justhodl-settlement-fails", "document": DEALER_PRESENT, "kept_at": kept.get("generated_at"),
                              "address": "https://markets.newyorkfed.org/api/pd/"}
        doc = D.desk(weeks, cols, generated, sources, daily)
        age = (datetime.fromisoformat(generated).date() - datetime.fromisoformat(doc["as_of"]).date()).days
        doc.update(engine=ENGINE, version=B.VERSION, segments=bank.get("segments"), file_against_service={k: check.get(k) for k in ("weeks", "first", "last", "cells", "equal", "differ")},
                   quality={"newest_week": doc["as_of"], "days_old": age, "late": age > DEALER_LATE_DAYS, "late_after_days": DEALER_LATE_DAYS},
                   notes=DEALER_NOTES + ["July 1990 to January 1998 is the New York Fed's own fails file, which it has withdrawn from its site. It is read from the Internet Archive's copy of "
                                         "October 2012 and equals the New York Fed's service on %s of %s figures in the weeks both cover (%s to %s); from January 1998 the figures are the service's."
                                         % (format(check.get("equal") or 0, ","), format(check.get("cells") or 0, ","), check.get("first"), check.get("last"))])
        return doc, None
    except Exception as e:  # noqa: BLE001
        return None, "%s: %s" % (type(e).__name__, str(e)[:200])


def market_layer(generated):
    """The stock and fund fails since 2004 as a gauge: (document, None), or (None, why) when it could not be built."""
    try:
        table = _doc(MARKET_TABLE)
        doc = H.desk(table, generated)
        age = (datetime.fromisoformat(generated).date() - datetime.fromisoformat(doc["last"]).date()).days
        doc.update(engine=ENGINE, version=B.VERSION, kept_by="justhodl-sec-ftd-history", table=MARKET_TABLE,
                   quality={"newest_date": doc["last"], "days_old": age, "late": age > MARKET_LATE_DAYS, "late_after_days": MARKET_LATE_DAYS,
                            "archives": table.get("files"), "archives_advertised": table.get("advertised"), "complete": table.get("complete"),
                            "half_months_not_listed_by_the_sec": table.get("missing_half_months")},
                   notes=MARKET_NOTES)
        return doc, None
    except Exception as e:  # noqa: BLE001
        return None, "%s: %s" % (type(e).__name__, str(e)[:200])


def market_summary(doc, why):
    """What the desk itself says of the long record: where it is and the gauge's reading on the newest date."""
    if doc is None:
        return {"ok": False, "key": MARKET, "reason": why}
    return {"ok": True, "key": MARKET, "late": doc["quality"]["late"], **{k: v for k, v in H.summary(doc).items() if k not in ("available", "key")}}


def dealer_summary(doc, why):
    """What the desk itself says of the dealers layer: where it is and the newest week in a few figures."""
    if doc is None:
        return {"ok": False, "key": DEALERS, "reason": why}
    return {"ok": True, "key": DEALERS, "as_of": doc["as_of"], "first_week": doc["weeks"][0], "weeks": len(doc["weeks"]), "late": doc["quality"]["late"],
            "headline": doc["headline"],
            "classes": [{"key": c["key"], "name": c["name"], "level": c["level"], "level_name": c["level_name"],
                         **{s: None if c[s] is None else {k: c[s][k] for k in ("week", "usd_mn", "average_usd_mn", "normal_usd_mn", "x", "rank_5y", "level")} for s in D.SIDES}}
                        for c in doc["classes"]]}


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
    desk["boards"], desk["borrow"] = borrow_boards(rows, desk["boards"])
    dealers, dealers_why = dealer_layer(generated)
    desk["dealers"] = dealer_summary(dealers, dealers_why)
    dealers_raw = None if dealers is None else _encode(dealers)
    market, market_why = market_layer(generated)
    desk["market_history"] = market_summary(market, market_why)
    market_raw = None if market is None else _encode(market)
    desk_raw = _encode(desk)
    table_raw = _encode({"engine": ENGINE, "version": B.VERSION, "generated_at": generated, "as_of": as_of, "dates": dates, **table})
    bucket_raw = {name: _encode({"as_of": as_of, "dates": dates, "symbols": body}) for name, body in buckets.items()}
    digests = {name: hashlib.sha256(raw).hexdigest() for name, raw in bucket_raw.items()}
    result = {"ok": True, "version": B.VERSION, "dry_run": dry, "as_of": as_of, "dates": n, "files_read": files, "records": fold.records,
              "observations": fold.observations, "symbols": len(symbols), "rows": len(rows), "read_s": read_s,
              "securities": head["securities"], "usd": head["usd"], "desk_bytes": len(desk_raw), "table_bytes": len(table_raw),
              "history_files": len(bucket_raw), "history_bytes": sum(len(v) for v in bucket_raw.values()), "missing": missing,
              "dealers": {"ok": dealers is not None, "reason": dealers_why, "bytes": None if dealers_raw is None else len(dealers_raw),
                          "as_of": None if dealers is None else dealers["as_of"], "weeks": None if dealers is None else len(dealers["weeks"]),
                          "highest_level": None if dealers is None else dealers["headline"]["highest_level_name"]},
              "borrow": {k: desk["borrow"].get(k) for k in ("ok", "why", "day", "with_a_reading", "dear", "very_dear", "tickers_shown")},
              "market_history": {"ok": market is not None, "reason": market_why, "bytes": None if market_raw is None else len(market_raw),
                                 "first": None if market is None else market["first"], "last": None if market is None else market["last"],
                                 "dates": None if market is None else len(market["dates"]), "level": None if market is None else market["headline"]["level"]}}
    if dry:
        result.update(history_written=None, seconds=round(time.time() - t0, 1), headline=head,
                      boards={k: [[r["s"], r["usd"], r["sh"], r["run"]] for r in v[:8]] for k, v in desk["boards"].items()},
                      borrow_note=desk["borrow"],
                      borrow_boards={k: [[r["s"], r.get("bf"), r.get("ba"), r.get("bc", 0), r.get("bf5"), r["usd"], r["sh"]] for r in desk["boards"][k][:12]]
                                     for k in ("dear_to_borrow", "largest_usd", "largest_stocks_usd", "threshold_like")},
                      borrow_rows_with_a_reading={k: sum(1 for r in v if "bf" in r or "ba" in r) for k, v in desk["boards"].items()})
        print(json.dumps({k: v for k, v in result.items() if k not in ("headline", "boards", "borrow_note", "borrow_boards", "borrow_rows_with_a_reading")}))
        return result
    try:
        was = (_doc(STATE).get("history") or {})
    except Exception:  # noqa: BLE001
        was = {}
    changed = [name for name in sorted(bucket_raw) if was.get(name) != digests[name]]
    with ThreadPoolExecutor(WRITERS) as pool:
        list(pool.map(lambda name: _put(FOLDER + "h/" + name + ".json", bucket_raw[name]), changed))
    _put(TABLE, table_raw)
    if dealers_raw is not None:
        _put(DEALERS, dealers_raw)
    if market_raw is not None:
        _put(MARKET, market_raw)
    _put(OUT, desk_raw)                       # the desk last: it names the table, the histories and the dealers document it stands on
    _put(STATE, _encode({"engine": ENGINE, "version": B.VERSION, "written_at": generated, "as_of": as_of,
                         "summary_generated_at": summary.get("generated_at"), "history": digests, "history_written": len(changed)}))
    result.update(history_written=len(changed), seconds=round(time.time() - t0, 1))
    print(json.dumps(result))
    return result
