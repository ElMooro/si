"""ai_build - a ticker's whole history of dividends and of splits, from the banks' monthly files.  Pure: no network, no clock.

The Polygon bank keeps Massive's dividends and splits by MONTH (296 and 321 files, 2.1 million and 29 thousand rows,
every row inside its month's file - measured 2026-12-02, ops 7154).  An engine asks by TICKER.  This module turns the
months into one document a ticker, in the shape aws/shared/massive_standin.py reads from the shelf:

    {"ticker": "KO", "complete": true, "results": [<Massive's own rows, newest first>], "sources": [...]}

A ticker on the list with no row gets a document with no results: "none" is an answer, and the stand-in must be able to
give it (an engine that is refused takes the ticker for failed).

The day Massive stops, the Polygon bank's months stop being rewritten.  Only then are FMP's calendar months read too:
a row dated after the bank's last write, of a ticker on the list, that the bank does not hold, is added in Massive's
field names with stand_in_source saying where it came from.  While Massive answers, FMP adds nothing: the document is
what Massive itself would say (six tickers compared row for row, ops 7154).
"""
from datetime import date, timedelta
import hashlib
import json

VERSION = "1.1.0"            # 1.1.0 (2026-12-03): the whole market's recent splits as one list, for an engine that asks by date and not by ticker
RECENT_DAYS = 500            # how far back that list reaches
DATE = {"dividends": "ex_dividend_date", "splits": "execution_date"}
SINCE = {"dividends": "2000-08", "splits": "1993-06"}        # where the Polygon bank's months begin
FMP_SET = {"dividends": "dividends-calendar", "splits": "splits-calendar"}
FREEZE_DAYS = 3            # the bank's newest month file older than this: Massive has stopped feeding it
NEAR_DAYS = 3              # an FMP row this close to a row the bank holds is the same event under another date
FREQUENCY = {"weekly": 52, "bi-monthly": 24, "monthly": 12, "quarterly": 4, "semi-annual": 2, "semi-annually": 2, "semiannual": 2,
             "annual": 1, "annually": 1}
MIN_LISTED = 5000          # a list of listings shorter than this is not the list
MIN_MONTHS = {"dividends": 280, "splits": 300}
MAX_DROP = 0.02            # rows of listed tickers may not fall by more than this from one run to the next


def rows_of(doc):
    if isinstance(doc, list):
        return [x for x in doc if isinstance(x, dict)]
    if isinstance(doc, dict):
        for name in ("results", "data", "rows"):
            if isinstance(doc.get(name), list):
                return [x for x in doc[name] if isinstance(x, dict)]
    return []


def spell(symbol):
    """FMP writes a share class with a dash (BRK-B); the list of listings and Massive write a dot (BRK.B)."""
    return str(symbol or "").strip().upper().replace("-", ".")


def collect(what, month_rows, wanted, into=None):
    """Add one month's rows of the wanted tickers to {ticker: [row, ...]}; rows are kept as they are."""
    into = {} if into is None else into
    field = DATE[what]
    for row in month_rows:
        ticker = row.get("ticker")
        if ticker in wanted and row.get(field):
            into.setdefault(ticker, []).append(row)
    return into


def frozen(newest_written, today):
    """Has the bank's newest month file gone unwritten for FREEZE_DAYS (both are dates)?"""
    return newest_written is None or (today - newest_written).days > FREEZE_DAYS


def _number(value):
    try:
        out = float(value)
    except (TypeError, ValueError):
        return None
    return out if out == out and out not in (float("inf"), float("-inf")) else None


def shape(what, row):
    """An FMP calendar row in Massive's field names, or None.  Nothing FMP does not say is filled in."""
    ticker, day = spell(row.get("symbol")), str(row.get("date") or "")[:10]
    if not ticker or len(day) != 10:
        return None
    if what == "dividends":
        amount = _number(row.get("dividend"))
        if amount is None or amount <= 0:
            return None
        out = {"ticker": ticker, "ex_dividend_date": day, "cash_amount": amount}
        for ours, theirs in (("record_date", "recordDate"), ("pay_date", "paymentDate"), ("declaration_date", "declarationDate")):
            text = str(row.get(theirs) or "")[:10]
            if len(text) == 10:
                out[ours] = text
        times = FREQUENCY.get(str(row.get("frequency") or "").strip().lower())
        if times:
            out["frequency"] = times
        out["stand_in_source"] = "fmp dividends-calendar"
        return out
    top, bottom = _number(row.get("numerator")), _number(row.get("denominator"))
    if not top or not bottom or top <= 0 or bottom <= 0:
        return None
    whole = lambda v: int(v) if float(v).is_integer() else v             # noqa: E731
    return {"ticker": ticker, "execution_date": day, "split_from": whole(bottom), "split_to": whole(top), "stand_in_source": "fmp splits-calendar"}


def _days_apart(a, b):
    return abs((date.fromisoformat(a) - date.fromisoformat(b)).days)


def top_up(what, by_ticker, fmp_rows, wanted, after):
    """Add FMP's rows dated AFTER `after` (the day the bank was last written) that the bank does not hold.  Returns how many."""
    field, added = DATE[what], 0
    for raw in fmp_rows:
        row = shape(what, raw)
        if row is None or row["ticker"] not in wanted or row[field] <= after.isoformat():
            continue
        held = by_ticker.setdefault(row["ticker"], [])
        if any(_days_apart(str(x.get(field))[:10], row[field]) <= NEAR_DAYS for x in held if x.get(field)):
            continue
        held.append(row)
        added += 1
    return added


def document(what, ticker, rows):
    """The shelf document of one ticker: every row it has, newest first; the same rows always give the same bytes."""
    field = DATE[what]
    rows = sorted(rows, key=lambda r: (str(r.get(field)), str(r.get("id") or ""), json.dumps(r, sort_keys=True)), reverse=True)
    sources = ["polygon-bank %s (Massive's own rows, months since %s)" % (what, SINCE[what])]
    if any(r.get("stand_in_source") for r in rows):
        sources.append("fmp %s (rows dated after Massive stopped feeding the bank)" % FMP_SET[what])
    return {"ticker": ticker, "complete": True, "results": rows, "sources": sources}


def recent_splits(docs, today):
    """Every listed ticker's splits executed in the last RECENT_DAYS, oldest first, in Massive's field names: what
    /v3/reference/splits?execution_date.gte=<day> gives.  docs: {ticker: the shelf document}.  The same rows always give
    the same bytes.  (justhodl-katlin asks Massive that way to rebase its own bars; the list keeps it answered.)
    Laid beside Massive's own answer (ops 7194, 2026-12-03): the same split on 357 of 357 listed tickers since 2026-08-29."""
    since = (today - timedelta(days=RECENT_DAYS)).isoformat()
    rows = []
    for ticker in sorted(docs):
        for r in (docs[ticker] or {}).get("results") or []:
            day = str(r.get("execution_date") or "")[:10]
            a, b = _number(r.get("split_from")), _number(r.get("split_to"))
            if len(day) == 10 and day >= since and a and b and a > 0 and b > 0:
                row = {"ticker": ticker, "execution_date": day, "split_from": a, "split_to": b}
                if r.get("stand_in_source"):
                    row["stand_in_source"] = r["stand_in_source"]
                rows.append(row)
    rows.sort(key=lambda r: (r["execution_date"], r["ticker"], r["split_from"], r["split_to"]))
    return {"schema": "splits-recent.v1", "since": since, "count": len(rows), "results": rows,
            "what": "Every listed ticker's splits executed since that day, oldest first, in Massive's field names (ticker, execution_date, split_from, split_to)."}


def digest(doc):
    return hashlib.sha1(json.dumps(doc, sort_keys=True, separators=(",", ":")).encode()).hexdigest()[:16]


def encode(doc):
    return json.dumps(doc, sort_keys=True, separators=(",", ":")).encode()


def check(what, listed, months_read, rows_now, rows_before):
    """Reasons not to write this run (an empty list = write).  A bad read must never replace good documents."""
    why = []
    if listed < MIN_LISTED:
        why.append("the list of listings holds %d tickers (under %d)" % (listed, MIN_LISTED))
    if months_read < MIN_MONTHS[what]:
        why.append("%d month files of %s were read (under %d)" % (months_read, what, MIN_MONTHS[what]))
    if rows_before and rows_now < rows_before * (1 - MAX_DROP):
        why.append("%s rows fell from %d to %d" % (what, rows_before, rows_now))
    return why

