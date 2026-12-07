"""sec_statements - read a company's income statement, balance sheet and cash flow statement, in the paid source's own
shape, from the system's own bank of SEC filings (justhodl-fundamentals-history).

Khalid, 2026-12-07: "Everything should read the new bank. We are moving away from all paid sources so we should rely
on our bank and data.html to feed all engines."

The engines ask for statements the way the paid source (FMP) serves them: /stable/income-statement?symbol=&period=
&limit=, and its two sisters.  The bank works those three out for every company and keeps them inside the company's
document (data/warm/fundamentals-history/t/<TICKER>.json.gz, under `statements`: the columns once, the rows as lists).
This module only READS them - it holds no mapping, so the bank can better its statements without one engine being
redeployed:

    rows(path, symbol, period, limit, read_json, known)   -> [row, ...] newest first, or None when the bank has none
    mode(function_name, read)                 -> "first" | "off"   (the switch file; no file = off)
    alive(read)                               -> has the bank run in the last two days
    tickers(read)                             -> the companies the bank holds in full (so a stranger costs no read)

None - and the caller goes on to the paid bank as before - when the company has no document (a foreign filer, a fund),
when its document was built before the bank kept statements, when the bank judged it could not make that statement
(its leading lines missing for the newest period), or when the newest period the bank holds is older than a company
that files on time could be (it stopped filing, or files in a way the bank does not read).

No network of its own: `read(key)` is the caller's reader of one bucket object (bytes or None), `read_json(key)` the
caller's reader of one decoded document.
"""
import json
import os
import time
from datetime import datetime, timezone

VERSION = "1.1.0"
ROOT = "data/warm/fundamentals-history/"
COMPANY = ROOT + "t/%s.json.gz"
SWITCH = ROOT + "_door.json"                    # {"statements": "first" | "off", "only": [function, ...] | null, "except": [function, ...]}
HEARTBEAT = ROOT + "_heartbeat.json"            # {"generated_at", "version", "companies", "tickers"}: written by the bank at every run
SCHEMA = "sec-statements.v1"                    # the `statements` block of a company's document
MAX_AGE_DAYS = 2.0                              # the bank runs daily; silent for longer than this, it does not stand in
PATHS = ("income-statement", "balance-sheet-statement", "cash-flow-statement")
SOURCE = "sec-fundamentals"
PERIODS = ("annual", "fy", "quarter", "q1", "q2", "q3", "q4")
MAX_YEAR_AGE_DAYS = 465                         # a yearly report is due within three months of the year's end: a newest year older than this is behind
MAX_QUARTER_AGE_DAYS = 200                      # a year's last quarter comes with the yearly report, so the newest quarter can be half a year old
TODAY = None                                    # "YYYY-MM-DD" to fix the day (tests); None = the clock


def spell(symbol):
    """The bank writes a share class with a dash (BRK-B); the paid source's callers write either."""
    return str(symbol or "").strip().upper().replace(".", "-").replace("/", "-")


def _ordinal(day):
    try:
        return datetime(int(day[0:4]), int(day[5:7]), int(day[8:10])).toordinal()
    except (TypeError, ValueError, IndexError):
        return None


def rows_from(doc, path, period="annual", limit=None, symbol=None, today=None):
    """The rows the bank kept for one statement of one company, as the paid source serves them (a dict a row, newest
    first) - or None.  period: 'annual' | 'FY' | 'quarter' | 'Q1'..'Q4'.  today ("YYYY-MM-DD"): when given, a
    statement whose newest period is older than a company filing on time could be is not served."""
    p = str(period or "annual").lower()
    if path not in PATHS or p not in PERIODS or not isinstance(doc, dict):
        return None
    kept = doc.get("statements")
    if not isinstance(kept, dict) or kept.get("schema") != SCHEMA:
        return None                                  # built before the bank kept statements
    columns, block = (kept.get("columns") or {}).get(path), kept.get(path)
    if not isinstance(columns, list) or not isinstance(block, dict):
        return None
    held = block.get("annual" if p in ("annual", "fy") else "quarter")
    if not isinstance(held, list) or not held:
        return None                                  # the bank judged it could not make this statement
    try:
        at_period, at_symbol, at_date = columns.index("period"), columns.index("symbol"), columns.index("date")
    except ValueError:
        return None
    if today:
        yearly = p in ("annual", "fy")
        newest, now = _ordinal(str(held[0][at_date]) if isinstance(held[0], list) and len(held[0]) > at_date else None), _ordinal(today)
        if newest is None or now is None or now - newest > (MAX_YEAR_AGE_DAYS if yearly else MAX_QUARTER_AGE_DAYS):
            return None                              # behind: the paid bank is asked instead
    asked = str(symbol or doc.get("ticker") or "").upper()
    quarter = p.upper() if p in ("q1", "q2", "q3", "q4") else None
    out = []
    for values in held:
        if not isinstance(values, list) or len(values) != len(columns):
            return None                              # not the shape promised: nothing is guessed
        if quarter and values[at_period] != quarter:
            continue
        row = dict(zip(columns, values))
        row[columns[at_symbol]] = asked
        out.append(row)
        if limit and len(out) >= int(limit):
            break
    return out or None


# ------------------------------------------------------------------------------------------------- the bucket, through the caller's reader
_STATE = {"switch": (0.0, None), "heartbeat": (0.0, None), "known": (None, None)}
TTL_S = 900.0


def _small(kind, key, read, now=None):
    now = time.time() if now is None else now
    at, doc = _STATE[kind]
    if doc is not None and now - at < TTL_S:
        return doc
    try:
        raw = read(key)
        doc = json.loads(raw) if raw else {}
    except Exception:                                # noqa: BLE001
        doc = {}
    _STATE[kind] = (now, doc if isinstance(doc, dict) else {})
    return _STATE[kind][1]


def mode(function_name, read, now=None):
    """"first" when the switch says this function's statement requests are answered from the bank first; else "off".
    No switch file, or one that cannot be read, is off: nothing changes until the switch is set."""
    sw = _small("switch", SWITCH, read, now)
    if sw.get("statements") != "first":
        return "off"
    name = function_name if function_name is not None else os.environ.get("AWS_LAMBDA_FUNCTION_NAME", "")
    if name in (sw.get("except") or []):
        return "off"
    only = sw.get("only")
    if isinstance(only, list) and name not in only:
        return "off"
    return "first"


def alive(read, now=None):
    """Has the bank run within MAX_AGE_DAYS?  (A company's own document is rewritten only when it files; the bank's
    heartbeat is the clock.)"""
    hb = _small("heartbeat", HEARTBEAT, read, now)
    try:
        t = datetime.fromisoformat(str(hb.get("generated_at")).replace("Z", "+00:00"))
        if t.tzinfo is None:
            t = t.replace(tzinfo=timezone.utc)
    except Exception:                                # noqa: BLE001
        return False
    current = datetime.fromtimestamp(now, timezone.utc) if now is not None else datetime.now(timezone.utc)
    return (current - t).total_seconds() <= MAX_AGE_DAYS * 86400


def tickers(read, now=None):
    """The companies whose document the bank holds in full (the heartbeat lists them), as a set - or None when the
    heartbeat does not say, and the caller finds out by reading."""
    hb = _small("heartbeat", HEARTBEAT, read, now)
    listed = hb.get("tickers")
    if not isinstance(listed, list):
        return None
    of, made = _STATE["known"]
    if of is not listed:
        made = frozenset(str(t) for t in listed)
        _STATE["known"] = (listed, made)
    return made


def forget():
    """Drop what is remembered of the switch and the heartbeat (tests; a long-lived container re-reads every TTL_S)."""
    _STATE["switch"], _STATE["heartbeat"], _STATE["known"] = (0.0, None), (0.0, None), (None, None)


def rows(path, symbol, period="annual", limit=None, read_json=None, known=None):
    """One company's statement rows from the bank, or None.  read_json(key) -> the decoded document or None; known =
    the set of companies the bank holds (tickers()), so a foreign filer or a fund costs no read."""
    if path not in PATHS or not symbol or read_json is None:
        return None
    name = spell(symbol)
    if known is not None and name not in known:
        return None
    doc = read_json(COMPANY % name)
    return rows_from(doc, path, period, limit, symbol, today=TODAY or time.strftime("%Y-%m-%d", time.gmtime())) if doc else None
