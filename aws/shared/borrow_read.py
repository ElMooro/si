"""borrow_read - the one reader of the borrow bank for engines.

The bank (justhodl-borrow-bank) keeps one broker's public file of shortable stocks: for each United States ticker an
indicative borrow fee (percent a year), the rebate, the shares on offer, and how each has moved. The table is CLOSED
(it lives outside data/, a stranger gets 403) and its publisher states no terms for republishing it, so the rule for
every engine that reads it is the one this module enforces:

    an engine may use any ticker's reading in its own arithmetic, and may PUBLISH the reading only for the rows it
    shows on its own boards - never the table. `excerpt()` refuses a request for more than MOST tickers.

Nothing here asks a provider: a bank is the one that asks. Nothing here raises: an engine without the table goes on
without it and says so (`load()["ok"] is False`, with the reason).

    book = borrow_read.load(s3)                 # once a run
    one = borrow_read.look(book, "GME")         # {"fee": 1.83, "available": 3400000, "fee_5d": 0.2, ...} or None
    rows = borrow_read.excerpt(book, tickers)   # {ticker: reading} for the rows a board shows
    note = borrow_read.source(book)             # what a document says about where the figures come from
"""
from datetime import date, datetime, timezone
import gzip
import json

VERSION = "1.0.0"
BUCKET = "justhodl-dashboard-live"
LATEST = "borrow-bank/us/latest.json.gz"
FIELDS = ("fee", "rebate", "available", "capped", "fee_1d", "fee_5d", "available_5d_pct", "days")
STALE_DAYS = 6                  # calendar days: a table older than this is not used (a long weekend is four)
MOST = 800                      # the most tickers one document may carry a reading for: an excerpt, never the table
DEAR = 10.0                     # percent a year: from here a short pays a real carry
VERY_DEAR = 50.0
SCARCE_SHARES = 10000           # fewer shares than this on offer: the borrow can be called away
LEVELS = ((100.0, "over 100%"), (50.0, "50 to 100%"), (25.0, "25 to 50%"), (10.0, "10 to 25%"), (5.0, "5 to 10%"), (1.0, "1 to 5%"))
LOWEST = "under 1%"
RULE = ("One broker's indicative fee and shares on offer, read once a day from its public file; not a quote, and other "
        "lenders differ. Shown for the rows on these boards only.")


def _day(text):
    try:
        return date.fromisoformat(str(text)[:10])
    except ValueError:
        return None


def parse(raw, today=None):
    """The bank's newest table as a book. `raw` is the object's bytes (gzip or plain)."""
    try:
        if raw[:2] == b"\x1f\x8b":
            raw = gzip.decompress(raw)
        doc = json.loads(raw)
    except (OSError, ValueError, TypeError) as exc:
        return {"ok": False, "why": "the table could not be read: %s" % type(exc).__name__, "rows": {}}
    rows = doc.get("rows") if isinstance(doc, dict) else None
    if not isinstance(doc, dict) or doc.get("schema") != "borrow-latest.v1" or not isinstance(rows, dict) or not rows:
        return {"ok": False, "why": "the table is not the bank's newest-table document", "rows": {}}
    day = _day(doc.get("day"))
    today = today or datetime.now(timezone.utc).date()
    age = None if day is None else (today - day).days
    us = doc.get("us") or {}
    book = {"ok": True, "why": None, "day": doc.get("day"), "age_days": age, "tickers": len(rows), "sessions_held": doc.get("sessions_held"),
            "file_time_new_york": us.get("file_time_new_york"), "fee_median": us.get("fee_median"), "fee_over_10": us.get("fee_over_10"),
            "fee_over_50": us.get("fee_over_50"), "rows": rows}
    if age is None or age > STALE_DAYS or age < -1:
        book.update(ok=False, why="the table is of %s, %s days from today: not used" % (doc.get("day"), age), rows={})
    return book


def load(s3, bucket=BUCKET, today=None):
    """The book, or {"ok": False, "why": ...} - never an exception."""
    try:
        raw = s3.get_object(Bucket=bucket, Key=LATEST)["Body"].read()
    except Exception as exc:  # noqa: BLE001 - an engine goes on without the table
        return {"ok": False, "why": "the borrow bank's table was not there: %s" % type(exc).__name__, "rows": {}}
    return parse(raw, today)


def key(symbol):
    """The bank's spelling of a ticker: upper case, a class after a dot (BRK.B; also given as BRK-B, BRK/B or BRK B)."""
    text = str(symbol or "").strip().upper()
    for mark in ("-", "/", " "):
        if mark in text and text.count(mark) == 1:
            head, tail = text.split(mark)
            if head.isalpha() and tail.isalpha() and len(tail) <= 2:
                return head + "." + tail
    return text


def look(book, symbol):
    """One ticker's reading as a dict of FIELDS, or None."""
    row = (book or {}).get("rows", {}).get(key(symbol))
    if not isinstance(row, (list, tuple)) or len(row) < 4:
        return None
    out = dict(zip(FIELDS, list(row) + [None] * (len(FIELDS) - len(row))))
    out["capped"] = bool(out["capped"])
    return out


def level(fee):
    """The fee's band in words, the bands the Borrow cost page draws."""
    if not isinstance(fee, (int, float)) or isinstance(fee, bool):
        return None
    for floor, label in LEVELS:
        if fee >= floor:
            return label
    return LOWEST


def carry_pct(fee, days):
    """What the fee takes from a short held `days` calendar days, in percent of the position (simple, not compounded)."""
    if not isinstance(fee, (int, float)) or isinstance(fee, bool) or not days or days < 0:
        return None
    return round(fee * days / 365.0, 3)


def is_dear(reading, floor=DEAR):
    return bool(reading) and isinstance(reading.get("fee"), (int, float)) and reading["fee"] >= floor


def is_scarce(reading, floor=SCARCE_SHARES):
    return bool(reading) and not reading.get("capped") and isinstance(reading.get("available"), (int, float)) and reading["available"] < floor


def excerpt(book, symbols, most=MOST):
    """{symbol as given: reading} for the rows a board shows. More than `most` distinct symbols is not an excerpt: refused."""
    wanted = []
    seen = set()
    for s in symbols:
        if s not in seen:
            seen.add(s)
            wanted.append(s)
    if len(wanted) > min(most, MOST):
        raise ValueError("%d tickers asked for: a document carries the borrow reading for at most %d (its own boards), never the table" % (len(wanted), min(most, MOST)))
    out = {}
    for s in wanted:
        reading = look(book, s)
        if reading is not None:
            out[s] = reading
    return out


def source(book, shown=None):
    """What a document says about where its borrow figures come from."""
    book = book or {}
    out = {"reader": "borrow_read %s" % VERSION, "bank": "justhodl-borrow-bank", "ok": bool(book.get("ok")), "why": book.get("why"),
           "day": book.get("day"), "file_time_new_york": book.get("file_time_new_york"), "tickers_in_the_bank": book.get("tickers"),
           "sessions_held": book.get("sessions_held"), "market_fee_median": book.get("fee_median"), "rule": RULE,
           "dear_from_pct": DEAR, "very_dear_from_pct": VERY_DEAR, "scarce_under_shares": SCARCE_SHARES}
    if shown is not None:
        out["tickers_shown"] = shown
    return out
