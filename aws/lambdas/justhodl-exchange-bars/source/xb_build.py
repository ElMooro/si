"""xb_build - the pure half of justhodl-exchange-bars: a provider's daily rows -> the bank's own document.

No network, no AWS, no clock of its own.  The document is the price bank's own shape - a list of
{"date", "open", "high", "low", "close", "volume"} newest first - so every reader of the price bank reads it too.
"""
from datetime import date, timedelta
import math

VERSION = "1.0.0"                   # dry run ops 7137 (2026-12-01): ten symbols kept, two left to the price bank, closes within 0.5% of Massive's
# What Massive is asked for that the FMP price bank does not keep (audit ops 7134, 2026-12-01): coins and three crosses.
COINS = ("BTCUSD", "ETHUSD", "SOLUSD", "XRPUSD", "DOGEUSD", "AVAXUSD", "LINKUSD", "ADAUSD", "PEPEUSD")
CROSSES = ("AUDJPY", "EURJPY", "NZDJPY")
SYMBOLS = COINS + CROSSES
FIELDS = ("open", "high", "low", "close", "volume")
FIRST_DAY = "2015-01-01"
WINDOW_DAYS = 1800                  # one request's span
OVERLAP_DAYS = 6                    # days asked again each run: a late correction is taken, never a hole left
MIN_ROWS = 30                       # a first fill shorter than this is not a history
JUMP = 10.0                         # a close ten times the day before, or a tenth of it, is a unit slip, not a market


def num(v):
    if isinstance(v, bool) or v is None:
        return None
    try:
        f = float(v)
    except (TypeError, ValueError):
        return None
    return f if math.isfinite(f) else None


def rows_of(payload, symbol):
    """The provider's answer -> {date: row}.  A row without a date of its own, a close above zero, or of another symbol is left out."""
    got = payload if isinstance(payload, list) else (payload or {}).get("historical") if isinstance(payload, dict) else None
    out = {}
    for x in got or []:
        if not isinstance(x, dict):
            continue
        d = str(x.get("date") or "")[:10]
        try:
            date.fromisoformat(d)
        except ValueError:
            continue
        if x.get("symbol") not in (None, symbol):
            continue
        c = num(x.get("close"))
        if c is None or c <= 0:
            continue
        row = {"date": d}
        for f in FIELDS:
            v = num(x.get(f))
            if v is not None:
                row[f] = v
        out[d] = row
    return out


def windows(newest, today, first=FIRST_DAY):
    """[(from, to)] to ask: from a few days before the newest day kept (or the first day ever) to today, a span at a time, newest first."""
    start = date.fromisoformat(first) if not newest else max(date.fromisoformat(first), date.fromisoformat(newest) - timedelta(days=OVERLAP_DAYS))
    end = date.fromisoformat(today)
    out = []
    while end >= start:
        lo = max(start, end - timedelta(days=WINDOW_DAYS - 1))
        out.append((lo.isoformat(), end.isoformat()))
        end = lo - timedelta(days=1)
    return out


def merge(kept, fresh, today):
    """(document, added, changed).  The day still running is not kept: a bar is a finished day.  kept: the document as it is (or None)."""
    old = {r["date"]: r for r in kept or [] if isinstance(r, dict) and r.get("date")}
    new = dict(old)
    added = changed = 0
    for d, row in fresh.items():
        if d >= today:
            continue
        if d not in old:
            added += 1
        elif old[d] != row:
            changed += 1
        new[d] = row
    return [new[d] for d in sorted(new, reverse=True)], added, changed


def check(doc, kept):
    """None when the document may be written; else the reason it is not."""
    if len(doc) < MIN_ROWS:
        return "%d days: not a history" % len(doc)
    if kept and len(doc) < len(kept):
        return "fewer days than are kept already"
    asc = sorted(doc, key=lambda r: r["date"])
    old = {r["date"] for r in kept or []}
    for a, b in zip(asc, asc[1:]):
        if b["date"] in old:
            continue                                  # only what this run brings is judged
        if not 1.0 / JUMP <= b["close"] / a["close"] <= JUMP:
            return "the close of %s is %.3g times the day before" % (b["date"], b["close"] / a["close"])
    return None
