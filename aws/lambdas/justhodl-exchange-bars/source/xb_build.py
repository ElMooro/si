"""xb_build - the pure half of justhodl-exchange-bars: a provider's daily rows -> the bank's own document.

No network, no AWS, no clock of its own.  The document is the price bank's own shape - a list of
{"date", "open", "high", "low", "close", "volume"} newest first - so every reader of the price bank reads it too.
"""
from datetime import date, datetime, timedelta, timezone
import math
import re

VERSION = "1.1.0"                   # 1.0.0 (ops 7137): twelve named symbols.  1.1.0 (ops 7160, 7161): every coin of Massive's own day files + the day file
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
# 1.1.0 - the whole coin market.  One engine (the crypto 200-day radar) asks Massive for the whole-market coin file of a
# day.  The coins in it are the ones Massive itself files (358 against the dollar on 2026-12-01; FMP quotes 312 of them):
# the universe is read from Massive's newest day files as the warehouse keeps them, so it stays what it last was the day
# Massive stops.  Measured (ops 7160): FMP's "volume" of a coin is the DOLLARS traded, worldwide (BTCUSD 11.7 billion on
# 2026-12-01 at 59,565; 3.2 to 7.1 times Massive's own dollars on the radar's coins) - never a count of coins.
# Dry run ops 7161: of 37 coins built beside Massive's file of 2026-12-01, the close is within 1% on 36; every stamp equal.
UNIVERSE_FILES = 10                 # Massive's newest day files the universe is read from
UNIVERSE_DAYS = 1800                # a universe coin's first fill: one request's span
UNIVERSE_MAX = 420                  # never more coins than this a run
DAY_SHARE = 0.5                     # a built day file holding fewer than this share of the coins kept is not the market
DAY_MIN = 20
FROZEN_AFTER = 2                    # Massive's own file missing this many days running: the built one takes its place
RETRY_DAYS = 7                      # a coin FMP has no history of is asked again after this many days
DAYS_BACK = 7                       # the days a run looks back over
COIN_RE = re.compile(r"[A-Z0-9]{1,12}USD")
DAY_MS = 86400000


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


# ----------------------------------------------------------------------------------------------- 1.1.0: the coin market
def universe(day_files):
    """Massive's whole-market coin files -> the coins quoted against the dollar, the most dollars traded first."""
    best = {}
    for doc in day_files:
        rows = doc.get("results") if isinstance(doc, dict) else None
        for x in rows or []:
            if not isinstance(x, dict):
                continue
            t = str(x.get("T") or "")
            c = num(x.get("c"))
            if not t.startswith("X:") or not COIN_RE.fullmatch(t[2:]) or not c or c <= 0:
                continue
            traded = c * (num(x.get("v")) or 0.0)
            best[t[2:]] = max(best.get(t[2:], 0.0), traded)
    return sorted(best, key=lambda s: (-best[s], s))


def first_day(symbol, today):
    """The first day asked on a first fill: the whole history of a named symbol, one request's span of any other coin."""
    if symbol in SYMBOLS:
        return FIRST_DAY
    return (date.fromisoformat(today) - timedelta(days=UNIVERSE_DAYS - 1)).isoformat()


def clean_tail(doc):
    """A small coin's first fill, newest first: only the days since its last unit slip.  -> (document, the day it starts at or None)."""
    for i in range(len(doc) - 1):
        if not 1.0 / JUMP <= doc[i]["close"] / doc[i + 1]["close"] <= JUMP:
            return doc[:i + 1], doc[i]["date"]
    return doc, None


def recent(doc, since):
    """{date: row} of a daily document's rows dated `since` or later (any order)."""
    out = {}
    for r in doc or []:
        if isinstance(r, dict):
            d = str(r.get("date") or "")[:10]
            if len(d) == 10 and d >= since:
                out[d] = r
    return out


def day_row(symbol, row):
    """One coin's finished day in Massive's field names, or None.  v is coins, as Massive's is: FMP's dollars traded / the close."""
    c = num(row.get("close"))
    if c is None or c <= 0:
        return None
    out = {"T": "X:" + symbol}
    dollars = num(row.get("volume"))
    if dollars is not None and dollars >= 0:
        out["v"] = round(dollars / c, 6)
    for ours, theirs in (("o", "open"), ("c", "close"), ("h", "high"), ("l", "low")):
        v = num(row.get(theirs))
        if v is not None:
            out[ours] = v
    y, m, d = (int(p) for p in str(row["date"])[:10].split("-"))
    out["t"] = int(datetime(y, m, d, tzinfo=timezone.utc).timestamp() * 1000) + DAY_MS - 1      # Massive stamps a day's row at its last millisecond
    return out


def day_file(day, kept, coins):
    """(the whole-market coin file of one day in Massive's shape, how many coins are in it).  kept: {symbol: {date: row}}."""
    rows = []
    for symbol in sorted(coins):
        row = (kept.get(symbol) or {}).get(day)
        got = day_row(symbol, row) if row else None
        if got:
            rows.append(got)
    doc = {"adjusted": True, "queryCount": len(rows), "resultsCount": len(rows), "status": "OK", "request_id": "stand-in", "results": rows,
           "sources": ["fmp historical-price-eod/full, as the warehouse keeps it; v = FMP's dollars traded / the close"]}
    return doc, len(rows)


def enough(n, holding):
    """Is a built day file the market?  holding: how many coins the warehouse keeps a history of."""
    return n >= max(DAY_MIN, DAY_SHARE * holding)


def missing_run(days_newest_first, massive_days):
    """How many days running, counted back from yesterday, Massive's own day file is missing."""
    n = 0
    for d in days_newest_first:
        if d in massive_days:
            break
        n += 1
    return n


def beside(ours, theirs):
    """A built day file beside Massive's own of the same day (counts only)."""
    a = {r["T"]: r for r in (ours or {}).get("results") or []}
    b = {r.get("T"): r for r in (theirs or {}).get("results") or [] if isinstance(r, dict) and num(r.get("c"))}
    both = [t for t in a if t in b]
    ratio = sorted((a[t]["v"] * a[t]["c"]) / (num(b[t]["v"]) * num(b[t]["c"])) for t in both if a[t].get("v") and num(b[t].get("v")))
    return {"coins_built": len(a), "coins_massive": len(b), "on_both": len(both),
            "close_within_1_percent": sum(1 for t in both if abs(a[t]["c"] / num(b[t]["c"]) - 1) <= 0.01),
            "dollars_traded_over_massives_median": round(ratio[len(ratio) // 2], 2) if ratio else None}
