"""sharadar_pit - point-in-time reads of Khalid's private Sharadar bank (see sharadar_bank) for backtests.

Survivorship-free questions a backtest asks:
  members_on(day)        the S&P 500 members on that day (current list with every later change undone)
  prices_on(day, kind)   every US stock's (or fund's) bar that day, including names that later delisted
  dead_bars(ticker)      a delisted stock's whole life of daily bars
  financials_known(ticker, day)  the latest as-first-reported quarter whose datekey (the day it became public) is on
                         or before day - no look-ahead, no restatements
  delisted()             {ticker: last price day} for every delisted US stock

Everything reads sharadar-bank/ (private). Returns None or {} when the bank has nothing yet, so callers fall back.
"""
from __future__ import annotations

import sharadar_bank as B

_CACHE = {}


def _doc(s3, k):
    if k not in _CACHE:
        _CACHE[k] = B.get_json(s3, k, None)
    return _CACHE[k]


def members_on(day, s3=None):
    s3 = s3 or B.s3c()
    doc = _doc(s3, "sharadar-bank/sp500.json")
    if not doc or not doc.get("current"):
        return None
    m = set(doc["current"])
    for d, action, t, *_ in sorted(doc.get("changes") or [], key=lambda x: x[0], reverse=True):
        if d <= day:
            break
        if action == "added":
            m.discard(t)
        elif action == "removed":
            m.add(t)
    return sorted(m)


def prices_on(day, kind="sep", s3=None):
    """{ticker: {open, high, low, close, volume, closeadj, closeunadj}} or {} (daily valuations for kind='daily')."""
    s3 = s3 or B.s3c()
    raw = B.get_json(s3, B.day_key(kind, day), {}) or {}
    cols = B.DAILY_COLS if kind == "daily" else B.SEP_COLS
    return {t: dict(zip(cols, v)) for t, v in raw.items()}


def dead_bars(ticker, s3=None):
    s3 = s3 or B.s3c()
    return (B.get_json(s3, "sharadar-bank/dead/%s.json.gz" % ticker.replace("/", "_"), {}) or {}).get("bars") or []


def financials_known(ticker, day, s3=None, years=False):
    s3 = s3 or B.s3c()
    doc = B.get_json(s3, "sharadar-bank/sf1/t/%s.json.gz" % ticker.replace("/", "_"), {}) or {}
    rows = (doc.get("years" if years else "quarters") or {})
    best = None
    for cd, rec in rows.items():
        dk = (rec or {}).get("datekey") or ""
        if dk and dk[:10] <= day and (best is None or cd > best[0]):
            best = (cd, rec)
    return dict(best[1], calendardate=best[0]) if best else None


def delisted(s3=None):
    return B.dead_tickers(s3 or B.s3c())
