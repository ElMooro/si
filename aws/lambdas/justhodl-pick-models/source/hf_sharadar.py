"""hf_sharadar - the stock side's back test on S&P 500 members as they were (2026-12-24, idea 8).

Khalid's private Sharadar bank (sharadar-bank/, his personal subscription; see aws/shared/sharadar_bank.py) holds every
US stock's month-end total-return close since 1997 including companies that later left the exchange, the S&P 500's
whole change list, and statements as first reported with the day each became public. The asset picker's FMP bank
misses about half of the 1996-2005 members and carries restated figures. This module turns the Sharadar documents into
the same Stock inputs hf_stock uses, so the same model code is judged on names and figures as they were.
Licensed rows: only aggregate records (curves, verdicts) built from them may be published; today's rankings, the
per-stock history and the monthly top-ten stay on the asset picker's bank. Pure functions, no I/O.
"""
from __future__ import annotations

from datetime import date, timedelta

import hf_stock as H

MAP = {"revenue": "revenue", "cogs": "cor", "gross_profit": "gp", "sga": "sgna", "ebit": "ebit", "net_income": "netinc",
       "shares": "shareswadil", "assets": "assets", "current_assets": "assetsc", "current_liab": "liabilitiesc",
       "liabilities": "liabilities", "receivables": "receivables", "lt_debt": "debt", "retained": "retearn",
       "equity": "equity", "cash": "cashneq", "cfo": "ncfo"}
MIN_NAMES = 400     # fewer S&P names with prices than this and the back test stays on the asset picker's bank


def years_of(doc):
    """sf1/t/<T> {years: {calendardate: {datekey, reportperiod, ...}}} -> [{"end", "known", <ours>}] ascending; a year is
    known the day after Sharadar's datekey (the day the figures became public), as first reported."""
    out = []
    for cd, rec in sorted(((doc or {}).get("years") or {}).items()):
        rec = rec or {}
        dk, end = str(rec.get("datekey") or "")[:10], str(rec.get("reportperiod") or cd or "")[:10]
        if len(dk) != 10 or len(end) != 10:
            continue
        try:
            known = (date.fromisoformat(dk) + timedelta(days=1)).isoformat()
            date.fromisoformat(end)
        except ValueError:
            continue
        row = {k: rec.get(v) for k, v in MAP.items()}
        row["end"], row["known"] = end, known
        if row.get("revenue") is not None and row.get("net_income") is not None and row.get("assets"):
            out.append(row)
    clean = []
    for row in out:
        if clean and (date.fromisoformat(row["end"]) - date.fromisoformat(clean[-1]["end"])).days < 200:
            clean[-1] = row
        else:
            clean.append(row)
    return clean


def _me(k):
    return H.month_end(k + "-01") if len(k) == 7 else H.month_end(k)


def changes_fmp_style(changes):
    """sp500.json changes [[day, "added"|"removed", ticker, ...]] -> the FMP rows hf_stock.membership walks."""
    out = []
    for c in changes or []:
        if not c or len(c) < 3:
            continue
        out.append({"date": c[0], "addedTicker": c[2] if c[1] == "added" else None,
                    "removedTicker": c[2] if c[1] == "removed" else None})
    return out


def ticker_info(tickers):
    """tickers.json.gz {columns, rows} -> {ticker: (sector, last price day if delisted else None)}; SF1 rows win."""
    cols = (tickers or {}).get("columns") or []
    if not cols:
        return {}
    ix = {c: i for i, c in enumerate(cols)}
    info = {}
    for row in (tickers or {}).get("rows") or []:
        t = row[ix["ticker"]]
        if not t:
            continue
        if row[ix["table"]] == "SF1" or (row[ix["table"]] == "SEP" and t not in info):
            dead = row[ix["lastpricedate"]] if str(row[ix["isdelisted"]]).upper() == "Y" else None
            info[t] = (row[ix["sector"]], dead)
    return info


def stock_inputs(names, prices, values, info, fin):
    """{ticker: {"m", "mc", "years", "sector", "dead_day"}} for every name with month-end closes.
    prices: m/sep "t" {ticker: {YYYY-MM: [last day, total-return close, dollar volume]}}; values: m/mcap "t"
    {ticker: {YYYY-MM: [last day, market value in $M]}}; fin: {ticker: sf1 doc}."""
    out = {}
    for t in names:
        p = prices.get(t)
        if not p:
            continue
        m = [[_me(k), v[1], None] for k, v in sorted(p.items()) if v and len(v) > 1 and v[1]]
        if not m:
            continue
        mc = [[_me(k), v[1] * 1e6] for k, v in sorted((values.get(t) or {}).items()) if v and len(v) > 1 and v[1]]
        sec, dead = info.get(t, (None, None))
        out[t] = {"m": m, "mc": mc, "years": years_of(fin.get(t)), "sector": sec, "dead_day": dead}
    return out
