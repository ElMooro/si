"""ap_build - pure logic of the asset performance heat maps (no network, no AWS).

A return over a window is the last close against the last close on or before the same calendar day that many weeks or
months back (a week = 7 days, a month = the same day a month earlier, a quarter 3 months, a half year 6, a year 12); the
day is the last close against the one before it, and year to date is against the last close of the previous year.
Each asset is read on its own last close, so a coin traded on a Sunday is read on Sunday and a stock on Friday.
"""
from __future__ import annotations

from bisect import bisect_right
from datetime import date, timedelta
import math

WIN_KEYS = ["d", "w", "m", "q", "h", "y", "ytd"]
STALE_DAYS = 6
HIST_FROM = "1995-12"


def clean(rows):
    """[(YYYY-MM-DD, close)] sorted, one row a day, positive finite closes only."""
    out = {}
    for r in rows or []:
        try:
            d, v = r[0], float(r[1])
        except (TypeError, ValueError, IndexError):
            continue
        if not isinstance(d, str) or len(d) < 10 or not (v > 0) or not math.isfinite(v):
            continue
        out[d[:10]] = v
    return sorted(out.items())


def invert(rows):
    return [(d, 1.0 / v) for d, v in rows if v > 0]


def shift_months(d: date, k: int) -> date:
    m = d.month - 1 - k
    y = d.year + m // 12
    m = m % 12 + 1
    last = [31, 29 if (y % 4 == 0 and (y % 100 != 0 or y % 400 == 0)) else 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31][m - 1]
    return date(y, m, min(d.day, last))


def at_or_before(rows, dates, day):
    """the close on or before day (YYYY-MM-DD), or None."""
    i = bisect_right(dates, day)
    return rows[i - 1][1] if i else None


def rebased(old, new, tol=0.015):
    """True when FMP's closes for dates the bank already holds differ by more than tol (a split, or a revised
    history): the bank must then be read again whole, or a split shows as a crash."""
    held = dict(old)
    for d, v in new:
        h = held.get(d)
        if h and v and abs(v / h - 1) > tol:
            return True
    return False


def pct(a, b, nd=2):
    if a is None or b is None or not b:
        return None
    return round((a / b - 1) * 100, nd)


def anchors(last: str):
    d = date.fromisoformat(last)
    return {"w": (d - timedelta(days=7)).isoformat(), "m": shift_months(d, 1).isoformat(), "q": shift_months(d, 3).isoformat(),
            "h": shift_months(d, 6).isoformat(), "y": shift_months(d, 12).isoformat(), "ytd": "%d-12-31" % (d.year - 1)}


def returns(rows):
    """{d,w,m,q,h,y,ytd: % or None} plus last close, its date, the 52-week high and the distance from it."""
    if len(rows) < 2:
        return None
    dates = [d for d, _ in rows]
    last_d, last = rows[-1]
    out = {"d": pct(last, rows[-2][1])}
    first = dates[0]
    for k, day in anchors(last_d).items():
        out[k] = pct(last, at_or_before(rows, dates, day)) if day >= first else None
    yr = (date.fromisoformat(last_d) - timedelta(days=365)).isoformat()
    hi = max(v for d, v in rows[bisect_right(dates, yr):] or rows[-1:])
    lo = min(v for d, v in rows[bisect_right(dates, yr):] or rows[-1:])
    return {"r": out, "last": sig(last), "at": last_d, "hi52": pct(last, hi), "lo52": pct(last, lo), "first": first}


def sig(x, n=6):
    if x is None or not x:
        return x
    return float("%.*g" % (n, x))


def month_ends(rows, start=HIST_FROM):
    """(first YYYY-MM, [last close of each month from it]); a month with no close carries the one before."""
    if not rows:
        return None, []
    by = {}
    for d, v in rows:
        if d[:7] >= start:
            by[d[:7]] = v
    if not by:
        return None, []
    keys = sorted(by)
    y, m = int(keys[0][:4]), int(keys[0][5:7])
    out, prev = [], None
    while True:
        k = "%04d-%02d" % (y, m)
        if k > keys[-1]:
            break
        v = by.get(k, prev)
        out.append(sig(v))
        prev = v
        m += 1
        if m == 13:
            y, m = y + 1, 1
    return keys[0], out


def recent(rows, sessions):
    """the asset's close on or before each of the given session dates (None before its first close)."""
    dates = [d for d, _ in rows]
    return [sig(at_or_before(rows, dates, s)) if rows and s >= dates[0] else None for s in sessions]


def median(xs):
    xs = sorted(x for x in xs if x is not None)
    if not xs:
        return None
    k = len(xs) // 2
    return round(xs[k] if len(xs) % 2 else (xs[k - 1] + xs[k]) / 2, 2)


def board(assets, k, n=10):
    """best and worst n over window k, one row per symbol."""
    have = [a for a in assets if a.get("r") and a["r"].get(k) is not None and not a.get("stale")]
    have.sort(key=lambda a: -a["r"][k])
    pick = lambda a: {"s": a["s"], "n": a["n"], "g": a["g"], "v": a["r"][k]}  # noqa: E731
    return {"best": [pick(a) for a in have[:n]], "worst": [pick(a) for a in have[::-1][:n]], "count": len(have),
            "up": sum(1 for a in have if a["r"][k] > 0)}


def build(groups, series, meta, market_day, sessions):
    """groups: [{id, name, rows: [(sym, name, kind)]}]; series: {sym: rows}; meta: {sym: {cap, aum, ...}}.

    Returns (assets, group docs, leaders, history). Assets are listed once (the first group that names them) and every
    group lists its symbols, S&P 500 first."""
    seen, assets, hist = {}, [], []
    gdocs = []
    for g in groups:
        syms = []
        for sym, name, kind in g["rows"]:
            rows = series.get(sym) or []
            if sym not in seen:
                ret = returns(rows)
                if ret is None:
                    seen[sym] = None
                    continue
                a = {"s": sym, "n": name, "g": g["id"], "k": kind, **ret}
                m = meta.get(sym) or {}
                for key in ("cap", "aum"):
                    if m.get(key):
                        a[key] = round(m[key])
                gap = (date.fromisoformat(market_day) - date.fromisoformat(a["at"])).days if market_day else 0
                if gap > STALE_DAYS:
                    a["stale"] = True
                a["rc"] = recent(rows, sessions)
                seen[sym] = a
                assets.append(a)
                start, closes = month_ends(rows)
                if closes:
                    hist.append({"s": sym, "from": start, "c": closes})
            if seen.get(sym):
                syms.append(sym)
        syms = [s for s in syms if s != "^GSPC"]
        live = [seen[s] for s in syms]
        gdocs.append({"id": g["id"], "name": g["name"], "syms": syms,
                      "median": {k: median([a["r"].get(k) for a in live if not a.get("stale")]) for k in WIN_KEYS},
                      "up": {k: sum(1 for a in live if (a["r"].get(k) or 0) > 0 and not a.get("stale")) for k in WIN_KEYS},
                      "n": len(syms)})
    uniq = [a for a in assets if a["s"] != "^GSPC"]
    leaders = {k: board(uniq, k) for k in WIN_KEYS}
    return assets, gdocs, leaders, hist
