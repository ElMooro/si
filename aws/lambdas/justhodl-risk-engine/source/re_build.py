"""Pure math for the risk engine: closes onto one calendar, daily returns, stand-ins for the days before a symbol traded,
liquidity, volatility and factor sensitivities. No input or output, no network."""
from __future__ import annotations

from datetime import date, timedelta
import math

import re_universe as U

STALE_DAYS = 7


def clean(rows):
    """(date, value) pairs with a positive value, one per date, oldest first."""
    out = {}
    for r in rows or []:
        try:
            d, v = r[0], float(r[1])
        except (TypeError, ValueError, IndexError):
            continue
        if isinstance(d, str) and len(d) >= 10 and v > 0 and math.isfinite(v):
            out[d[:10]] = v
    return sorted(out.items())


def rebased(held, new, tol=0.002):
    """True when FMP's closes for days already banked differ (a split or a dividend reworks an adjusted history)."""
    old = dict(held[-30:])
    for d, v in new:
        if d in old and abs(v / old[d] - 1) > tol:
            return True
    return False


def levels_on(rows, cal, max_gap=10):
    """each calendar day's last value on or before it (None before the first value or after a gap of max_gap days)."""
    out, j, last, last_d = [], 0, None, None
    for day in cal:
        while j < len(rows) and rows[j][0] <= day:
            last, last_d = rows[j][1], rows[j][0]
            j += 1
        if last is None or (date.fromisoformat(day) - date.fromisoformat(last_d)).days > max_gap:
            out.append(None)
        else:
            out.append(last)
    return out


def align(rows, cal):
    """(i0, returns): daily returns on the calendar, None where the symbol had not traded yet or has gone quiet.
    A coin trades every day: its weekend moves land on the next calendar day."""
    n = len(cal)
    ret = [None] * n
    if not rows:
        return None, ret
    lv = levels_on(rows, cal, max_gap=STALE_DAYS)
    i0 = None
    for k in range(1, n):
        a, b = lv[k - 1], lv[k]
        if a is not None and b is not None:
            ret[k] = b / a - 1.0
            if i0 is None:
                i0 = k
    return i0, ret


def diff_on(levels, kind):
    """daily change of a level series on the calendar: percent change ("ret") or change in its own units ("chg")."""
    out = [None] * len(levels)
    for k in range(1, len(levels)):
        a, b = levels[k - 1], levels[k]
        if a is None or b is None:
            continue
        out[k] = (b / a - 1.0) if kind == "ret" else (b - a)
    return out


def solve(a, b):
    """solve a square system by Gaussian elimination with pivoting; None if singular."""
    m = len(a)
    x = [row[:] + [b[i]] for i, row in enumerate(a)]
    for c in range(m):
        p = max(range(c, m), key=lambda r: abs(x[r][c]))
        if abs(x[p][c]) < 1e-15:
            return None
        x[c], x[p] = x[p], x[c]
        for r in range(m):
            if r != c:
                f = x[r][c] / x[c][c]
                for k in range(c, m + 1):
                    x[r][k] -= f * x[c][k]
    return [x[i][m] / x[i][i] for i in range(m)]


def ols(xs, ys):
    """least squares with an intercept: (betas without the intercept, r2)."""
    if len(ys) < 20:
        return None, 0.0
    m = len(xs[0]) + 1
    xtx = [[0.0] * m for _ in range(m)]
    xty = [0.0] * m
    for row, y in zip(xs, ys):
        r = [1.0] + list(row)
        for i in range(m):
            xty[i] += r[i] * y
            for j in range(m):
                xtx[i][j] += r[i] * r[j]
    b = solve(xtx, xty)
    if b is None:
        return None, 0.0
    my = sum(ys) / len(ys)
    sst = sum((y - my) ** 2 for y in ys)
    sse = 0.0
    for row, y in zip(xs, ys):
        f = b[0] + sum(bi * xi for bi, xi in zip(b[1:], row))
        sse += (y - f) ** 2
    return b[1:], (1 - sse / sst) if sst > 0 else 0.0


def stand_in(own, i0, spy, sec, d10):
    """fill the days before a symbol traded with the moves its first years say it would have made.

    Two fits over the first PROXY_DAYS real days: market + 10-year yield change, and the same plus the sector fund's
    move over the market (when the sector fund was trading). A day uses the sector fit only if the sector fund traded
    that day. The stand-in is dropped when it explains too little of the real moves (r2 below PROXY_R2).
    Returns (filled returns, info) or (own, None)."""
    if i0 is None or i0 <= 1:
        return own, None
    end = min(len(own), i0 + U.PROXY_DAYS)
    fits = {}
    for name, use_sec in (("base", False), ("sector", True)):
        xs, ys = [], []
        for k in range(i0, end):
            y, m = own[k], spy[k]
            if y is None or m is None:
                continue
            x = [m, d10[k] or 0.0]
            if use_sec:
                if sec is None or sec[k] is None:
                    continue
                x.append(sec[k] - m)
            xs.append(x)
            ys.append(y)
        if len(ys) >= U.PROXY_MIN:
            b, r2 = ols(xs, ys)
            if b is not None:
                fits[name] = (b, r2, len(ys))
    base = fits.get("base")
    if not base or base[1] < U.PROXY_R2:
        return own, None
    sect = fits.get("sector") if sec is not None else None
    if sect and sect[1] < base[1]:
        sect = None
    out = own[:]
    first = None
    for k in range(1, i0):
        m = spy[k]
        if m is None:
            continue
        x = [m, d10[k] or 0.0]
        if sect and sec[k] is not None:
            b = sect[0]
            v = b[0] * x[0] + b[1] * x[1] + b[2] * (sec[k] - m)
        else:
            b = base[0]
            v = b[0] * x[0] + b[1] * x[1]
        out[k] = max(-0.95, min(3.0, v))
        if first is None:
            first = k
    info = {"from": first, "to": i0 - 1, "market_beta": round(base[0][0], 3), "yield_beta": round(base[0][1], 4),
            "r2": round(base[1], 3), "days": base[2]}
    if sect:
        info.update({"sector_market_beta": round(sect[0][0], 3), "sector_beta": round(sect[0][2], 3),
                     "sector_r2": round(sect[1], 3)})
    return out, info


def pack(ret):
    return [None if r is None else int(round(r * U.SCALE)) for r in ret]


def ann_vol(ret, days=252):
    xs = [r for r in ret[-days:] if r is not None]
    if len(xs) < days // 2:
        return None
    m = sum(xs) / len(xs)
    return math.sqrt(sum((x - m) ** 2 for x in xs) / (len(xs) - 1) * 252)


def beta(ret, mkt, days=252):
    pairs = [(a, b) for a, b in zip(ret[-days:], mkt[-days:]) if a is not None and b is not None]
    if len(pairs) < days // 2:
        return None
    ma = sum(a for a, _ in pairs) / len(pairs)
    mb = sum(b for _, b in pairs) / len(pairs)
    cov = sum((a - ma) * (b - mb) for a, b in pairs)
    var = sum((b - mb) ** 2 for _, b in pairs)
    return cov / var if var > 0 else None


def adv(rows_vol, days=U.ADV_DAYS, in_dollars=False):
    """average dollars traded a day over the last sessions, from (date, close, volume) rows.
    in_dollars: the volume column is already dollars (FMP's coin pairs report volume in US dollars)."""
    xs = [(v if in_dollars else c * v) for _, c, v in rows_vol[-days:] if c and v]
    return sum(xs) / len(xs) if len(xs) >= days // 2 else None


def week_ends(cal):
    """calendar indexes of each week's last session (Monday-to-Friday weeks)."""
    out = []
    for k, d in enumerate(cal):
        if k + 1 == len(cal):
            out.append(k)
            break
        a, b = date.fromisoformat(d), date.fromisoformat(cal[k + 1])
        if b.isocalendar()[:2] != a.isocalendar()[:2]:
            out.append(k)
    return out


def weekly(ret, ends):
    """weekly compounded returns between consecutive week ends; None when any day of the week is missing."""
    out = []
    for a, b in zip(ends, ends[1:]):
        g, ok = 1.0, True
        for k in range(a + 1, b + 1):
            if ret[k] is None:
                ok = False
                break
            g *= 1 + ret[k]
        out.append(g - 1 if ok else None)
    return out


def weekly_levels(levels, ends, kind):
    out = []
    for a, b in zip(ends, ends[1:]):
        x, y = levels[a], levels[b]
        out.append(None if x is None or y is None else ((y / x - 1) if kind == "ret" else (y - x)))
    return out


def slope(ys, xs, need=52):
    pairs = [(y, x) for y, x in zip(ys, xs) if y is not None and x is not None]
    if len(pairs) < need:
        return None
    my = sum(y for y, _ in pairs) / len(pairs)
    mx = sum(x for _, x in pairs) / len(pairs)
    var = sum((x - mx) ** 2 for _, x in pairs)
    return sum((y - my) * (x - mx) for y, x in pairs) / var if var > 0 else None


def calendar(spy_rows, today):
    """trading days from CAL_FROM, taken from the S&P 500 fund's own closes (each day it traded)."""
    return [d for d, _ in spy_rows if U.CAL_FROM <= d <= today]


def crisis_index(cal, crises):
    """each crisis's first and last calendar index (the last close on or before each date)."""
    out = []
    for c in crises:
        a = max((k for k, d in enumerate(cal) if d <= c["from"]), default=None)
        b = max((k for k, d in enumerate(cal) if d <= c["to"]), default=None)
        if a is None or b is None or b <= a:
            continue
        x = dict(c)
        x.update({"i": a, "j": b})
        out.append(x)
    return out
