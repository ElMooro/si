"""justhodl-combined-score: trend-following fund replica and the simple trend rule for funds. Pure Python, no I/O.

Replica (the standard published recipe trend funds follow; Moskowitz, Ooi and Pedersen 2012; Hurst, Ooi and Pedersen 2017):
each month end, for every futures-like market, the trend is the average of the signs of its last 1, 3 and 12 months' return
over cash; the position is that trend times 40% / the market's own yearly volatility (36 months), split evenly over the
markets that month; the whole book is then scaled to 10% yearly volatility using its own past 36 months only, at most 3x.
Costs 0.05% of each unit of position traded. Long and short, so it needs futures (or inverse funds) to copy; the long-or-cash
version holds only the up-trends. Nothing is fitted: the settings are the published ones, so 1996-2010 and 2011 onward are
both out of sample for it.

Simple trend for funds (Faber 2007): each fund held while its month-end price is above its 10-month average, 3-month bills
otherwise; equal weight over the funds with history that month."""
from __future__ import annotations

import math

import cs_core as C

TARGET = 0.10
POS_RISK = 0.40
COST = 0.0005
LEV_CAP = 3.0
CRISES = [("Dot-com bust", "2000-04", "2002-09"), ("Financial crisis", "2007-11", "2009-02"),
          ("Euro crisis", "2011-05", "2011-09"), ("Covid crash", "2020-02", "2020-03"), ("2022 bear market", "2022-01", "2022-10")]


def _sgn(x):
    return 1.0 if x > 0 else (-1.0 if x < 0 else 0.0)


def replica(excess, months, long_only=False):
    """excess: {market: {month: return over cash}}. Returns monthly book returns over cash (scaled, after costs), the
    positions and the scale. long_only keeps the up-trends and holds cash for the rest."""
    raw, pos_hist = {}, {}
    prev_pos = {}
    for i, k in enumerate(months[:-1]):
        nk = months[i + 1]
        pos = {}
        for mk, r in excess.items():
            hist = [r[q] for q in months[max(0, i - 35):i + 1] if C.finite(r.get(q))]
            if len(hist) < 24 or not C.finite(r.get(k)):
                continue
            lx = [math.log(1 + x) for x in hist]
            sig = (_sgn(lx[-1]) + _sgn(sum(lx[-3:])) + _sgn(sum(lx[-12:]))) / 3.0
            if long_only:
                sig = max(0.0, sig)
            vol = C.stdev(hist) * math.sqrt(12)
            if not vol:
                continue
            pos[mk] = sig * POS_RISK / vol
        n = len(pos)
        if n < 5:
            prev_pos = {}
            continue
        pos = {m: p / n for m, p in pos.items()}
        ret = sum(p * excess[m][nk] for m, p in pos.items() if C.finite(excess[m].get(nk)))
        turn = sum(abs(pos.get(m, 0.0) - prev_pos.get(m, 0.0)) for m in set(pos) | set(prev_pos))
        raw[nk] = (ret, turn, n)
        pos_hist[k] = pos
        prev_pos = pos
    # positions at the last month end too (for the month that has not happened yet)
    k = months[-1]
    i = len(months) - 1
    pos = {}
    for mk, r in excess.items():
        hist = [r[q] for q in months[max(0, i - 35):i + 1] if C.finite(r.get(q))]
        if len(hist) < 24 or not C.finite(r.get(k)):
            continue
        lx = [math.log(1 + x) for x in hist]
        sig = (_sgn(lx[-1]) + _sgn(sum(lx[-3:])) + _sgn(sum(lx[-12:]))) / 3.0
        if long_only:
            sig = max(0.0, sig)
        vol = C.stdev(hist) * math.sqrt(12)
        if vol:
            pos[mk] = sig * POS_RISK / vol
    if len(pos) >= 5:
        pos_hist[k] = {m: p / len(pos) for m, p in pos.items()}
    out, scale_hist = {}, {}
    ks = sorted(raw)
    for i, k in enumerate(ks):
        past = [raw[q][0] for q in ks[max(0, i - 36):i]]
        if len(past) < 24:
            continue
        sd = C.stdev(past) * math.sqrt(12)
        lev = min(LEV_CAP, TARGET / sd) if sd else 1.0
        r, turn, _n = raw[k]
        out[k] = lev * r - lev * turn * COST
        scale_hist[k] = lev
    return out, pos_hist, scale_hist


def faber(funds, rf, months):
    """funds: {name: {month: total return}} (proxy before listing already spliced). Returns monthly portfolio returns
    (total, not excess) and today's holdings."""
    lv = {f: C.levels(r, months) for f, r in funds.items()}
    out, today = {}, {}
    for i, k in enumerate(months[:-1]):
        nk = months[i + 1]
        legs = []
        for f, r in funds.items():
            p = [lv[f][q] for q in months[max(0, i - 9):i + 1] if q in lv[f]]
            if len(p) < 10 or not C.finite(r.get(nk)):
                continue
            up = p[-1] > C.mean(p)
            legs.append(r[nk] if up else (rf.get(nk) or 0.0))
        if len(legs) >= 3:
            out[nk] = C.mean(legs)
    last = months[-1]
    i = len(months) - 1
    for f in funds:
        p = [lv[f][q] for q in months[max(0, i - 9):i + 1] if q in lv[f]]
        if len(p) >= 10:
            today[f] = {"up": p[-1] > C.mean(p), "vs_avg": round(p[-1] / C.mean(p) - 1, 4)}
    return out, today


def summary(book, spx, rf, last_full, cash_based=False):
    """record of a monthly series: halves, crisis periods, link with the S&P 500, years, curve."""
    def stats(lo, hi):
        rows = [((book[k] + (0.0 if cash_based else (rf.get(k) or 0.0))), rf.get(k) or 0.0)
                for k in sorted(book) if lo <= k <= hi]
        return C.excess_perf(rows, None)
    ks = sorted(k for k in book if k <= last_full)
    if not ks:
        return None
    first = ks[0]
    rec = {"from": first, "train": stats("1996-01", "2010-12"), "test": stats("2011-01", last_full),
           "all": stats("1996-01", last_full)}
    both = [(book[k], spx[k]) for k in ks if C.finite(spx.get(k))]
    if len(both) > 24:
        xs, ys = [a for a, _ in both], [b for _, b in both]
        mx, my = C.mean(xs), C.mean(ys)
        cov = sum((a - mx) * (b - my) for a, b in both)
        sx = math.sqrt(sum((a - mx) ** 2 for a in xs))
        sy = math.sqrt(sum((b - my) ** 2 for b in ys))
        rec["corr_spx"] = round(cov / (sx * sy), 3) if sx and sy else None
        worst = sorted(both, key=lambda x: x[1])[:max(1, len(both) // 10)]
        rec["spx_worst_tenth"] = {"book": round(C.mean([a for a, _ in worst]), 4), "spx": round(C.mean([b for _, b in worst]), 4)}
    cr = []
    for n, a, b in CRISES:
        seg = [k for k in ks if a <= k <= b]
        if not seg:
            continue
        g, s = 1.0, 1.0
        for k in seg:
            g *= 1 + book[k] + (0.0 if cash_based else (rf.get(k) or 0.0))
            s *= 1 + (spx.get(k) or 0.0)
        cr.append({"n": n, "from": a, "to": b, "book": round(g - 1, 4), "spx": round(s - 1, 4)})
    rec["crises"] = cr
    yrs = {}
    for k in ks:
        yrs.setdefault(k[:4], []).append(book[k] + (0.0 if cash_based else (rf.get(k) or 0.0)))
    rec["years"] = [[y, round(math.prod(1 + x for x in v) - 1, 4)] for y, v in sorted(yrs.items())]
    lv, curve = 1.0, []
    for k in ks:
        if k < "1996-01":
            continue
        lv *= 1 + book[k] + (0.0 if cash_based else (rf.get(k) or 0.0))
        curve.append([k, round(lv, 4)])
    rec["curve"] = curve
    return rec
