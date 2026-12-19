"""justhodl-combined-score core: monthly series in, signals, tool weights, scores and the walk-forward record out.
Pure Python, no input or output, no network.

The combined score blends every tool that can be read for an asset at a month end into one number. Each tool is first put on
a common scale (a z-score whose mean and spread come from 1996-2010 only), then weighted by its tested edge on 1996-2010:
the t-statistic of the tool's month-by-month payoff (tool value x the next month's return over cash divided by the asset's
own volatility, averaged over assets). A tool whose t-statistic is under 1.0 on 1996-2010 gets no weight. Weights, scales
and the buy / sell cut-offs are frozen at the end of 2010 and checked untouched on 2011 onward; today's read uses the same
frozen weights."""
from __future__ import annotations

import math

TRAIN_START = "1996-01"
TRAIN_END = "2010-12"
T_MIN = 1.0           # a tool needs at least this t-statistic on 1996-2010 to get any weight
CLIP = 3.0
BUY_PCT = 70.0        # score percentile (of 1996-2010 scores) at or above which the read is buy
SELL_PCT = 30.0       # at or below which it is sell
VOL_MONTHS = 36
VOL_MIN = 24

OWN_TOOLS = ["mom", "tsm", "trend", "high", "rev", "lowvol", "carry"]
MARKET_TOOLS = ["vrp", "credit", "vts", "liq", "blead", "rai"]
TOOL_NAMES = {
    "mom": "12-1 month momentum",
    "tsm": "Trend on 1, 3 and 12 months (trend-fund rule)",
    "trend": "Price against its 10-month average",
    "high": "Distance from the 12-month high",
    "rev": "Last month's move, reversed (short-term reversal)",
    "lowvol": "Calm against its own history (volatility managed)",
    "carry": "Carry (rate gap for currencies, yield over bills for Treasuries)",
    "vrp": "Volatility risk premium (VIX over the S&P 500's recent volatility)",
    "credit": "Credit spread trend (Baa over 10-year against its 1-year average, reversed)",
    "vts": "VIX term structure (VIX under the 3-month VIX)",
    "liq": "Fed net liquidity (4-week change)",
    "blead": "High beta running while leaders go sideways",
    "rai": "Risk appetite index",
}


def finite(x):
    return isinstance(x, (int, float)) and not isinstance(x, bool) and math.isfinite(x)


def mean(xs):
    xs = [x for x in xs if finite(x)]
    return sum(xs) / len(xs) if xs else None


def stdev(xs):
    xs = [x for x in xs if finite(x)]
    if len(xs) < 2:
        return None
    m = sum(xs) / len(xs)
    return math.sqrt(sum((x - m) ** 2 for x in xs) / (len(xs) - 1))


def rankdata(xs):
    order = sorted(range(len(xs)), key=lambda i: xs[i])
    r = [0.0] * len(xs)
    i = 0
    while i < len(order):
        j = i
        while j + 1 < len(order) and xs[order[j + 1]] == xs[order[i]]:
            j += 1
        for k in range(i, j + 1):
            r[order[k]] = (i + j) / 2.0
        i = j + 1
    return r


def spearman(xs, ys):
    if len(xs) < 5:
        return None
    rx, ry = rankdata(xs), rankdata(ys)
    mx, my = mean(rx), mean(ry)
    sx = math.sqrt(sum((a - mx) ** 2 for a in rx))
    sy = math.sqrt(sum((b - my) ** 2 for b in ry))
    if not sx or not sy:
        return None
    return sum((a - mx) * (b - my) for a, b in zip(rx, ry)) / (sx * sy)


def tstat(xs):
    xs = [x for x in xs if finite(x)]
    s = stdev(xs)
    if not s or len(xs) < 12:
        return None
    return mean(xs) / s * math.sqrt(len(xs))


# ------------------------------------------------------------------ months

def ym(d):
    return d[:7]


def next_month(k):
    y, m = int(k[:4]), int(k[5:7])
    return "%04d-%02d" % (y + (m == 12), 1 if m == 12 else m + 1)


def month_range(a, b):
    out, k = [], a
    while k <= b:
        out.append(k)
        k = next_month(k)
    return out


def month_closes(rows):
    """last close of each calendar month from [(date, close)] rows (sorted or not)."""
    out = {}
    for d, c in sorted((r[0], r[1]) for r in rows if r and finite(r[1]) and r[1] > 0 and isinstance(r[0], str)):
        out[ym(d)] = (d[:10], float(c))
    return out


def month_means(rows):
    acc = {}
    for d, v in rows:
        if isinstance(d, str) and finite(v):
            acc.setdefault(ym(d), []).append(float(v))
    return {k: sum(v) / len(v) for k, v in acc.items()}


def month_last(rows):
    out = {}
    for d, v in sorted((r[0], r[1]) for r in rows if r and isinstance(r[0], str) and finite(r[1])):
        out[ym(d)] = float(v)
    return out


# ------------------------------------------------------------------ monthly returns

def price_returns(closes):
    """{month: (date, close)} -> {month: simple return in that month} (consecutive months only)."""
    ks = sorted(closes)
    out = {}
    for a, b in zip(ks, ks[1:]):
        if next_month(a) == b and closes[a][1] > 0:
            out[b] = closes[b][1] / closes[a][1] - 1.0
    return out


def fx_returns(closes, gap):
    """currency in dollars: price change plus the month's share of its rate gap with the dollar (gap in % a year)."""
    out = price_returns(closes)
    for k in list(out):
        g = gap.get(k)
        out[k] = out[k] + (g / 1200.0 if finite(g) else 0.0)
    return out


def bond_returns(yields, dur):
    """constant-maturity Treasury from month-end yields (%): carry minus duration x change, plus convexity."""
    ks = sorted(yields)
    out = {}
    for a, b in zip(ks, ks[1:]):
        if next_month(a) != b:
            continue
        y0, y1 = yields[a], yields[b]
        dy = (y1 - y0) / 100.0
        out[b] = y0 / 1200.0 - dur * dy + 0.5 * dur * dur * dy * dy
    return out


def levels(rets, months):
    """growth index (starts 1.0) over the given months; None before the first return."""
    out, lv, started = {}, 1.0, False
    for k in months:
        r = rets.get(k)
        if finite(r):
            lv *= 1 + r
            started = True
        if started:
            out[k] = lv
    return out


# ------------------------------------------------------------------ signals

def own_signals(rets, rf, months, carry=None):
    """Per-month own-history tools for one asset. rets: {month: total return}, rf: {month: bill return in the month}.
    Returns {month: {tool: value}} for months with at least 24 months of history; also each month's volatility."""
    ex = {k: rets[k] - (rf.get(k) or 0.0) for k in rets if finite(rets[k])}
    lv = levels(rets, months)
    out, vols = {}, {}
    hist = []
    for i, k in enumerate(months):
        if k in ex:
            hist.append((k, ex[k]))
        if len(hist) < VOL_MIN or k not in ex:
            continue
        win = [v for _, v in hist[-VOL_MONTHS:]]
        vol = stdev(win)
        if not vol:
            continue
        vols[k] = vol
        lx = [math.log(1 + v) for _, v in hist]
        s = {}
        if len(lx) >= 12:
            s["mom"] = sum(lx[-12:-1]) / (vol * math.sqrt(11))
            r1, r3, r12 = lx[-1], sum(lx[-3:]), sum(lx[-12:])
            s["tsm"] = (math.copysign(1, r1) + math.copysign(1, r3) + math.copysign(1, r12)) / 3.0
        p = [lv[m] for m in months[max(0, i - 11):i + 1] if m in lv]
        if len(p) >= 10:
            s["trend"] = (p[-1] / mean(p[-10:]) - 1.0) / vol
            s["high"] = p[-1] / max(p) - 1.0
        s["rev"] = -lx[-1] / vol
        v12 = stdev([v for _, v in hist[-12:]])
        if v12:
            s["lowvol"] = -(v12 / vol - 1.0)
        if carry is not None and finite(carry.get(k)):
            s["carry"] = carry[k]
        out[k] = s
    return out, vols


def standardize_fit(panel, tools, months):
    """mean and spread of each tool over the training months, pooled over assets."""
    sc = {}
    for t in tools:
        xs = [s[t] for a in panel for k, s in panel[a].items() if TRAIN_START <= k <= TRAIN_END and finite(s.get(t))]
        m, sd = mean(xs), stdev(xs)
        sc[t] = (m, sd) if m is not None and sd else None
    return sc


def zval(x, sc):
    if not finite(x) or not sc:
        return 0.0
    z = (x - sc[0]) / sc[1]
    return max(-CLIP, min(CLIP, z))


def forward(rets, rf, vols, months):
    """target: next month's return over cash divided by this month's volatility (risk-adjusted)."""
    out = {}
    for k, nk in zip(months, months[1:]):
        if k in vols and finite(rets.get(nk)):
            out[k] = (rets[nk] - (rf.get(nk) or 0.0)) / vols[k]
    return out


def tool_payoffs(zp, fwd, tools, months, mask=None):
    """{tool: {month: average over assets of z x target}}; mask(asset, tool) says whether the tool applies."""
    out = {t: {} for t in tools}
    for k in months:
        for t in tools:
            acc = []
            for a in zp:
                if mask and not mask(a, t):
                    continue
                z = zp[a].get(k, {}).get(t)
                y = fwd[a].get(k)
                if finite(z) and finite(y) and z != 0.0:
                    acc.append(z * y)
            if len(acc) >= 3:
                out[t][k] = sum(acc) / len(acc)
    return out


def weights_from(payoffs, lo=TRAIN_START, hi=TRAIN_END, t_min=T_MIN):
    ts, w = {}, {}
    for t, series in payoffs.items():
        x = [v for k, v in series.items() if lo <= k <= hi]
        ts[t] = tstat(x)
    pos = {t: (v if finite(v) and v >= t_min else 0.0) for t, v in ts.items()}
    tot = sum(pos.values())
    for t in pos:
        w[t] = pos[t] / tot if tot else 0.0
    return w, ts


def score_of(zs, w):
    return sum(w.get(t, 0.0) * zs.get(t, 0.0) for t in w)


def percentile_of(sorted_ref, x):
    if not sorted_ref or not finite(x):
        return None
    lo, hi = 0, len(sorted_ref)
    while lo < hi:
        mid = (lo + hi) // 2
        if sorted_ref[mid] <= x:
            lo = mid + 1
        else:
            hi = mid
    return round(100.0 * lo / len(sorted_ref), 1)


def read_of(pct):
    if pct is None:
        return None
    return "buy" if pct >= BUY_PCT else ("sell" if pct <= SELL_PCT else "hold")


# ------------------------------------------------------------------ performance

def perf(rets, per_year=12):
    rets = [r for r in rets if finite(r)]
    if len(rets) < 12:
        return None
    lv, peak, mdd = 1.0, 1.0, 0.0
    for r in rets:
        lv *= 1 + r
        peak = max(peak, lv)
        mdd = min(mdd, lv / peak - 1)
    yrs = len(rets) / per_year
    cagr = lv ** (1 / yrs) - 1 if lv > 0 else -1.0
    sd = stdev(rets)
    vol = sd * math.sqrt(per_year) if sd else None
    m = mean(rets) * per_year
    return {"cagr": round(cagr, 4), "vol": round(vol, 4) if vol else None,
            "sharpe": round(m / vol, 3) if vol else None, "mdd": round(mdd, 4), "months": len(rets)}


def excess_perf(rets, rf, per_year=12):
    """growth on the raw returns, Sharpe on returns over cash."""
    p = perf([r for r, _ in rets], per_year)
    if not p:
        return None
    ex = [r - c for r, c in rets]
    sd = stdev(ex)
    p["sharpe"] = round(mean(ex) * per_year / (sd * math.sqrt(per_year)), 3) if sd else None
    return p
