"""Pure math for the hottest-themes engine (no network, no AWS).

A theme's heat has three parts:
  * momentum  - how the theme has done against the S&P 500 (the measure picked on 1996-2010)
  * attention - how much more its stocks are traded than usual (dollar volume against the year before), and how many
                more people read its Wikipedia articles than usual (from July 2015)
  * inflows   - net money into its funds over the last month and quarter, as a share of their assets

Each part is ranked against every other theme (0-100), and heat is their weighted mean. The momentum measure and how much
trading volume counts were set on 1996-2010 and judged on 2011 onward; inflow history starts in 2025, too short to test,
so its weight (a third) is fixed and said so.
"""
from __future__ import annotations

from bisect import bisect_right
from datetime import date
import math
from statistics import mean, median, pstdev

TRAIN_END = "2010-12"          # rules are picked on signal months up to here
JUDGE_FROM = "2011-01"         # and judged from here on
TEST_FROM = "1996-01"
WIKI_TRAIN_END = "2020-12"     # readership exists from July 2015: set on 2016-07..2020-12, judged 2021 on
TOP_N = 5                      # the hottest five themes each month
MOM_VARIANTS = ("m3", "m6", "m12_1", "mblend")
ATT_WEIGHTS = (0.25, 0.5)       # Khalid asked for attention in the score: the test picks how much, not whether
READS_MIN_GAIN = 0.5            # readership is added only if it lifts the set-years t by at least this much
FLOW_WEIGHT = 1.0 / 3.0        # fixed: too little history to test
DAYS = {"m1": 21, "m3": 63, "m6": 126, "m12": 252}
HOT, WARM, COOL = 75.0, 55.0, 35.0


# ---------------------------------------------------------------- bars
def clean_daily(rows):
    """rows: iterable of (date 'YYYY-MM-DD', close, volume|None) -> sorted, one per day, positive closes."""
    out = {}
    for r in rows:
        try:
            d, c = str(r[0])[:10], float(r[1])
        except (TypeError, ValueError, IndexError):
            continue
        if not (c > 0) or math.isinf(c):
            continue
        v = r[2] if len(r) > 2 else None
        try:
            v = float(v) if v is not None else None
        except (TypeError, ValueError):
            v = None
        out[d] = (d, c, v if (v is not None and v >= 0) else None)
    return [out[k] for k in sorted(out)]


SPLITS = (2, 3, 4, 5, 6, 8, 10, 12, 15, 20, 25, 30, 40, 50, 100)


def split_fix(rows):
    """Undo share splits a bar source left unadjusted, for unleveraged funds: a one-day move larger than 45% is a split, and it
    is the one whose ratio is nearest once the day's own market move is allowed for (15%: SOXX went 3-for-1 on a day it fell
    12%). Every earlier close is rescaled, volume the other way. -> (rows, number of fixes)"""
    if len(rows) < 2:
        return rows, 0
    out = list(rows)
    fixes = 0
    for i in range(len(out) - 1, 0, -1):
        a, b = out[i - 1][1], out[i][1]
        if a <= 0:
            continue
        r = b / a
        if 0.55 < r < 1.8:
            continue
        hit = min((t for k in SPLITS for t in (1.0 / k, float(k))), key=lambda t: abs(math.log(r / t)))
        if abs(math.log(r / hit)) > math.log(1.15):
            continue
        fixes += 1
        for j in range(i):
            d, c, v = out[j]
            out[j] = (d, c * hit, (v / hit) if v else v)
    return out, fixes


CORP_DROP = 0.4   # a stock that closes 60% lower in a day has nearly always handed part of itself to its holders


def corporate_action(rows, days=300):
    """the day of a one-session loss over 60% in the last `days` sessions, or None: its returns are not what a holder made"""
    for i in range(max(1, len(rows) - days), len(rows)):
        if rows[i][1] / rows[i - 1][1] < CORP_DROP:
            return rows[i][0]
    return None


def to_monthly(rows):
    """daily rows -> {ym: [last close, average daily dollar volume or None, days]}"""
    out = {}
    for d, c, v in rows:
        ym = d[:7]
        m = out.get(ym)
        if m is None:
            m = out[ym] = [c, 0.0, 0, 0]
        m[0] = c
        m[2] += 1
        if v:
            m[1] += v * c
            m[3] += 1
    return {k: [m[0], (m[1] / m[3]) if m[3] else None, m[2]] for k, m in out.items()}


def months_between(a, b):
    ya, ma = int(a[:4]), int(a[5:7])
    yb, mb = int(b[:4]), int(b[5:7])
    return (yb - ya) * 12 + (mb - ma)


def add_months(ym, k):
    y, m = int(ym[:4]), int(ym[5:7]) - 1 + k
    return "%04d-%02d" % (y + m // 12, m % 12 + 1)


def month_range(a, b):
    out, cur = [], a
    while cur <= b:
        out.append(cur)
        cur = add_months(cur, 1)
    return out


# ---------------------------------------------------------------- theme lines
def theme_line(etf_m, basket_m, proxy_m=None, cap=2.0):
    """Monthly level of a theme: the mean monthly return of its funds that traded both months; before any fund, the
    equal-weight return of its basket (at least 3 names); for an asset, a proxy series. -> {ym: (level, src)}"""
    months = set()
    for d in list(etf_m) + list(basket_m) + ([proxy_m] if proxy_m else []):
        months |= set(d)
    months = sorted(months)
    level, out, prev = None, {}, None
    for ym in months:
        if prev is None:
            prev = ym
            continue
        if months_between(prev, ym) != 1:
            prev = ym
            continue
        rets, src = [], None
        for d in etf_m:
            a, b = d.get(prev), d.get(ym)
            if a and b and a[0] > 0:
                r = b[0] / a[0] - 1
                if abs(r) <= cap:
                    rets.append(r)
        if rets:
            src = "fund"
        else:
            for d in basket_m:
                a, b = d.get(prev), d.get(ym)
                if a and b and a[0] > 0:
                    r = b[0] / a[0] - 1
                    if abs(r) <= cap:
                        rets.append(r)
            if len(rets) >= 3:
                src = "basket"
            else:
                rets = []
                if proxy_m:
                    a, b = proxy_m.get(prev), proxy_m.get(ym)
                    if a and b and a[0] > 0:
                        rets, src = [b[0] / a[0] - 1], "proxy"
        if rets:
            if level is None:
                level = 100.0
                out[prev] = (level, src)
            level *= 1 + mean(rets)
            out[ym] = (round(level, 6), src)
        elif level is not None:
            level = None          # a gap: the line starts again later
        prev = ym
    return out


def vol_surge_monthly(members_m, min_names=3):
    """Median over names of log(this month's average daily dollar volume / the 12 months before). -> {ym: value}"""
    per = {}
    for d in members_m:
        ks = sorted(k for k, v in d.items() if v[1])
        for i, ym in enumerate(ks):
            if i < 12:
                continue
            prior = [d[k][1] for k in ks[i - 12:i]]
            if months_between(ks[i - 12], ym) != 12:
                continue
            base = mean(prior)
            if base > 0 and d[ym][1] > 0:
                per.setdefault(ym, []).append(math.log(d[ym][1] / base))
    return {ym: median(v) for ym, v in per.items() if len(v) >= min_names}


def wiki_surge_monthly(views):
    """views {ym: views} -> {ym: log(views / mean of the 12 months before)}"""
    ks = sorted(views)
    out = {}
    for i, ym in enumerate(ks):
        if i < 12 or months_between(ks[i - 12], ym) != 12:
            continue
        base = mean(views[k] for k in ks[i - 12:i])
        if base > 0 and views[ym] > 0:
            out[ym] = math.log(views[ym] / base)
    return out


def rel(line, spx, ym, k, skip=0):
    """Return of a line over k months to ym (skipping the last `skip`) minus the S&P 500's over the same months."""
    end = add_months(ym, -skip)
    start = add_months(ym, -k)
    a, b = line.get(start), line.get(end)
    sa, sb = spx.get(start), spx.get(end)
    if not (a and b and sa and sb):
        return None
    return (b[0] / a[0]) / (sb / sa) - 1


def pct_ranks(vals):
    """{key: value|None} -> {key: 0..100 percentile among the keys with values} (ties share the mean rank)."""
    items = sorted((v, k) for k, v in vals.items() if v is not None and not math.isnan(v))
    n = len(items)
    out = {}
    i = 0
    while i < n:
        j = i
        while j + 1 < n and items[j + 1][0] == items[i][0]:
            j += 1
        r = 100.0 * ((i + j) / 2.0) / (n - 1) if n > 1 else 50.0
        for q in range(i, j + 1):
            out[items[q][1]] = r
        i = j + 1
    return out


def fund_only_line(ln):
    """A theme's line from its own fund prices only (strict test, 2026-12-23): the unbroken run of fund-priced months at the end of
    the line, with the month before its first fund return as the starting level. Before the fund existed the line came from today's
    basket of stocks, which only holds the names that lasted, so a test on it meets survivors."""
    ks = sorted(ln)
    start = None
    for i in range(len(ks) - 1, 0, -1):
        if ln[ks[i]][1] != "fund" or months_between(ks[i - 1], ks[i]) != 1:
            break
        start = i - 1
    if start is None:
        return {}
    return {k: ln[k] for k in ks[start:]}


def momentum_measures(line, spx, ym):
    m = {"m1": rel(line, spx, ym, 1), "m3": rel(line, spx, ym, 3), "m6": rel(line, spx, ym, 6),
         "m12_1": rel(line, spx, ym, 12, skip=1)}
    return m


def score_month(rows, variant, att_w):
    """rows {theme: {"m3":..,"m6":..,"m12_1":..,"vol":..}} -> {theme: score 0..100} for one month."""
    if variant == "mblend":
        parts = [pct_ranks({k: r.get(x) for k, r in rows.items()}) for x in ("m3", "m6", "m12_1")]
        mom = {}
        for k in rows:
            vs = [p[k] for p in parts if k in p]
            if len(vs) == 3:
                mom[k] = mean(vs)
        mom = pct_ranks(mom)
    else:
        mom = pct_ranks({k: r.get(variant) for k, r in rows.items()})
    if att_w <= 0:
        return mom
    vol = pct_ranks({k: r.get("vol") for k, r in rows.items() if k in mom})
    return {k: (1 - att_w) * mom[k] + att_w * vol.get(k, 50.0) for k in mom}


def stats(xs):
    xs = [x for x in xs if x is not None]
    n = len(xs)
    if n < 3:
        return {"n": n, "mean": None, "t": None, "hit": None}
    m = mean(xs)
    sd = pstdev(xs)
    return {"n": n, "mean": m, "t": (m / sd * math.sqrt(n)) if sd > 0 else None, "hit": sum(1 for x in xs if x > 0) / n}


def backtest(panel, fwd, variant, att_w, months, top=TOP_N, min_themes=10, extra=None, extra_w=0.0):
    """panel {ym: {theme: measures}}, fwd {ym: {theme: next-month return}} -> per-month spreads and picks."""
    spreads, top_rets, all_rets, picks = {}, {}, {}, {}
    for ym in months:
        rows = {k: r for k, r in (panel.get(ym) or {}).items() if fwd.get(ym, {}).get(k) is not None}
        if len(rows) < min_themes:
            continue
        sc = score_month(rows, variant, att_w)
        if extra is not None and extra_w > 0:
            ex = pct_ranks({k: extra.get(ym, {}).get(k) for k in sc})
            sc = {k: (1 - extra_w) * v + extra_w * ex.get(k, 50.0) for k, v in sc.items()}
        if len(sc) < min_themes:
            continue
        ranked = sorted(sc, key=lambda k: -sc[k])
        best = ranked[:top]
        f = fwd[ym]
        avg_all = mean(f[k] for k in sc)
        avg_top = mean(f[k] for k in best)
        spreads[ym] = avg_top - avg_all
        top_rets[ym], all_rets[ym] = avg_top, avg_all
        picks[ym] = best
    return {"spreads": spreads, "top": top_rets, "all": all_rets, "picks": picks}


def period_stats(bt, lo, hi):
    ks = [k for k in sorted(bt["spreads"]) if lo <= k <= hi]
    s = stats([bt["spreads"][k] for k in ks])
    out = {"from": ks[0] if ks else None, "to": ks[-1] if ks else None, "months": len(ks)}
    out.update({"spread_pct": pct2(s["mean"]), "t": r2(s["t"]), "hit_pct": pct1(s["hit"])})
    if ks:
        out["top_ann_pct"] = ann([bt["top"][k] for k in ks])
        out["all_ann_pct"] = ann([bt["all"][k] for k in ks])
    return out


def ann(rets):
    if not rets:
        return None
    g = 1.0
    for r in rets:
        g *= 1 + r
    return round((g ** (12.0 / len(rets)) - 1) * 100, 2)


def drawdown(rets):
    peak, lvl, worst = 1.0, 1.0, 0.0
    for r in rets:
        lvl *= 1 + r
        peak = max(peak, lvl)
        worst = min(worst, lvl / peak - 1)
    return round(worst * 100, 1)


def pct2(x):
    return None if x is None else round(x * 100, 2)


def pct1(x):
    return None if x is None else round(x * 100, 1)


def r2(x):
    return None if x is None else round(x, 2)


def verdict(judge):
    t, m = judge.get("t"), judge.get("spread_pct")
    if t is None or m is None:
        return "untested"
    if m > 0 and t >= 1.65:
        return "edge"
    if m > 0 and t >= 1.0:
        return "weak edge"
    if m < 0 and t <= -1.65:
        return "reverses"
    return "none"


def median_of(xs):
    xs = sorted(x for x in xs if x is not None)
    if not xs:
        return None
    n = len(xs)
    return xs[n // 2] if n % 2 else (xs[n // 2 - 1] + xs[n // 2]) / 2


MAX_DAY_SHARE = 0.20   # a day's creations above a fifth of the fund's assets from a non-issuer source is a data jump


def plausible(row):
    """a daily flow row [date, flow, shares, nav, source]: drop a non-issuer day whose flow is over a fifth of the fund"""
    try:
        aum = row[2] * row[3]
    except (TypeError, IndexError):
        return True
    src = row[4] if len(row) > 4 else None
    if src == "issuer" or not aum:
        return True
    return abs(row[1]) <= MAX_DAY_SHARE * aum


FLOW_FRESH = 5         # sessions a fund's creations may trail the prices before they stop counting as "the last 20 days"


def window_flows(series, n, min_days, end_day=None):
    """sum of the last n daily net creations up to end_day (or as many as exist, at least min_days) and the days used; None when
    a day in the window is a data jump, because the day that undoes it may fall outside the window"""
    rows = [r for r in series or [] if isinstance(r, list) and len(r) >= 2 and r[1] is not None and (not end_day or str(r[0])[:10] <= end_day)]
    part = rows[-n:]
    if len(part) < min_days or not all(plausible(r) for r in part):
        return None, 0
    return sum(r[1] for r in part), len(part)


def pick_rule(panel, fwd, months_train):
    """Every momentum measure x volume weight on the set years; the best t wins. Returns (variant, weight, table)."""
    table = []
    for v in MOM_VARIANTS:
        for a in ATT_WEIGHTS:
            bt = backtest(panel, fwd, v, a, months_train)
            s = stats(list(bt["spreads"].values()))
            table.append({"variant": v, "att_w": a, "spread_pct": pct2(s["mean"]), "t": r2(s["t"]), "months": s["n"]})
    good = [r for r in table if r["t"] is not None]
    best = max(good, key=lambda r: r["t"]) if good else {"variant": "mblend", "att_w": 0.0}
    return best["variant"], best["att_w"], table


# ---------------------------------------------------------------- today (daily)
def close_on(rows, d, slack=7):
    """the last close on or before day d, None when the newest one is more than `slack` calendar days older"""
    i = bisect_right(rows, d, key=lambda r: r[0]) - 1
    if i < 0 or (date.fromisoformat(d) - date.fromisoformat(rows[i][0])).days > slack:
        return None
    return rows[i][1]


def drel(rows, spx_rows, k, skip=0):
    """Return over k S&P 500 sessions (ending `skip` sessions back) minus the S&P 500's over the same dates. Dates, not bar
    counts: a missing stretch, a stopped series or a coin that trades at weekends would otherwise be compared over other days."""
    if len(spx_rows) < k + 1:
        return None
    end, start = spx_rows[-1 - skip], spx_rows[-1 - k]
    a, b = close_on(rows, start[0]), close_on(rows, end[0])
    if not (a and b):
        return None
    return (b / a) / (end[1] / start[1]) - 1


def dmeasures(rows, spx_rows):
    return {"m1": drel(rows, spx_rows, 21), "m3": drel(rows, spx_rows, 63), "m6": drel(rows, spx_rows, 126),
            "m12_1": drel(rows, spx_rows, 252, skip=21)}


def dret(rows, k, spx_rows):
    """return over the last k S&P 500 sessions, by date"""
    if len(spx_rows) < k + 1:
        return None
    a, b = close_on(rows, spx_rows[-1 - k][0]), close_on(rows, spx_rows[-1][0])
    return b / a - 1 if a and b else None


def dvol_surge(rows, recent=21, base=252):
    """log(average daily dollar volume of the last `recent` sessions / the `base` sessions before them)"""
    if len(rows) < recent + base:
        return None
    r = [c * v for _, c, v in rows[-recent:] if v]
    b = [c * v for _, c, v in rows[-(recent + base):-recent] if v]
    if len(r) < recent * 0.6 or len(b) < base * 0.6:
        return None
    mr, mb = mean(r), mean(b)
    return math.log(mr / mb) if mr > 0 and mb > 0 else None


def wiki_surge_daily(daily, recent=30, base=365):
    """daily [(date, views)] -> log(mean of the last 30 days / mean of the 365 before)"""
    if len(daily) < recent + 60:
        return None
    r = [v for _, v in daily[-recent:]]
    b = [v for _, v in daily[-(recent + base):-recent]]
    if not b or mean(b) <= 0 or mean(r) <= 0:
        return None
    return math.log(mean(r) / mean(b))


def combine(pcts, weights):
    """pcts {part: pct|None}, weights {part: w} -> weighted mean of the parts that exist (weights renormalised)."""
    num = den = 0.0
    for k, w in weights.items():
        v = pcts.get(k)
        if v is not None and w > 0:
            num += w * v
            den += w
    return round(num / den, 1) if den else None


def heat_weights(att_w):
    """Price/volume share 2/3 split as tested (momentum 1-a, volume a); inflows 1/3 fixed. Readership sits inside
    attention with the volume weight."""
    pv = 1.0 - FLOW_WEIGHT
    return {"momentum": pv * (1 - att_w), "attention": pv * att_w, "inflows": FLOW_WEIGHT}


def state_of(heat, heat_ago):
    if heat is None:
        return "no reading"
    up = heat_ago is not None and heat - heat_ago >= 5
    down = heat_ago is not None and heat_ago - heat >= 5
    if heat >= HOT:
        return "hot, still heating" if up else ("hot, cooling" if down else "hot")
    if heat >= WARM:
        return "warming up" if up else ("cooling" if down else "warm")
    if heat >= COOL:
        return "warming up" if up else ("cooling" if down else "neutral")
    return "cold, turning" if up else "cold"


def flow_share(flows, aum):
    """sum of flows / sum of assets, in percent"""
    if aum and aum > 0 and flows is not None:
        return round(100.0 * flows / aum, 2)
    return None


def run_length(series):
    """consecutive days of net inflow (+n) or outflow (-n) at the end of [(date, flow)]"""
    n = 0
    sign = 0
    for _, f in reversed(series):
        if f is None or f == 0:
            break
        s = 1 if f > 0 else -1
        if sign == 0:
            sign = s
        if s != sign:
            break
        n += 1
    return sign * n
