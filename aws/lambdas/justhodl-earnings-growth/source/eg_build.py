"""justhodl-earnings-growth: pure logic (no network, no AWS).

Which S&P 500 companies have growing, flat or falling earnings, how that breadth has moved since 1996, and the gauges
funds watch for earnings: breadth, S&P 500 earnings growth and its acceleration, beat rate and surprise size, revenue
growth breadth, profit margins, earnings yield against the 10-year Treasury, sector earnings growth, and the dollar
index (DXY) against earnings growth.

Inputs (plain Python objects, fetched by lambda_function.py):
  earn       {T: [[date, eps actual, eps estimate, revenue actual, revenue estimate], ...]} per company (FMP, the
             earnings season engine's private bank: current and former S&P 500 members)
  members    {T: {"name", "sector", "mc"}} today's S&P 500
  changes    FMP S&P 500 change list (date, addedTicker, removedTicker), to rebuild members on any past day
  shiller    [[YYYY-MM, price, dividend, earnings], ...] (Shiller's monthly S&P 500 file: reported 12-month earnings)
  fred       {series id: [[date, value], ...]}
  spx        [[YYYY-MM-DD, close], ...] daily S&P 500 closes
Every number is computed from those rows; nothing is filled in or guessed.
"""
from __future__ import annotations

from bisect import bisect_right
from datetime import date, timedelta
import math

VERSION = "1.1.1"
FIRST_MONTH = "1996-01"
TRAIN_END = "2010-12"
FLAT = 5.0               # +-5% on a year counts as flat
TINY = 0.05              # dollars per share: below this a base is too small for a percentage; the dollar change decides
STALE_DAYS = 200         # a company whose last report is older than this has no current read
SPAN_DAYS = 400          # four quarters must sit inside this many days
SHILLER_LAG = 3          # months: S&P's reported earnings appear about a quarter after the quarter ends
CAP = 100.0
SECTOR_FROM_FMP = {
    "Financial Services": "Financials", "Healthcare": "Health Care", "Consumer Cyclical": "Consumer Discretionary",
    "Consumer Defensive": "Consumer Staples", "Basic Materials": "Materials", "Technology": "Information Technology",
    "Information Technology": "Information Technology", "Communication Services": "Communication Services",
    "Industrials": "Industrials", "Energy": "Energy", "Utilities": "Utilities", "Real Estate": "Real Estate",
    "Financials": "Financials", "Health Care": "Health Care", "Consumer Discretionary": "Consumer Discretionary",
    "Consumer Staples": "Consumer Staples", "Materials": "Materials",
}
# ICE U.S. Dollar Index weights (fixed since the euro replaced its legacy currencies in 1999)
DXY_K = 50.14348112
DXY_LEGS = [("DEXUSEU", -0.576, False), ("DEXJPUS", 0.136, True), ("DEXUSUK", -0.119, False),
            ("DEXCAUS", 0.091, True), ("DEXSDUS", 0.042, True), ("DEXSZUS", 0.036, True)]
DEM_PER_EUR = 1.95583
RULES = {
    "growth": "Each company's earnings per share over its last four reported quarters (trailing four quarters) against the "
              "four quarters before them. Growing is more than +5% on a year, falling (dumping) is more than -5%, flat is in "
              "between. A company that swung from a profit to a loss counts as falling, from a loss to a profit as growing. "
              "When the year-earlier figure is under 5 cents a share, the dollar change decides (more than 5 cents up or down).",
    "eps": "Earnings per share are the adjusted figures analysts forecast and companies report each quarter (FMP).",
    "members": "A company counts on a past day only if it was in the S&P 500 that day, rebuilt from the index's list of "
               "additions and removals.",
    "stale": "A company whose latest report is more than 200 days old has no current read.",
    "breadth": "Breadth is the share of members with growing earnings; net breadth is growing minus falling.",
    "aggregate": "S&P 500 earnings growth is the index's reported 12-month earnings per share (Shiller's monthly file, "
                 "S&P's as-reported earnings) against a year earlier; acceleration is the change in that growth over 3 months.",
    "beats": "Beat rate is the share of members whose quarterly report in the last 3 months beat the analysts' average "
             "estimate; surprise is (actual - estimate) / |estimate|, capped at +-100%, averaged.",
    "margin": "Profit margin is US corporate profits after tax as a share of GDP (BEA, quarterly): the economy-wide margin, "
              "not the S&P 500's own.",
    "erp": "Earnings yield is the S&P 500's 12-month earnings over its price; the gap to the 10-year Treasury yield is the "
           "simple equity risk premium funds call the Fed model.",
    "dxy": "The dollar index is built from the Federal Reserve's daily exchange rates with ICE's fixed weights (euro 57.6%, "
           "yen 13.6%, pound 11.9%, Canadian dollar 9.1%, krona 4.2%, Swiss franc 3.6%); before 1999 the euro leg is the "
           "German mark at its conversion rate (the mark's monthly average when the daily rate is missing).",
    "test": "Every rule was picked on 1996-2010 only and then checked, untouched, on 2011 onward. Signals use only what was "
            "known at each month end: company reports by their report dates, S&P's earnings 3 months late.",
}


# ------------------------------------------------------------------ small helpers

def num(v):
    try:
        f = float(v)
    except (TypeError, ValueError):
        return None
    return f if math.isfinite(f) else None


def d(s):
    return date(int(s[0:4]), int(s[5:7]), int(s[8:10]))


def month_add(k, n):
    i = int(k[:4]) * 12 + int(k[5:7]) - 1 + n
    return "%04d-%02d" % (i // 12, i % 12 + 1)


def months(a, b):
    out, k = [], a
    while k <= b:
        out.append(k)
        k = month_add(k, 1)
    return out


def month_end(k):
    nxt = month_add(k, 1)
    return (date(int(nxt[:4]), int(nxt[5:7]), 1) - timedelta(days=1)).isoformat()


def median(xs):
    xs = sorted(x for x in xs if x is not None)
    if not xs:
        return None
    n = len(xs)
    return xs[n // 2] if n % 2 else (xs[n // 2 - 1] + xs[n // 2]) / 2.0


def mean(xs):
    xs = [x for x in xs if x is not None]
    return sum(xs) / len(xs) if xs else None


def stdev(xs):
    xs = [x for x in xs if x is not None]
    if len(xs) < 3:
        return None
    m = sum(xs) / len(xs)
    return math.sqrt(sum((x - m) ** 2 for x in xs) / (len(xs) - 1))


def corr(xs, ys):
    pairs = [(x, y) for x, y in zip(xs, ys) if x is not None and y is not None]
    if len(pairs) < 12:
        return None
    mx, my = mean([p[0] for p in pairs]), mean([p[1] for p in pairs])
    sx = math.sqrt(sum((p[0] - mx) ** 2 for p in pairs))
    sy = math.sqrt(sum((p[1] - my) ** 2 for p in pairs))
    if not sx or not sy:
        return None
    return sum((p[0] - mx) * (p[1] - my) for p in pairs) / (sx * sy)


def rnd(x, n=2):
    return None if x is None else round(x, n)


def norm_ticker(t):
    return (t or "").strip().upper().replace(".", "-")


def sector_name(s):
    return SECTOR_FROM_FMP.get(s or "", s or "Unknown") or "Unknown"


# ------------------------------------------------------------------ members on any day

def membership(members_now, changes):
    rows = []
    for c in changes or []:
        ds = (c.get("date") or "")[:10]
        if len(ds) == 10:
            rows.append((ds, norm_ticker(c.get("addedTicker")), norm_ticker(c.get("removedTicker"))))
    rows.sort(reverse=True)
    now = set(norm_ticker(t) for t in members_now)
    cache = {}

    def at(ds):
        if ds in cache:
            return cache[ds]
        s = set(now)
        for cd, add, rem in rows:
            if cd <= ds:
                break
            if add:
                s.discard(add)
            if rem:
                s.add(rem)
        cache[ds] = s
        return s
    return at


# ------------------------------------------------------------------ one company

def clean_rows(rows, today=None):
    """reported quarters (actual EPS present), one per report, ascending; two reports under 25 days apart keep the later."""
    out = []
    for r in sorted((r for r in rows or [] if isinstance(r, (list, tuple)) and len(r) >= 2 and isinstance(r[0], str)),
                    key=lambda r: r[0]):
        ds = r[0][:10]
        if len(ds) != 10 or (today and ds > today):
            continue
        a = num(r[1])
        if a is None:
            continue
        e = num(r[2]) if len(r) > 2 else None
        ra = num(r[3]) if len(r) > 3 else None
        re_ = num(r[4]) if len(r) > 4 else None
        row = (ds, a, e, ra, re_)
        if out and (d(ds) - d(out[-1][0])).days < 25:
            out[-1] = row
        else:
            out.append(row)
    return out


def classify(cur, prev):
    """(growth % or None, class) for this year's figure against last year's."""
    if cur is None or prev is None:
        return None, None
    if prev > 0 > cur:
        return (rnd(max(-CAP * 9.99, (cur - prev) / abs(prev) * 100), 1) if abs(prev) >= TINY else None), "falling"
    if prev < 0 < cur:
        return (rnd(min(CAP * 9.99, (cur - prev) / abs(prev) * 100), 1) if abs(prev) >= TINY else None), "growing"
    if abs(prev) >= TINY:
        g = (cur - prev) / abs(prev) * 100
        cls = "growing" if g > FLAT else "falling" if g < -FLAT else "flat"
        return rnd(max(-999.0, min(999.0, g)), 1), cls
    diff = cur - prev
    return None, ("growing" if diff > TINY else "falling" if diff < -TINY else "flat")


def pct_change(cur, prev):
    if cur is None or prev is None or abs(prev) < TINY:
        return None
    return max(-999.0, min(999.0, (cur - prev) / abs(prev) * 100))


def states(rows):
    """one read per report (from the 8th report on): [(report date, state dict)], ascending."""
    out = []
    for i in range(7, len(rows)):
        cur4, prev4 = rows[i - 3:i + 1], rows[i - 7:i - 3]
        if (d(cur4[-1][0]) - d(cur4[0][0])).days > SPAN_DAYS or (d(prev4[-1][0]) - d(prev4[0][0])).days > SPAN_DAYS:
            continue
        if (d(cur4[0][0]) - d(prev4[-1][0])).days > 200:
            continue
        cur, prev = sum(r[1] for r in cur4), sum(r[1] for r in prev4)
        g, cls = classify(cur, prev)
        q, q4 = rows[i][1], rows[i - 4][1]
        qy = pct_change(q, q4)
        qy_prior = pct_change(rows[i - 1][1], rows[i - 5][1]) if i >= 5 else None
        rv = [r[3] for r in cur4]
        rp = [r[3] for r in prev4]
        rev_g = None
        if all(x is not None for x in rv + rp) and sum(rp) > 0:
            rev_g = (sum(rv) - sum(rp)) / sum(rp) * 100
        e = rows[i][2]
        sur = None
        if e is not None and abs(e) >= 0.01:
            sur = max(-CAP, min(CAP, (rows[i][1] - e) / abs(e) * 100))
        out.append((rows[i][0], {
            "ttm": round(cur, 4), "prev": round(prev, 4), "g": g, "cls": cls,
            "q": q, "q_yoy": rnd(qy, 1), "acc": rnd(qy - qy_prior, 1) if qy is not None and qy_prior is not None else None,
            "rev_g": rnd(rev_g, 1), "sur": rnd(sur, 1), "beat": (None if e is None else (rows[i][1] > e + 1e-9)),
            "last": rows[i][0]}))
    return out


def state_at(st, dates, ds):
    """the read in force on day ds (the latest report on or before it, if not stale)."""
    i = bisect_right(dates, ds) - 1
    if i < 0:
        return None
    if (d(ds) - d(dates[i])).days > STALE_DAYS:
        return None
    return st[i][1]


# ------------------------------------------------------------------ dollar index, Shiller, FRED

def daily_map(rows):
    out = {}
    for r in rows or []:
        v = num(r[1]) if isinstance(r, (list, tuple)) and len(r) > 1 else None
        if v is not None and v > 0 and isinstance(r[0], str):
            out[r[0][:10]] = v
    return out


def dxy_daily(fred):
    legs = {sid: daily_map(fred.get(sid)) for sid, _, _ in DXY_LEGS}
    dem = daily_map(fred.get("DEXGEUS"))
    dem_m = {k[:7]: v for k, v in daily_map(fred.get("EXGEUS")).items()}   # monthly average, used only when the daily mark is missing
    eur = dict(legs["DEXUSEU"])
    for ds, v in dem.items():
        if ds not in eur and ds < "1999-01-04":
            eur[ds] = DEM_PER_EUR / v
    if dem_m:
        for ds in legs["DEXJPUS"]:
            if ds < "1999-01-04" and ds not in eur and ds[:7] in dem_m:
                eur[ds] = DEM_PER_EUR / dem_m[ds[:7]]
    legs["DEXUSEU"] = eur
    days = sorted(set(eur) & set(legs["DEXJPUS"]) & set(legs["DEXUSUK"]) & set(legs["DEXCAUS"])
                  & set(legs["DEXSDUS"]) & set(legs["DEXSZUS"]))
    out = []
    for ds in days:
        v = DXY_K
        for sid, w, per_usd in DXY_LEGS:
            x = legs[sid][ds]
            # every weight applies to the rate quoted as foreign currency per dollar; EUR and GBP are quoted the other way
            v *= (x if per_usd else 1.0 / x) ** abs(w)
        out.append((ds, v))
    return out


def month_last(rows):
    out = {}
    for ds, v in rows:
        if v is not None:
            out[ds[:7]] = v
    return out


def month_mean(rows):
    acc = {}
    for ds, v in rows:
        if v is not None:
            acc.setdefault(ds[:7], []).append(v)
    return {k: sum(v) / len(v) for k, v in acc.items()}


def yoy(series, k, lag=12):
    a, b = series.get(k), series.get(month_add(k, -lag))
    if a is None or b is None or b == 0:
        return None
    return (a / b - 1) * 100


def quarterly_ratio(num_rows, den_rows):
    n, dd = daily_map(num_rows), daily_map(den_rows)
    return [(ds, n[ds] / dd[ds] * 100) for ds in sorted(set(n) & set(dd)) if dd[ds]]


# ------------------------------------------------------------------ walk-forward tests

def perf(rets, rf):
    rets = [(r, f) for r, f in zip(rets, rf) if r is not None]
    if len(rets) < 24:
        return None
    lvl, peak, worst = 1.0, 1.0, 0.0
    for r, _ in rets:
        lvl *= 1 + r
        peak = max(peak, lvl)
        worst = min(worst, lvl / peak - 1)
    n = len(rets)
    ex = [r - (f or 0.0) for r, f in rets]
    sd = stdev(ex)
    return {"cagr": round((lvl ** (12.0 / n) - 1) * 100, 1), "sharpe": round(mean(ex) / sd * math.sqrt(12), 2) if sd else None,
            "worst": round(worst * 100, 1), "months": n}


def run_rule(sig, ret_next, rf_next, mlist, lo, hi):
    """hold the S&P 500 next month when sig[m] is True, cash otherwise; months lo..hi (signal month)."""
    r, f, inmkt = [], [], 0
    for m in mlist:
        if m < lo or m > hi:
            continue
        rn, fn = ret_next.get(m), rf_next.get(m, 0.0)
        s = sig.get(m)
        if rn is None or s is None:
            continue
        r.append(rn if s else fn)
        f.append(fn)
        inmkt += 1 if s else 0
    p = perf(r, f)
    if p:
        p["in_market"] = round(inmkt / len(r) * 100) if r else None
    return p


def fwd_spread(sig, fwd6, mlist, lo, hi):
    """average S&P 500 return over the next 6 months when the signal is on vs off."""
    on, off = [], []
    for m in mlist:
        if lo <= m <= hi and sig.get(m) is not None and fwd6.get(m) is not None:
            (on if sig[m] else off).append(fwd6[m])
    if len(on) < 12 or len(off) < 12:
        return None
    return {"on": round(mean(on), 1), "off": round(mean(off), 1), "n_on": len(on), "n_off": len(off),
            "up_on": round(sum(1 for x in on if x > 0) / len(on) * 100), "up_off": round(sum(1 for x in off if x > 0) / len(off) * 100)}


def verdict(test, bh):
    if not test or not bh or test.get("sharpe") is None or bh.get("sharpe") is None:
        return "none"
    if test["sharpe"] >= bh["sharpe"] + 0.05 and test["cagr"] >= bh["cagr"] - 1.5:
        return "edge"
    if test["worst"] >= bh["worst"] + 5 and test["sharpe"] >= bh["sharpe"] - 0.1:
        return "risk"
    return "none"


GAUGES = [
    ("breadth_level", "Earnings breadth level",
     "Hold the S&P 500 while net breadth (growing minus falling) is above a level picked on 1996-2010; cash otherwise.",
     "net", "above", [-10, 0, 10, 20, 30]),
    ("breadth_turn", "Earnings breadth turning up",
     "Hold while net breadth is higher than it was N months before (N picked on 1996-2010); cash otherwise.",
     "net", "rising", [3, 6, 12]),
    ("eps_accel", "S&P 500 earnings growth accelerating",
     "Hold while the S&P 500's earnings growth on a year (known 3 months late) is higher than N months before.",
     "eps_yoy_known", "rising", [3, 6, 12]),
    ("eps_growth", "S&P 500 earnings growing",
     "Hold while the S&P 500's earnings growth on a year (known 3 months late) is above a level picked on 1996-2010.",
     "eps_yoy_known", "above", [-10, 0, 5, 10]),
    ("beat_trend", "Beat rate rising",
     "Hold while the share of companies beating estimates over the last 3 months is above its own 12-month average.",
     "beat", "above_avg", [12]),
    ("revision_proxy", "Quarterly growth accelerating (median company)",
     "Hold while the median member's latest-quarter growth is speeding up (acceleration above zero, smoothed over N months).",
     "med_acc", "above_smooth", [1, 3, 6]),
    ("dxy", "Dollar index falling or calm",
     "Hold while the dollar index's change on a year is below a level picked on 1996-2010 (a strong dollar weighs on "
     "S&P 500 earnings earned abroad).",
     "dxy_yoy", "below", [0, 5, 10]),
    ("erp", "Earnings yield over the 10-year",
     "Hold while the S&P 500's earnings yield minus the 10-year Treasury yield is above a level picked on 1996-2010.",
     "erp", "above", [-2, -1, 0, 1]),
]


def signal_series(hist, field, kind, p, mlist):
    s = {}
    vals = hist.get(field) or {}
    for i, m in enumerate(mlist):
        v = vals.get(m)
        if v is None:
            continue
        if kind == "above":
            s[m] = v > p
        elif kind == "below":
            s[m] = v < p
        elif kind == "rising":
            b = vals.get(month_add(m, -p))
            if b is not None:
                s[m] = v > b
        elif kind == "above_avg":
            past = [vals.get(month_add(m, -j)) for j in range(1, p + 1)]
            past = [x for x in past if x is not None]
            if len(past) >= p // 2:
                s[m] = v > mean(past)
        elif kind == "above_smooth":
            past = [vals.get(month_add(m, -j)) for j in range(0, p)]
            past = [x for x in past if x is not None]
            if past:
                s[m] = mean(past) > 0
    return s


def test_gauges(hist, ret_next, rf_next, fwd6, mlist, last_full):
    lo, test_lo = FIRST_MONTH, month_add(TRAIN_END, 1)
    always = {m: True for m in mlist}
    bh_train = run_rule(always, ret_next, rf_next, mlist, lo, TRAIN_END)
    bh_test = run_rule(always, ret_next, rf_next, mlist, test_lo, last_full)
    out = []
    for gid, name, rule, field, kind, grid in GAUGES:
        tried, best = [], None
        for p in grid:
            sig = signal_series(hist, field, kind, p, mlist)
            tr = run_rule(sig, ret_next, rf_next, mlist, lo, TRAIN_END)
            if not tr or tr.get("in_market") is None or tr["in_market"] < 35 or tr.get("sharpe") is None:
                tried.append({"p": p, "train": tr})
                continue
            tried.append({"p": p, "train": tr})
            if best is None or tr["sharpe"] > best[1]["sharpe"]:
                best = (p, tr, sig)
        row = {"id": gid, "name": name, "rule": rule, "tried": tried}
        if best is None:
            row.update({"verdict": "none", "note": "no setting held the market at least 35% of 1996-2010"})
            out.append(row)
            continue
        p, tr, sig = best
        te = run_rule(sig, ret_next, rf_next, mlist, test_lo, last_full)
        row.update({"p": p, "train": tr, "test": te, "verdict": verdict(te, bh_test),
                    "spread_train": fwd_spread(sig, fwd6, mlist, lo, TRAIN_END),
                    "spread_test": fwd_spread(sig, fwd6, mlist, test_lo, last_full),
                    "now": sig.get(mlist[-1]) if mlist else None})
        out.append(row)
    return {"buy_hold": {"train": bh_train, "test": bh_test}, "gauges": out}


def dxy_lead_test(hist, mlist, last_known):
    """Does the dollar index's change on a year lead S&P 500 earnings growth? x = DXY change on a year at month t,
    y = the change in S&P 500 earnings growth over the next h months (S&P's own figures, as later reported)."""
    dy, ey = hist.get("dxy_yoy") or {}, hist.get("eps_yoy") or {}
    out = {}
    for h in (6, 12):
        rows = []
        for m in mlist:
            fut = month_add(m, h)
            if fut > last_known or dy.get(m) is None or ey.get(m) is None or ey.get(fut) is None:
                continue
            rows.append((m, dy[m], ey[fut] - ey[m]))
        res = {}
        for part, a, b in (("train", FIRST_MONTH, TRAIN_END), ("test", month_add(TRAIN_END, 1), "9999-12")):
            sub = [r for r in rows if a <= r[0] <= b]
            res[part] = {"n": len(sub), "corr": rnd(corr([r[1] for r in sub], [r[2] for r in sub]), 2),
                         "base_slower": round(sum(1 for r in sub if r[2] < 0) / len(sub) * 100) if sub else None}
        best = None
        for thr in (0, 5, 10):
            sub = [r for r in rows if r[0] <= TRAIN_END and r[1] > thr]
            if len(sub) < 12:
                continue
            hit = sum(1 for r in sub if r[2] < 0) / len(sub) * 100
            if best is None or hit > best[1]:
                best = (thr, hit)
        if best:
            thr = best[0]
            for part, a, b in (("train", FIRST_MONTH, TRAIN_END), ("test", month_add(TRAIN_END, 1), "9999-12")):
                sub = [r for r in rows if a <= r[0] <= b and r[1] > thr]
                res[part]["thr"] = thr
                res[part]["n_strong"] = len(sub)
                res[part]["hit_slower"] = round(sum(1 for r in sub if r[2] < 0) / len(sub) * 100) if sub else None
        tr, te = res["train"], res["test"]
        lead = (tr.get("corr") is not None and te.get("corr") is not None and tr["corr"] < -0.15 and te["corr"] < -0.15
                and te.get("hit_slower") is not None and te.get("base_slower") is not None
                and te["hit_slower"] >= te["base_slower"] + 8)
        res["verdict"] = "leads" if lead else "no lead"
        out["h%d" % h] = res
    return out


# ------------------------------------------------------------------ change on a year (1.1.0)
# Khalid, 2026-12-20 15:04 UTC: "Add change from a year ago to sp500 earning breadth and growth and all the indicators".
# Each item: (id, label, history field, direction (+1: a rise is good news for stocks, -1: a rise is bad news),
# months late the figure is known, unit of the change ("pts" = value now minus a year ago, "%" = % change from a year ago)).
YOY_ITEMS = [
    ("net", "Net earnings breadth", "net", 1, 0, "pts"),
    ("grow", "Companies growing", "grow", 1, 0, "pts"),
    ("fall", "Companies falling", "fall", -1, 0, "pts"),
    ("eps_yoy", "S&P 500 earnings growth", "eps_yoy", 1, SHILLER_LAG, "pts"),
    ("eps", "S&P 500 earnings per share", "eps", 1, SHILLER_LAG, "%"),
    ("med_g", "Median company growth", "med_g", 1, 0, "pts"),
    ("med_acc", "Median quarterly acceleration", "med_acc", 1, 0, "pts"),
    ("beat", "Beat rate", "beat", 1, 0, "pts"),
    ("sur", "Average surprise", "sur", 1, 0, "pts"),
    ("rev_grow", "Revenue growth breadth", "rev_grow", 1, 0, "pts"),
    ("margin", "Profit margin (US companies)", "margin", 1, 5, "pts"),
    ("ey", "S&P 500 earnings yield", "ey", 1, 0, "pts"),
    ("erp", "Earnings yield minus 10-year", "erp", 1, 0, "pts"),
    ("y10", "10-year Treasury yield", "y10", -1, 0, "pts"),
    ("dxy", "Dollar index (DXY)", "dxy", -1, 0, "%"),
]
TURN_QUIET = 3      # a turn = the change on a year flips sign after at least this many months on the other side


def yoy_change(vals, unit):
    """{month: change on a year} for a monthly series."""
    out = {}
    for m, v in vals.items():
        a = vals.get(month_add(m, -12))
        if v is None or a is None:
            continue
        if unit == "%":
            if a:
                out[m] = (v / a - 1) * 100
        else:
            out[m] = v - a
    return out


def yoy_change_test(hist, ret_next, rf_next, fwd6, mlist, last_full, last_known):
    """For every indicator: does its change on a year mark turns? Three checks, each on 1996-2010 and 2011 on:
    1. rule: hold the S&P 500 while the change on a year points the good way (nothing picked, so both halves are out of sample);
    2. turns: the S&P 500 over the next 6 months after the change flips up vs after it flips down, and how often S&P 500
       earnings growth moved the same way over those 6 months;
    3. lead on earnings: correlation of the change with how much S&P 500 earnings growth changes over the next 6 months."""
    always = {m: True for m in mlist}
    halves = (("train", FIRST_MONTH, TRAIN_END), ("test", month_add(TRAIN_END, 1), last_full))
    bh = {h: run_rule(always, ret_next, rf_next, mlist, a, b) for h, a, b in halves}
    ey = hist.get("eps_yoy") or {}
    out = []
    for iid, label, field, dirn, lag, unit in YOY_ITEMS:
        chg = yoy_change(hist.get(field) or {}, unit)
        known = {m: chg.get(month_add(m, -lag)) for m in mlist}
        sig = {m: dirn * v > 0 for m, v in known.items() if v is not None and v != 0}
        row = {"id": iid, "label": label, "field": field, "dir": dirn, "lag": lag, "unit": unit}
        ks = sorted(chg)
        if ks:
            k = ks[-1]
            row.update({"month": k, "change": rnd(chg[k], 1), "value": rnd((hist.get(field) or {}).get(k), 2),
                        "year_ago": rnd((hist.get(field) or {}).get(month_add(k, -12)), 2),
                        "now": dirn * chg[k] > 0 if chg[k] else None})
        if len(sig) < 120:
            row["verdict"] = "none"
            row["note"] = "not enough history"
            out.append(row)
            continue
        # turns (known months only)
        turns = []
        sm = [m for m in mlist if m in sig]
        for i in range(TURN_QUIET, len(sm)):
            m = sm[i]
            prev = [sig[sm[j]] for j in range(i - TURN_QUIET, i)]
            if all(p != sig[m] for p in prev) and month_add(sm[i - TURN_QUIET], TURN_QUIET) == m:
                turns.append((m, "up" if sig[m] else "down"))
        if turns:
            row["last_turn"] = {"month": turns[-1][0], "dir": turns[-1][1]}
        res = {}
        same = {m: True for m in sig}      # holding the S&P 500 over the very months the signal exists
        bh_same = {h: run_rule(same, ret_next, rf_next, mlist, a, b) for h, a, b in halves}
        for h, a, b in halves:
            rr = run_rule(sig, ret_next, rf_next, mlist, a, b)
            ups = [fwd6[m] for m, t in turns if t == "up" and a <= m <= b and m in fwd6]
            dns = [fwd6[m] for m, t in turns if t == "down" and a <= m <= b and m in fwd6]
            allm = [fwd6[m] for m in mlist if a <= m <= b and m in fwd6]
            e_up = [ey[month_add(m, 6)] - ey[m] for m, t in turns if t == "up" and a <= m <= b
                    and month_add(m, 6) <= last_known and ey.get(m) is not None and ey.get(month_add(m, 6)) is not None]
            e_dn = [ey[month_add(m, 6)] - ey[m] for m, t in turns if t == "down" and a <= m <= b
                    and month_add(m, 6) <= last_known and ey.get(m) is not None and ey.get(month_add(m, 6)) is not None]
            e_all = [ey[month_add(m, 6)] - ey[m] for m in mlist if a <= m <= b and month_add(m, 6) <= last_known
                     and ey.get(m) is not None and ey.get(month_add(m, 6)) is not None]
            xs, ys = [], []
            for m in mlist:
                fut = month_add(m, 6)
                if a <= m <= b and known.get(m) is not None and fut <= last_known and ey.get(m) is not None and ey.get(fut) is not None:
                    xs.append(dirn * known[m])
                    ys.append(ey[fut] - ey[m])
            ne = len(e_up) + len(e_dn)
            res[h] = {"rule": rr, "hold": bh_same[h], "verdict": verdict(rr, bh_same[h]),
                      "n_up": len(ups), "n_down": len(dns),
                      "fwd_up": rnd(mean(ups), 1) if ups else None, "fwd_down": rnd(mean(dns), 1) if dns else None,
                      "fwd_all": rnd(mean(allm), 1) if allm else None,
                      "earn_hit": round((sum(1 for x in e_up if x > 0) + sum(1 for x in e_dn if x < 0)) / ne * 100) if ne else None,
                      "earn_base": round(max(sum(1 for x in e_all if x > 0), sum(1 for x in e_all if x < 0)) / len(e_all) * 100) if e_all else None,
                      "corr": rnd(corr(xs, ys), 2), "n_corr": len(xs)}
        tr, te = res["train"], res["test"]
        price = te["verdict"] in ("edge", "risk") and tr["rule"] and tr["hold"] and tr["rule"].get("sharpe") is not None \
            and tr["rule"]["sharpe"] >= tr["hold"]["sharpe"] - 0.1
        earn = (tr["corr"] is not None and te["corr"] is not None and tr["corr"] > 0.15 and te["corr"] > 0.15
                and te["earn_hit"] is not None and te["earn_base"] is not None and te["earn_hit"] >= te["earn_base"] + 8
                and te["n_up"] + te["n_down"] >= 4)
        contra = all(r["fwd_up"] is not None and r["fwd_down"] is not None and r["n_up"] >= 3 and r["n_down"] >= 3
                     and r["fwd_up"] < r["fwd_down"] - 2 for r in (tr, te))
        row.update(res)
        row["verdict"] = te["verdict"] if price else "none"
        # a strong negative link in both periods: a big rise on a year comes before slower earnings growth (growth rates turn back)
        revert = tr["corr"] is not None and te["corr"] is not None and tr["corr"] < -0.3 and te["corr"] < -0.3
        row["earnings_lead"] = bool(earn)
        row["earnings_reverts"] = bool(revert)
        row["marks"] = ("price and earnings" if price and earn else "price" if price else "earnings" if earn
                        else "reverts" if revert else "contrarian" if contra else "none")
        out.append(row)
    return {"buy_hold": bh, "items": out, "turn_quiet": TURN_QUIET}


# ------------------------------------------------------------------ build

def build(earn, members, changes, shiller, fred, spx, today, sectors_extra=None):
    sectors_extra = sectors_extra or {}
    at = membership(members, changes)
    comp = {}
    for t, rows in earn.items():
        tt = norm_ticker(t)
        st = states(clean_rows(rows, today))
        if st:
            comp[tt] = (st, [s[0] for s in st], clean_rows(rows, today))

    def sec(t):
        if t in members:
            return sector_name(members[t].get("sector"))
        return sector_name(sectors_extra.get(t))

    cur_m = today[:7]
    mlist = months(FIRST_MONTH, cur_m)
    ends = {m: (today if m == cur_m else month_end(m)) for m in mlist}

    # ---- breadth history
    H = {f: {} for f in ("grow", "flat", "fall", "net", "cov", "n", "med_g", "beat", "sur", "rev_grow", "rev_net",
                          "med_acc", "med_rev_g")}
    sec_net = {}
    for m in mlist:
        ds = ends[m]
        mem = at(ds)
        cnt = {"growing": 0, "flat": 0, "falling": 0}
        gs, accs, revs = [], [], []
        rg = rf = rn = 0
        beats = surs = 0
        nb = 0
        per_sec = {}
        lo3 = (d(ds) - timedelta(days=92)).isoformat()
        for t in mem:
            c = comp.get(t)
            if not c:
                continue
            s = state_at(c[0], c[1], ds)
            if not s:
                continue
            cnt[s["cls"]] += 1
            if s["g"] is not None:
                gs.append(max(-CAP, min(CAP, s["g"])))
            if s["acc"] is not None:
                accs.append(max(-CAP, min(CAP, s["acc"])))
            if s["rev_g"] is not None:
                revs.append(s["rev_g"])
                rn += 1
                rg += 1 if s["rev_g"] > FLAT else 0
                rf += 1 if s["rev_g"] < -FLAT else 0
            if s["last"] > lo3 and s["beat"] is not None:
                nb += 1
                beats += 1 if s["beat"] else 0
                surs += s["sur"] or 0.0
            ps = per_sec.setdefault(sec(t), [0, 0, 0])
            ps[0] += 1
            ps[1] += 1 if s["cls"] == "growing" else 0
            ps[2] += 1 if s["cls"] == "falling" else 0
        n = sum(cnt.values())
        H["n"][m] = n
        H["cov"][m] = round(n / len(mem) * 100) if mem else None
        if n >= 100:
            H["grow"][m] = round(cnt["growing"] / n * 100, 1)
            H["flat"][m] = round(cnt["flat"] / n * 100, 1)
            H["fall"][m] = round(cnt["falling"] / n * 100, 1)
            H["net"][m] = round((cnt["growing"] - cnt["falling"]) / n * 100, 1)
            H["med_g"][m] = rnd(median(gs), 1)
            H["med_acc"][m] = rnd(median(accs), 1)
        if rn >= 100:
            H["rev_grow"][m] = round(rg / rn * 100, 1)
            H["rev_net"][m] = round((rg - rf) / rn * 100, 1)
            H["med_rev_g"][m] = rnd(median(revs), 1)
        if nb >= 50:
            H["beat"][m] = round(beats / nb * 100, 1)
            H["sur"][m] = round(surs / nb, 1)
        for sname, (k, g_, f_) in per_sec.items():
            if k >= 5 and sname != "Unknown":
                sec_net.setdefault(sname, {})[m] = round((g_ - f_) / k * 100, 1)

    # ---- Shiller: S&P 500 earnings, growth, acceleration, earnings yield
    sh_e, sh_p, sh_dv = {}, {}, {}
    for r in shiller or []:
        k = (r[0] or "")[:7]
        if len(k) != 7:
            continue
        p, dv, e = num(r[1]), num(r[2]) if len(r) > 2 else None, num(r[3]) if len(r) > 3 else None
        if p:
            sh_p[k] = p
        if dv:
            sh_dv[k] = dv
        if e:
            sh_e[k] = e
    last_e = max(sh_e) if sh_e else None
    allm = months("1990-01", cur_m)
    for f in ("eps", "eps_yoy", "eps_acc", "eps_yoy_known", "ey", "y10", "erp", "dxy", "dxy_yoy", "margin", "spx"):
        H[f] = {}
    for m in allm:
        if m in sh_e:
            H["eps"][m] = round(sh_e[m], 2)
            g = yoy(sh_e, m)
            if g is not None:
                H["eps_yoy"][m] = round(g, 1)
    for m in allm:
        g = H["eps_yoy"].get(m)
        g3 = H["eps_yoy"].get(month_add(m, -3))
        if g is not None and g3 is not None:
            H["eps_acc"][m] = round(g - g3, 1)
        kn = H["eps_yoy"].get(month_add(m, -SHILLER_LAG))
        if kn is not None:
            H["eps_yoy_known"][m] = kn

    # S&P 500 month-end closes (daily file), else Shiller's monthly average
    spx_m = month_last([(r[0], num(r[1])) for r in spx or [] if isinstance(r, (list, tuple)) and len(r) > 1])
    for m in allm:
        v = spx_m.get(m) or sh_p.get(m)
        if v:
            H["spx"][m] = round(v, 2)
    y10 = month_mean([(r[0], num(r[1])) for r in fred.get("DGS10") or []])
    for m in allm:
        e = sh_e.get(month_add(m, -SHILLER_LAG))
        p = H["spx"].get(m)
        if e and p:
            H["ey"][m] = round(e / p * 100, 2)
            if y10.get(m) is not None:
                H["y10"][m] = round(y10[m], 2)
                H["erp"][m] = round(e / p * 100 - y10[m], 2)

    dxy_m = month_last(dxy_daily(fred))
    for m in allm:
        if m in dxy_m:
            H["dxy"][m] = round(dxy_m[m], 2)
            g = yoy(dxy_m, m)
            if g is not None:
                H["dxy_yoy"][m] = round(g, 1)
    margin = dict((ds[:7], v) for ds, v in quarterly_ratio(fred.get("CP"), fred.get("GDP")))
    qk = sorted(margin)
    for m in allm:      # each quarter's figure stands for its three months (BEA dates a quarter by its first month)
        i = bisect_right(qk, m) - 1
        if i >= 0 and month_add(qk[i], 2) >= m:
            H["margin"][m] = round(margin[qk[i]], 2)

    # ---- returns for the tests (S&P 500 price + Shiller dividends, cash = 3-month bill)
    tb = month_mean([(r[0], num(r[1])) for r in fred.get("TB3MS") or []])
    ret_next, rf_next, fwd6 = {}, {}, {}
    for m in allm:
        a, b = H["spx"].get(m), H["spx"].get(month_add(m, 1))
        if a and b and month_add(m, 1) < cur_m:
            dy = (sh_dv.get(month_add(m, 1)) or sh_dv.get(m) or 0.0) / b / 12.0 if sh_dv else 0.0
            ret_next[m] = b / a - 1 + dy
            rf_next[m] = (tb.get(m) or 0.0) / 1200.0
        c = H["spx"].get(month_add(m, 6))
        if a and c and month_add(m, 6) < cur_m:
            fwd6[m] = (c / a - 1) * 100
    last_full = month_add(cur_m, -2)
    test = test_gauges(H, ret_next, rf_next, fwd6, mlist, last_full)
    dlead = dxy_lead_test(H, months("1990-01", cur_m), last_e or cur_m)
    yrec = yoy_change_test(H, ret_next, rf_next, fwd6, mlist, last_full, last_e or cur_m)

    # ---- today: companies, sectors, counts
    mem_now = set(members)
    rows = []
    for t in sorted(mem_now):
        c = comp.get(t)
        s = state_at(c[0], c[1], today) if c else None
        m = members[t]
        row = {"t": t, "name": m.get("name"), "sector": sec(t), "mc": m.get("mc")}
        if s:
            row.update({k: s[k] for k in ("ttm", "prev", "g", "cls", "q", "q_yoy", "acc", "rev_g", "sur", "beat", "last")})
            # the read a year ago, for the "turned" flag
            ago = state_at(c[0], c[1], (d(today) - timedelta(days=365)).isoformat())
            row["cls_ago"] = ago["cls"] if ago else None
            row["g_ago"] = ago["g"] if ago else None
            row["dg"] = rnd(max(-CAP * 5, min(CAP * 5, s["g"] - ago["g"])), 1) if ago and s["g"] is not None and ago["g"] is not None else None
            row["streak"] = growth_streak(c[0])
        else:
            row["cls"] = None
            row["why"] = ("no report history" if not c else "latest report older than %d days" % STALE_DAYS)
        rows.append(row)

    def lead_key(r):
        cls_rank = {"growing": 0, "flat": 1, "falling": 2, None: 3}[r.get("cls")]
        g = r.get("g")
        return (cls_rank, -(g if g is not None else -1e9), -(r.get("mc") or 0))
    rows.sort(key=lead_key)
    for i, r in enumerate(rows):
        r["rank"] = i + 1
    n_cls = [r for r in rows if r.get("cls")]
    counts = {c: sum(1 for r in n_cls if r["cls"] == c) for c in ("growing", "flat", "falling")}
    counts["n"] = len(n_cls)
    counts["no_read"] = len(rows) - len(n_cls)
    mc_tot = sum(r.get("mc") or 0 for r in n_cls)
    counts["mc_share"] = {c: (round(sum(r.get("mc") or 0 for r in n_cls if r["cls"] == c) / mc_tot * 100, 1) if mc_tot else None)
                          for c in ("growing", "flat", "falling")}
    counts["turned_up"] = sum(1 for r in n_cls if r["cls"] == "growing" and r.get("cls_ago") == "falling")
    counts["turned_down"] = sum(1 for r in n_cls if r["cls"] == "falling" and r.get("cls_ago") == "growing")
    counts["ago"] = {c: sum(1 for r in n_cls if r.get("cls_ago") == c) for c in ("growing", "flat", "falling")}

    sectors = []
    by = {}
    for r in n_cls:
        by.setdefault(r["sector"], []).append(r)
    for sname, rs in by.items():
        if sname == "Unknown":
            continue
        k = len(rs)
        gr = sum(1 for r in rs if r["cls"] == "growing")
        fa = sum(1 for r in rs if r["cls"] == "falling")
        mc = sum(r.get("mc") or 0 for r in rs)
        wg = None
        if mc:
            vals = [(max(-CAP, min(CAP, r["g"])), r.get("mc") or 0) for r in rs if r.get("g") is not None]
            wsum = sum(w for _, w in vals)
            wg = sum(g * w for g, w in vals) / wsum if wsum else None
        beats = [r for r in rs if r.get("beat") is not None and r.get("last", "") > (d(today) - timedelta(days=92)).isoformat()]
        sectors.append({"sector": sname, "n": k, "growing": gr, "flat": k - gr - fa, "falling": fa,
                        "net": round((gr - fa) / k * 100, 1), "med_g": rnd(median([r.get("g") for r in rs]), 1),
                        "w_g": rnd(wg, 1), "med_acc": rnd(median([r.get("acc") for r in rs]), 1),
                        "med_rev_g": rnd(median([r.get("rev_g") for r in rs]), 1),
                        "beat": round(sum(1 for r in beats if r["beat"]) / len(beats) * 100) if beats else None,
                        "net_ago": sec_net.get(sname, {}).get(month_add(cur_m, -12)),
                        "med_g_ago": rnd(median([r.get("g_ago") for r in rs]), 1)})
    sectors.sort(key=lambda s: -(s["med_g"] if s["med_g"] is not None else -1e9))

    def last_of(f, upto=cur_m):
        ks = [k for k in H[f] if k <= upto]
        return (max(ks), H[f][max(ks)]) if ks else (None, None)

    def gauge(f, label, unit, note):
        k, v = last_of(f)
        ago = H[f].get(month_add(k, -12)) if k else None
        return {"id": f, "label": label, "unit": unit, "month": k, "value": v, "year_ago": ago,
                "change": rnd(v - ago, 1) if v is not None and ago is not None else None,
                "change_pct": rnd((v / ago - 1) * 100, 1) if v is not None and ago else None, "note": note}
    gauges = [
        gauge("net", "Net earnings breadth", "pts", "Growing minus falling, share of S&P 500 members"),
        gauge("grow", "Companies growing", "%", "Share of members with earnings up more than 5% on a year"),
        gauge("flat", "Companies flat", "%", "Share of members with earnings within 5% of a year earlier"),
        gauge("fall", "Companies falling", "%", "Share of members with earnings down more than 5% on a year"),
        gauge("eps", "S&P 500 earnings per share", "$", "Index 12-month reported earnings per share (S&P via Shiller)"),
        gauge("eps_yoy", "S&P 500 earnings growth", "%", "Index 12-month reported earnings per share on a year (S&P via Shiller)"),
        gauge("eps_acc", "Earnings acceleration", "pts", "Change in S&P 500 earnings growth over 3 months"),
        gauge("med_g", "Median company growth", "%", "Median member's trailing-four-quarter EPS growth"),
        gauge("med_acc", "Median quarterly acceleration", "pts", "Median member's latest-quarter growth minus the quarter before"),
        gauge("beat", "Beat rate", "%", "Members beating the EPS estimate in the last 3 months"),
        gauge("sur", "Average surprise", "%", "Average EPS surprise in the last 3 months"),
        gauge("rev_grow", "Revenue growth breadth", "%", "Members with revenue up more than 5% on a year"),
        gauge("med_rev_g", "Median revenue growth", "%", "Median member's trailing-four-quarter revenue growth"),
        gauge("margin", "Profit margin (US companies)", "% of GDP", "Corporate profits after tax over GDP (BEA)"),
        gauge("ey", "S&P 500 earnings yield", "%", "12-month earnings over price"),
        gauge("y10", "10-year Treasury yield", "%", "Monthly average (FRED DGS10)"),
        gauge("erp", "Earnings yield minus 10-year", "pts", "The Fed model gap"),
        gauge("dxy", "Dollar index (DXY)", "", "ICE weights on Federal Reserve exchange rates"),
        gauge("dxy_yoy", "Dollar index change on a year", "%", "A rising dollar trims S&P 500 earnings earned abroad"),
    ]
    k_eps, v_eps = last_of("eps_yoy")
    spx_row = {"t": "S&P 500", "name": "S&P 500 index (aggregate)", "sector": "All", "g": v_eps, "month": k_eps,
               "cls": (None if v_eps is None else "growing" if v_eps > FLAT else "falling" if v_eps < -FLAT else "flat"),
               "ttm": H["eps"].get(k_eps), "med_g": last_of("med_g")[1], "net": last_of("net")[1]}
    hist_out = {"months": allm, "fields": {f: [H[f].get(m) for m in allm] for f in H}, "sectors": {
        s: [v.get(m) for m in allm] for s, v in sorted(sec_net.items())}}
    return {
        "version": VERSION, "as_of": today, "rules": RULES, "spx": spx_row, "counts": counts, "companies": rows,
        "sectors": sectors, "gauges": gauges, "record": test, "dxy_lead": dlead, "yoy_record": yrec,
        "shiller_last": last_e, "coverage": {"companies_with_history": len(comp), "months": len(mlist),
                                             "cov_1996": H["cov"].get(FIRST_MONTH), "cov_now": H["cov"].get(cur_m)},
    }, hist_out


def growth_streak(st):
    """how many reports in a row the company's class has stayed the same (latest class)."""
    if not st:
        return 0
    c = st[-1][1]["cls"]
    n = 0
    for _, s in reversed(st):
        if s["cls"] != c:
            break
        n += 1
    return n
