"""smr_build - pure functions for justhodl-smart-money-reads: turn long weekly histories (S&P 500, VIX, credit spreads,
financial conditions, money funds, margin debt, CFTC futures positioning) into named market reads, test every read
against what the S&P 500 and other markets did in the weeks after, and read the weeks ahead from the closest past weeks.

Nothing here reads the network or S3, so the whole build runs in the tests on made-up series.

Every percentile is taken against the five years BEFORE the week (no look-ahead): a read that fired in March 2009 was
decided with what was known in March 2009.
"""
import bisect
import math
from datetime import date, timedelta

LOOKBACK = 260          # weeks in a percentile window (five years)
MIN_LOOKBACK = 104      # weeks needed before a percentile counts
HORIZONS = (1, 4, 13, 26, 52)
EPISODE_GAP = 8         # quiet weeks that end an episode
FIRST_TEST_YEAR = 1996

# (id, name, family, what it means)
READS = [
    ("risk_on", "Risk on", "regime",
     "S&P 500 above its 40-week average, credit spreads not widening, VIX in the calmer half of the last five years and financial conditions loose."),
    ("risk_off", "Risk off", "regime",
     "S&P 500 below its 40-week average while credit spreads widen or the VIX sits in the top 30% of the last five years."),
    ("caution", "Caution", "regime",
     "S&P 500 within 5% of its high while at least two warnings show: credit spreads widening, VIX futures curve flattening, margin debt rolling over, mood stretched, or asset managers cutting S&P futures."),
    ("panic", "Panic", "stress",
     "VIX at 30 or more (or in its top 5% of five years) after the S&P 500 fell 7% or more in four weeks."),
    ("capitulation", "Capitulation", "stress",
     "S&P 500 15% or more below its high, the fear gauge at 85 or more, credit spreads in their top 15% and a crash-size VIX (35+) or a 12% four-week fall: forced selling."),
    ("extreme_fear", "Extreme fear", "stress",
     "The smart money fear gauge at 85 or more: volatility, credit, financial conditions, price damage and money fund hoarding all near five-year extremes."),
    ("extreme_bullish", "Extreme bullish", "extreme",
     "Mood at 80 or more (calm, tight spreads, prices near highs) while the futures crowd is in its top 20% of net longs: euphoria."),
    ("extreme_bearish", "Extreme bearish", "extreme",
     "Mood at 20 or less while the futures crowd is in its bottom 20% of net longs: everyone is braced for falls."),
    ("sm_buying_dip", "Smart money buying the dip", "smart",
     "S&P 500 8% or more below its high while asset managers (pensions, mutual funds, insurers) added the most S&P futures in eight weeks in five years."),
    ("sm_selling_rip", "Smart money selling the rally", "smart",
     "S&P 500 within 2% of its high while asset managers cut the most S&P futures in eight weeks in five years."),
]
READ_IDS = [r[0] for r in READS]

# indicator -> (label, True when a high value means more fear)
FEAR_PARTS = {
    "vix": ("VIX", True),
    "vix_ratio": ("VIX against 3-month VIX", True),
    "credit": ("Corporate credit spread", True),
    "credit_chg13": ("Credit spread change, 13 weeks", True),
    "nfci": ("Financial conditions (Chicago Fed)", True),
    "ret4": ("S&P 500 four-week return", False),
    "dd": ("S&P 500 distance from its high", False),
    "mmf_growth13": ("Retail money fund growth, 13 weeks", True),
}


# --------------------------------------------------------------------------------------------- dates and weeks
def to_date(s):
    return date(int(s[0:4]), int(s[5:7]), int(s[8:10]))


def friday_of(d):
    """The Friday that ends d's week (Saturday and Sunday belong to the week before)."""
    return d + timedelta(days=(4 - d.weekday()) % 7) if d.weekday() <= 4 else d - timedelta(days=d.weekday() - 4)


def fridays(first, last):
    d = friday_of(first)
    out = []
    while d <= last:
        out.append(d)
        d += timedelta(days=7)
    return out


def weekly_last(points, weeks, max_age_days=10, lag_days=0):
    """Last value known on each Friday: points [(iso, value)], a value counts from its date + lag_days.
    None when the newest known value is older than max_age_days."""
    pts = sorted((to_date(d) + timedelta(days=lag_days), float(v)) for d, v in points
                 if v is not None and isinstance(v, (int, float)) and math.isfinite(float(v)))
    ds = [p[0] for p in pts]
    out = []
    for w in weeks:
        i = bisect.bisect_right(ds, w) - 1
        out.append(pts[i][1] if i >= 0 and (w - ds[i]).days <= max_age_days else None)
    return out


# --------------------------------------------------------------------------------------------- small statistics
def _num(v):
    return v is not None and isinstance(v, (int, float)) and math.isfinite(v)


def pct_rank_trailing(xs, window=LOOKBACK, min_n=MIN_LOOKBACK):
    """Percentile (0-100) of each value against the values in the window before it (it counts itself)."""
    out = []
    for i, x in enumerate(xs):
        if not _num(x):
            out.append(None)
            continue
        past = [v for v in xs[max(0, i - window):i + 1] if _num(v)]
        if len(past) < min_n:
            out.append(None)
            continue
        below = sum(1 for v in past if v < x)
        same = sum(1 for v in past if v == x)
        out.append(round(100.0 * (below + 0.5 * same) / len(past), 1))
    return out


def change(xs, n):
    return [xs[i] - xs[i - n] if i >= n and _num(xs[i]) and _num(xs[i - n]) else None for i in range(len(xs))]


def growth(xs, n):
    return [xs[i] / xs[i - n] - 1 if i >= n and _num(xs[i]) and _num(xs[i - n]) and xs[i - n] > 0 else None for i in range(len(xs))]


def moving_avg(xs, n):
    out = []
    for i in range(len(xs)):
        w = [v for v in xs[max(0, i - n + 1):i + 1] if _num(v)]
        out.append(sum(w) / len(w) if len(w) >= int(n * 0.8) else None)
    return out


def rolling_max(xs, n):
    out = []
    for i in range(len(xs)):
        w = [v for v in xs[max(0, i - n + 1):i + 1] if _num(v)]
        out.append(max(w) if w else None)
    return out


def median(v):
    v = sorted(x for x in v if _num(x))
    if not v:
        return None
    m = len(v) // 2
    return v[m] if len(v) % 2 else (v[m - 1] + v[m]) / 2


def mean(v):
    v = [x for x in v if _num(x)]
    return sum(v) / len(v) if v else None


def r2(v, n=2):
    return round(v, n) if _num(v) else None


# --------------------------------------------------------------------------------------------- the weekly panel
def build_panel(series, weeks):
    """series: {name: [values aligned to weeks]} for spx, vix, vix3m, credit, nfci, mmf, margin_yoy, spec_net, lev_net,
    am_net (missing names are fine). Returns {name: [values]} with derived columns and percentiles."""
    n = len(weeks)
    g = lambda k: list(series.get(k) or [None] * n)  # noqa: E731
    p = {"spx": g("spx")}
    spx = p["spx"]
    p["ret4"] = growth(spx, 4)
    p["ret13"] = growth(spx, 13)
    hi = rolling_max(spx, 52)
    p["dd"] = [spx[i] / hi[i] - 1 if _num(spx[i]) and _num(hi[i]) and hi[i] > 0 else None for i in range(n)]
    ma40 = moving_avg(spx, 40)
    p["trend"] = [spx[i] / ma40[i] - 1 if _num(spx[i]) and _num(ma40[i]) else None for i in range(n)]
    p["vix"] = g("vix")
    v3 = g("vix3m")
    p["vix_ratio"] = [p["vix"][i] / v3[i] if _num(p["vix"][i]) and _num(v3[i]) and v3[i] > 0 else None for i in range(n)]
    p["vix_ratio_chg4"] = change(p["vix_ratio"], 4)
    p["credit"] = g("credit")
    p["credit_chg13"] = change(p["credit"], 13)
    p["nfci"] = g("nfci")
    p["mmf"] = g("mmf")
    p["mmf_growth13"] = growth(p["mmf"], 13)
    p["margin_yoy"] = g("margin_yoy")
    p["margin_turn"] = change(p["margin_yoy"], 13)
    for k in ("spec_net", "lev_net", "am_net"):
        p[k] = g(k)
    p["am_chg8"] = change(p["am_net"], 8)
    for k in ("vix", "vix_ratio", "credit", "credit_chg13", "nfci", "ret4", "dd", "mmf_growth13", "spec_net", "lev_net",
              "am_chg8", "vix_ratio_chg4", "margin_turn"):
        p["p_" + k] = pct_rank_trailing(p[k])
    fear = []
    parts_used = []
    for i in range(n):
        vals = []
        used = []
        for k, (_, high_is_fear) in FEAR_PARTS.items():
            q = p["p_" + k][i]
            if _num(q):
                vals.append(q if high_is_fear else 100 - q)
                used.append(k)
        fear.append(round(sum(vals) / len(vals), 1) if len(vals) >= 4 else None)
        parts_used.append(used)
    p["fear"] = fear
    p["mood"] = [r2(100 - f, 1) if _num(f) else None for f in fear]
    crowd = []
    for i in range(n):
        vals = [p["p_spec_net"][i], p["p_lev_net"][i]]
        vals = [v for v in vals if _num(v)]
        crowd.append(round(sum(vals) / len(vals), 1) if vals else None)
    p["crowd"] = crowd
    p["_fear_parts"] = parts_used
    return p


def read_flags(p, i):
    """{read id: strength 0-100 or None when off}; a read that can't be judged (inputs missing) is absent."""
    v = lambda k: p[k][i] if k in p else None  # noqa: E731
    out = {}
    trend, credit13, pvix, nfci = v("trend"), v("credit_chg13"), v("p_vix"), v("nfci")
    if _num(trend) and _num(credit13) and _num(pvix):
        on = trend > 0 and credit13 <= 0 and pvix < 50 and (not _num(nfci) or nfci < 0)
        off = trend < 0 and (credit13 > 0 or pvix > 70)
        out["risk_on"] = r2(min(100, 50 + trend * 500 + (50 - pvix) / 2), 0) if on else None
        out["risk_off"] = r2(min(100, 50 - trend * 500 + max(0, pvix - 50) / 2), 0) if off else None
    vix, ret4, dd, fear = v("vix"), v("ret4"), v("dd"), v("fear")
    if _num(vix) and _num(ret4):
        hot = vix >= 30 or (_num(pvix) and pvix >= 95)
        out["panic"] = r2(min(100, vix * 1.6 + max(0, -ret4) * 200), 0) if hot and ret4 <= -0.07 else None
    if _num(dd) and _num(fear) and _num(vix) and _num(ret4) and _num(v("p_credit")):
        cap = dd <= -0.15 and fear >= 85 and v("p_credit") >= 85 and (vix >= 35 or ret4 <= -0.12)
        out["capitulation"] = r2(min(100, fear + max(0, -dd - 0.15) * 100), 0) if cap else None
    if _num(fear):
        out["extreme_fear"] = r2(fear, 0) if fear >= 85 else None
    mood, crowd = v("mood"), v("crowd")
    if _num(mood) and _num(crowd):
        out["extreme_bullish"] = r2((mood + crowd) / 2, 0) if mood >= 80 and crowd >= 80 else None
        out["extreme_bearish"] = r2(100 - (mood + crowd) / 2, 0) if mood <= 20 and crowd <= 20 else None
    am8 = v("p_am_chg8")
    if _num(am8) and _num(dd):
        out["sm_buying_dip"] = r2(am8, 0) if dd <= -0.08 and am8 >= 90 else None
        out["sm_selling_rip"] = r2(100 - am8, 0) if dd >= -0.02 and am8 <= 10 else None
    if _num(dd):
        warns = caution_warnings(p, i)
        known = sum(1 for k in ("p_credit_chg13", "p_vix_ratio_chg4", "margin_turn", "mood", "p_am_chg8") if _num(v(k)))
        if known >= 2:
            out["caution"] = r2(min(100, 40 + 20 * len(warns)), 0) if dd >= -0.05 and len(warns) >= 2 else None
    return out


def caution_warnings(p, i):
    v = lambda k: p[k][i] if k in p else None  # noqa: E731
    w = []
    if _num(v("p_credit_chg13")) and v("p_credit_chg13") >= 75 and _num(v("credit_chg13")) and v("credit_chg13") > 0:
        w.append("credit spreads widening")
    if _num(v("p_vix_ratio_chg4")) and v("p_vix_ratio_chg4") >= 80:
        w.append("VIX futures curve flattening")
    if _num(v("margin_turn")) and _num(v("margin_yoy")) and v("margin_turn") <= -0.10 and v("margin_yoy") < 0.15:
        w.append("margin debt rolling over")
    if _num(v("mood")) and v("mood") >= 80:
        w.append("mood stretched")
    if _num(v("p_am_chg8")) and v("p_am_chg8") <= 20:
        w.append("asset managers cutting S&P futures")
    return w


# --------------------------------------------------------------------------------------------- tests against history
def forward(prices, i, h):
    j = i + h
    if j >= len(prices) or not _num(prices[i]) or not _num(prices[j]) or prices[i] <= 0:
        return None
    return prices[j] / prices[i] - 1


def max_drop(prices, i, h=13):
    if i + h >= len(prices) or not _num(prices[i]):
        return None
    w = [x for x in prices[i + 1:i + h + 1] if _num(x)]
    return min(w) / prices[i] - 1 if w else None


def episodes(active_idx, gap=EPISODE_GAP):
    """[[first, last], ...] runs of active weeks; a run ends after `gap` quiet weeks."""
    out = []
    for i in active_idx:
        if out and i - out[-1][1] <= gap:
            out[-1][1] = i
        else:
            out.append([i, i])
    return out


def horizon_stats(prices, idx):
    out = {}
    for h in HORIZONS:
        f = [forward(prices, i, h) for i in idx]
        f = [x for x in f if _num(x)]
        out["w%d" % h] = {"n": len(f), "avg": r2(mean(f) * 100 if f else None), "med": r2(median(f) * 100 if f else None),
                          "up": r2(100.0 * sum(1 for x in f if x > 0) / len(f), 0) if f else None}
    d = [max_drop(prices, i) for i in idx]
    d = [x for x in d if _num(x)]
    out["drop13"] = {"avg": r2(mean(d) * 100 if d else None), "odds10": r2(100.0 * sum(1 for x in d if x <= -0.10) / len(d), 0) if d else None}
    return out


def backtest(weeks, flags, prices_by_asset, first_year=FIRST_TEST_YEAR, split_year=2011):
    """flags: per week {read: strength}. prices_by_asset: {asset label: [weekly closes]} with "S&P 500" first.
    Returns {"baseline": {...}, "reads": {id: {...}}}."""
    spx = prices_by_asset.get("S&P 500") or []
    start = next((i for i, w in enumerate(weeks) if w.year >= first_year), len(weeks))
    judged = {rid: [i for i in range(start, len(weeks)) if rid in flags[i]] for rid in READ_IDS}
    base_idx = [i for i in range(start, len(weeks)) if _num(spx[i] if i < len(spx) else None)]
    res = {"baseline": {"weeks": len(base_idx), "from": weeks[base_idx[0]].isoformat() if base_idx else None,
                        "S&P 500": horizon_stats(spx, base_idx)}, "reads": {}}
    for rid in READ_IDS:
        idx = [i for i in judged[rid] if flags[i].get(rid) is not None]
        ep = episodes(idx)
        starts = [a for a, _ in ep]
        entry = {"weeks": len(idx), "judged_weeks": len(judged[rid]), "episodes": len(ep),
                 "share": r2(100.0 * len(idx) / len(judged[rid]), 1) if judged[rid] else None,
                 "first_judged": weeks[judged[rid][0]].isoformat() if judged[rid] else None,
                 "assets": {}, "starts": {}, "halves": {}, "recent": []}
        for label, pr in prices_by_asset.items():
            st = horizon_stats(pr, idx)
            if st["w13"]["n"] or label == "S&P 500":
                entry["assets"][label] = st
        entry["starts"] = horizon_stats(spx, starts)
        for name, lo, hi in (("before", 0, split_year), ("after", split_year, 9999)):
            sub = [i for i in idx if lo <= weeks[i].year < hi]
            f = [forward(spx, i, 13) for i in sub]
            f = [x for x in f if _num(x)]
            entry["halves"][name] = {"years": "%d-%d" % (max(first_year, weeks[sub[0]].year) if sub else lo, weeks[sub[-1]].year if sub else hi),
                                     "n": len(f), "avg13": r2(mean(f) * 100 if f else None),
                                     "up13": r2(100.0 * sum(1 for x in f if x > 0) / len(f), 0) if f else None}
        for a, b in ep[-8:]:
            entry["recent"].append({"from": weeks[a].isoformat(), "to": weeks[b].isoformat(), "weeks": b - a + 1,
                                    "spx13": r2((forward(spx, a, 13) or 0) * 100) if _num(forward(spx, a, 13)) else None,
                                    "spx26": r2((forward(spx, a, 26) or 0) * 100) if _num(forward(spx, a, 26)) else None})
        entry["recent"].reverse()
        res["reads"][rid] = entry
    return res


def edge_verdict(entry, base):
    """How a read's S&P 500 13-week record compares with all weeks: tailwind / headwind / rougher / no edge / too few."""
    s = ((entry.get("assets") or {}).get("S&P 500") or {}).get("w13") or {}
    b = ((base.get("S&P 500") or {}).get("w13")) or {}
    if (entry.get("episodes") or 0) < 3 or not _num(s.get("avg")) or not _num(b.get("avg")):
        return "too few"
    gap = s["avg"] - b["avg"]
    upgap = (s.get("up") or 0) - (b.get("up") or 0)
    if gap >= 1.0 and upgap >= 0:
        return "tailwind"
    if gap <= -1.0 or upgap <= -10:
        return "headwind"
    d = ((entry.get("assets") or {}).get("S&P 500") or {}).get("drop13") or {}
    bd = (base.get("S&P 500") or {}).get("drop13") or {}
    if _num(d.get("odds10")) and _num(bd.get("odds10")) and d["odds10"] >= bd["odds10"] + 10:
        return "rougher"   # gains about as usual, but a 10% fall within 13 weeks came far more often
    return "no edge"


# --------------------------------------------------------------------------------------------- the weeks ahead
ANALOG_KEYS = ("mood", "trend", "dd", "ret4", "p_credit", "p_vix", "crowd", "p_mmf_growth13")
ANALOG_SCALE = {"mood": 25.0, "trend": 0.08, "dd": 0.10, "ret4": 0.05, "p_credit": 25.0, "p_vix": 25.0, "crowd": 25.0,
                "p_mmf_growth13": 25.0}


def analogs(p, weeks, prices, i_now, k=30, exclude_recent=52, spacing=4):
    """The k past weeks closest to this week (each indicator scaled to a typical move), at least `spacing` weeks apart,
    none in the last `exclude_recent` weeks; and what the S&P 500 did after them."""
    keys = [kk for kk in ANALOG_KEYS if kk in p and _num(p[kk][i_now])]
    if len(keys) < 4:
        return None
    cands = []
    for i in range(0, max(0, i_now - exclude_recent)):
        if weeks[i].year < FIRST_TEST_YEAR - 6 or forward(prices, i, 26) is None:
            continue
        if not all(_num(p[kk][i]) for kk in keys):
            continue
        dist = math.sqrt(sum(((p[kk][i] - p[kk][i_now]) / ANALOG_SCALE[kk]) ** 2 for kk in keys) / len(keys))
        cands.append((dist, i))
    cands.sort()
    picked = []
    for dist, i in cands:
        if all(abs(i - j) >= spacing for _, j in picked):
            picked.append((dist, i))
        if len(picked) >= k:
            break
    if len(picked) < 10:
        return None
    idx = [i for _, i in picked]
    st = horizon_stats(prices, idx)
    return {"keys": keys, "n": len(idx), "stats": st,
            "closest": [{"week": weeks[i].isoformat(), "distance": r2(d, 2), "mood": p["mood"][i],
                         "spx13": r2(forward(prices, i, 13) * 100), "spx26": r2(forward(prices, i, 26) * 100)}
                        for d, i in picked[:8]]}


def outlook(active, bt, ana):
    """One plain read of the weeks ahead from today's active reads and the closest past weeks."""
    base = bt["baseline"]["S&P 500"]["w13"]
    votes = []
    for rid in active:
        e = bt["reads"].get(rid) or {}
        s = ((e.get("assets") or {}).get("S&P 500") or {}).get("w13") or {}
        if (e.get("episodes") or 0) >= 3 and _num(s.get("avg")):
            votes.append(s["avg"] - base["avg"])
    a13 = ((ana or {}).get("stats") or {}).get("w13") or {}
    if _num(a13.get("avg")):
        votes.append(a13["avg"] - base["avg"])
    lean = mean(votes)
    drop = (((ana or {}).get("stats") or {}).get("drop13") or {}).get("odds10")
    base_drop = bt["baseline"]["S&P 500"]["drop13"].get("odds10")
    if lean is None:
        verdict = "NOT ENOUGH HISTORY"
    elif lean >= 1.5:
        verdict = "TAILWIND"
    elif lean <= -1.5 or (_num(drop) and _num(base_drop) and drop >= base_drop + 15):
        verdict = "HEADWIND"
    else:
        verdict = "NO CLEAR EDGE"
    return {"verdict": verdict, "lean_pct": r2(lean), "baseline13": base.get("avg"), "baseline_up13": base.get("up"),
            "analog13": a13.get("avg"), "analog_up13": a13.get("up"), "drop_odds": drop, "base_drop_odds": base_drop}


# --------------------------------------------------------------------------------------------- heat maps
def month_grid(weeks, values, first_year=FIRST_TEST_YEAR):
    """{"years": [{"y": 1996, "m": [12 monthly means or None], "avg": .., "yoy": change of avg}]} - years by months."""
    by = {}
    for w, v in zip(weeks, values):
        if w.year < first_year or not _num(v):
            continue
        by.setdefault(w.year, {}).setdefault(w.month, []).append(v)
    out = []
    prev = None
    for y in sorted(by):
        m = [r2(mean(by[y].get(mm, [])), 1) if by[y].get(mm) else None for mm in range(1, 13)]
        avg = r2(mean([x for x in m if _num(x)]), 1)
        out.append({"y": y, "m": m, "avg": avg, "yoy": r2(avg - prev, 1) if _num(avg) and _num(prev) else None})
        prev = avg
    return out


def read_strip(weeks, flags, n=156):
    """The last n weeks: for each read, the strength each week (None when off)."""
    lo = max(0, len(weeks) - n)
    return {"weeks": [w.isoformat() for w in weeks[lo:]],
            "reads": {rid: [flags[i].get(rid) for i in range(lo, len(weeks))] for rid in READ_IDS}}


def read_years(weeks, flags, first_year=FIRST_TEST_YEAR):
    """Weeks each read was on, year by year, as a share of the year's judged weeks (a years-by-reads heat map)."""
    out = []
    for y in sorted({w.year for w in weeks if w.year >= first_year}):
        idx = [i for i, w in enumerate(weeks) if w.year == y]
        row = {"y": y}
        for rid in READ_IDS:
            judged = [i for i in idx if rid in flags[i]]
            on = [i for i in judged if flags[i].get(rid) is not None]
            row[rid] = r2(100.0 * len(on) / len(judged), 0) if judged else None
        out.append(row)
    return out


def gauges_now(p, i):
    """Today's parts of the fear gauge: value, five-year percentile and what high means."""
    fmt = {"vix": 1, "vix_ratio": 2, "credit": 2, "credit_chg13": 2, "nfci": 2, "ret4": 4, "dd": 4, "mmf_growth13": 4}
    out = []
    for k, (label, high_is_fear) in FEAR_PARTS.items():
        v = p[k][i]
        q = p["p_" + k][i]
        if not _num(v):
            continue
        val = v * 100 if k in ("ret4", "dd", "mmf_growth13") else v
        out.append({"id": k, "label": label, "value": r2(val, 2 if k not in ("vix",) else 1), "pct": q,
                    "fear": r2(q if high_is_fear else 100 - q, 0) if _num(q) else None,
                    "unit": "%" if k in ("ret4", "dd", "mmf_growth13") else ""})
    return out
