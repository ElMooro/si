"""lab: the same lessons read across every stock at once: what the crowd of charts says about the S&P 500. Directions fixed before looking."""
import json, sys, os
import numpy as np, lab_tape as T, lab_rules as R
from lab_tape import rmean, rmax, rmin, lag
DIR = {"leaders_break": ("danger", "last quarter's strongest stocks now more than 15 percent under their high"), "breakouts_fail": ("danger", "breakouts of the last two months back under where they started"), "abnormal_drop": ("danger", "uptrends that just had their biggest one-day drop on heavy volume"),
       "selling_days": ("danger", "stocks whose volume goes to down days"), "buying_days": ("chance", "stocks whose volume goes to up days"), "fresh_highs": ("chance", "first new one-year highs after half a year without"), "fast_runs": ("chance", "stocks in a fast run to a new high"), "fast_runs_top": ("danger", "the same runs read as a blow-off"),
       "panic": ("chance", "stocks with a panic day at their lows this month"), "downtrends": ("danger", "uptrends that turned to lower highs and lower lows"), "turning_up": ("chance", "beaten stocks with higher highs and higher lows"), "breakouts": ("chance", "stocks breaking out of a base near their high"), "idle": ("danger", "breakouts that went nowhere in ten days"), "churn": ("danger", "stocks near their high with heavy volume and no progress")}
def one(a):
    k, nd, infl = a; num = {x: np.zeros(nd) for x in DIR if x != "fast_runs_top"}; den = {x: np.zeros(nd) for x in num}
    for t, g, P, se in T.load((k[0], k[1], ("stock",))):
        B = T.base(P); n = len(B["c"])
        if n < 300: continue
        day = np.arange(g, g + n); ok = (np.arange(n) >= 260) & (B["adv"] >= infl[day]) & ~B["bad"] & (P["d"] > 0); Z = R.rules(B); c, v = B["c"], B["v"]; hi = rmax(B["h"], 252); off = c / hi
        def add(x, yes, of):
            q = ok & of; den[x][day[q]] += 1; num[x][day[q & yes]] += 1
        recent = lambda ids, m: rmax(np.bincount(np.asarray(ids, int), minlength=n).astype(float)[:n], m) > 0
        true = np.ones(n, bool); up = c > lag(c, 1); uv = rmean(np.where(up, v, 0), 40) / rmean(v, 40)
        lead = (lag(off, 63) >= .95) & (lag(c, 63) / lag(c, 315) >= 1.3); add("leaders_break", off < .85, lead)
        ma50, ma200 = rmean(c, 50), rmean(c, 200); tr = lag(((c > ma50) & (ma50 > ma200)).astype(float), 21) > 0
        add("abnormal_drop", recent(Z["worst_day_loud"], 21), tr); add("downtrends", recent(Z["lower_high_low"], 21), tr); add("selling_days", uv <= .42, true); add("buying_days", uv >= .6, true)
        add("fresh_highs", recent(Z["new_high_first"], 21), true); add("fast_runs", recent(Z["climax_run"], 21), true); add("panic", recent(Z["panic_day"], 21), true); add("turning_up", recent(Z["higher_high_low"], 21), off < .8); add("breakouts", recent(Z["pivot40"], 21), true); add("churn", recent(Z["churn_high40"], 21), off > .85)
        for i in np.asarray(Z["pivot40"], int):
            j = np.arange(i + 5, min(i + 42, n)); j = j[ok[j]]
            den["breakouts_fail"][g + j] += 1; num["breakouts_fail"][g + j] += c[j] < c[i] * .97; num["idle"][g + j[j >= i + 10]] += abs(c[min(i + 10, n - 1)] / c[i] - 1) < .02; den["idle"][g + j[j >= i + 10]] += 1
    return num, den
def go():
    import multiprocessing as mp, trial as TR, lab_stage as LS, datetime as dt
    M = T.meta(); days = M["days"]; nd = len(days); infl = T.floor_by_day(days)
    with mp.Pool(4) as p: res = p.map(one, [(("sep", k), nd, infl) for k in range(16)], chunksize=1)
    S = LS.spy(); px = np.full(nd, np.nan); px[S["g"]:S["g"] + len(S["a"])] = S["a"]; D = np.array([dt.date.fromisoformat(d).toordinal() for d in days]); out = {}
    for x, (kind, _) in DIR.items():
        y = "fast_runs" if x == "fast_runs_top" else x; a, b = sum(r[0][y] for r in res), sum(r[1][y] for r in res); v = np.where(b >= 30, a / np.maximum(b, 1) * 100, np.nan); v = rmean(np.where(np.isfinite(v), v, np.nan), 5) if x not in ("x",) else v
        z = np.full(nd, np.nan); i0 = int(np.nonzero(np.isfinite(v) & (b >= 30))[0][0]) + 5; seen = []
        import bisect
        for i in range(i0, nd):                                                              # its place in its own past, known on the day
            bisect.insort(seen, v[i])
            if len(seen) >= 252: z[i] = bisect.bisect_left(seen, v[i]) / len(seen) * 100
        cl = [{"of": "spx", "what": "fall5", "n": 63, "dir": 1}, {"of": "spx", "what": "fall10", "n": 126, "dir": 1}] if kind == "danger" else [{"of": "spx", "what": "up", "n": 126, "dir": 1}, {"of": "spx", "what": "up", "n": 252, "dir": 1}]
        E = []
        for c in cl:
            r = TR.judge(z, px, D, c, dt.date(2011, 1, 1).toordinal(), dt.date(1996, 1, 1).toordinal()); E.append([TR.verdict(r, .002), r])
        out[x] = {"tests": E, "now": [round(float(v[-1]), 1), round(float(z[-1]))]}
    return json.dumps(out)
