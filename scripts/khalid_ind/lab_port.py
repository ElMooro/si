"""lab: the signs as money: every stock that showed the sign in the last 63 sessions, held in equal parts from the next open, 0.15 percent a trade; against the average stock and the S&P 500"""
import json
import numpy as np, lab_tape as T, lab_rules as R, lab_rules2 as R2, lab_stage as S
from lab_tape import rmean, rmax, rmin, lag
SG = ["fresh", "run", "heavyhigh", "rest", "left", "sinks", "worst", "turned", "spring", "halfback", "recvol"]
def signs(B, g, t):
    Z, Y = R.rules(B), R2.rules(B, g, t); n = len(B["c"]); sp = S.spy(); m = np.full(n, np.nan); q = np.arange(g, g + n) - sp["g"]; ok = (q >= 0) & (q < len(sp["a"])); m[ok] = sp["a"][q[ok]]; up = m > rmean(m, 200); dn = m <= rmean(m, 200)
    f = lambda k, w: np.asarray(k, int)[w[np.asarray(k, int)]] if len(k) else np.zeros(0, int)
    return {"fresh": f(Z["new_high_first"], up), "run": f(Z["climax_run"], up), "heavyhigh": f(Z["high_more_volume"], up), "rest": f(Z["pull_quiet"], up), "left": f(Y["at_lows_in_bull"], up), "sinks": f(Y["lower_low_than_market"], up), "worst": f(Z["worst_day_loud"], up), "turned": f(Z["lower_high_low"], dn), "spring": f(Z["spring100"], up), "halfback": f(Y["half_back_3days"], up), "recvol": f(Y["record_volume_close_high"], up)}
def one(a):
    k, nd, infl, big = a; H = 63; A = {s + z: np.zeros((2, nd)) for s in SG + ["all"] for z in ("", "_big")}; yr = {}
    for t, g, P, se in T.load((k[0], k[1], ("stock",))):
        B = T.base(P); n = len(B["c"])
        if n < 300: continue
        c, o = B["c"], B["o"]; r = np.zeros(n); r[1:] = c[1:] / c[:-1] - 1; ro = np.zeros(n); ro = c / o - 1; day = np.arange(g, g + n); elig = (np.arange(n) >= 260) & (B["adv"] >= infl[day]) & ~B["bad"]; r = np.clip(r, -.95, 1.5)
        el1 = np.append(False, elig[:-1]); bg = np.append(False, (B["adv"] >= big[day])[:-1])
        for z, w in (("", el1), ("_big", el1 & bg)): A["all" + z][0][day[w]] += r[w]; A["all" + z][1][day[w]] += 1
        for s, ix in signs(B, g, t).items():
            ix = ix[elig[ix]]
            for z, ok in (("", np.ones(n, bool)), ("_big", B["adv"] >= big[day])):
                hold = np.zeros(n, bool); ent = np.zeros(n, bool)
                for i in ix[ok[ix]]:
                    if i + 1 < n:
                        if not hold[i + 1]: ent[i + 1] = True
                        hold[i + 1:i + 1 + H] = True
                x = np.where(ent, ro - .0015, r); ex = hold & ~np.append(hold[1:], False); x = x - np.where(ex, .0015, 0)
                A[s + z][0][day[hold]] += x[hold]; A[s + z][1][day[hold]] += 1
    return A
def go():
    import multiprocessing as mp
    M = T.meta(); days = M["days"]; nd = len(days); infl = T.floor_by_day(days); big = T.floor_by_day(days, 5e7)
    with mp.Pool(4) as p: res = p.map(one, [(("sep", k), nd, infl, big) for k in range(16)], chunksize=1)
    sp = S.spy(); a = np.full(nd, np.nan); a[sp["g"]:sp["g"] + len(sp["a"])] = sp["a"]; rs = np.zeros(nd); rs[1:] = a[1:] / a[:-1] - 1; rs = np.nan_to_num(rs); yr = np.array([int(d[:4]) for d in days]); mo = np.array([int(d[:4]) * 12 + int(d[5:7]) for d in days]); out = {}
    def series(k):
        x = sum(r[k][0] for r in res); c = sum(r[k][1] for r in res); return np.where(c >= 5, x / np.maximum(c, 1), np.nan), c
    for z in ("", "_big"):
        al, _ = series("all" + z)
        for s in SG + ["all"]:
            x, c = series(s + z); cash = np.isnan(x); x = np.where(cash, 0, x); o = {}
            for nm, w in (("early", (yr >= 1999) & (yr < 2011)), ("late", yr >= 2011)):
                cg = lambda q: round(float((np.prod(1 + q[w]) ** (252 / w.sum()) - 1) * 100), 1); u = np.unique(mo[w]); mm = lambda q: np.array([np.prod(1 + q[mo == m]) - 1 for m in u]); wk = ~cash
                d = np.array([np.prod(1 + np.where(wk, x, 0)[mo == m]) - np.prod(1 + np.where(wk, al, 0)[mo == m]) for m in u]); ds = mm(x) - mm(rs); eq = np.cumprod(1 + x[w]); dd = float((eq / np.maximum.accumulate(eq) - 1).min())
                o[nm] = {"year": cg(x), "all": cg(np.nan_to_num(al)), "spx": cg(rs), "vs_all_year": round(float(d.mean() * 1200), 1), "t": round(float(d.mean() / d.std() * np.sqrt(len(d))), 1), "vs_spx_t": round(float(ds.mean() / ds.std() * np.sqrt(len(ds))), 1), "invested": round(float(wk[w].mean()) * 100), "held": round(float(c[w].mean())), "worst": round(dd * 100)}
            o["won_years"] = [int(sum(np.prod(1 + x[yr == y]) > np.prod(1 + np.where(cash, 0, np.nan_to_num(al))[yr == y]) for y in range(1999, 2027))), 28]
            out[s + z] = o
    return json.dumps(out)
