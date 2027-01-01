"""lab: many small signs weighed together (what the videos call evidence in layers), fitted on 1998-2010 and judged once on 2011 on.
start: a rise of half or more within six months without a fall of 15 percent first. end: of names in an uptrend, a fall of a fifth within three months."""
import json, sys
import numpy as np, lab_tape as T
from lab_tape import rmean, rmax, rmin, rstd, lag
NAMES = ["near_high", "since_high", "depth", "run15", "ret21", "ret63", "mom12", "vol5", "vol20", "upvol40", "tight", "width40", "ext50", "ma_gap", "slope200", "rs63", "rs_lead", "worst10", "best10", "clv10", "size", "up_from_low", "above200_share", "lows_rise", "highs_rise", "gap_days", "swing"]
SPY = {}
def spy():
    if not SPY:
        import zlib
        z = np.load(T.io.BytesIO(T.raw(T.ROOT + "px-sfp-%02d.npz" % (zlib.crc32(b"SPY") % 8)))); at = np.concatenate([[0], np.cumsum(z["n"])]); j = list(z["names"]).index("SPY")
        SPY["g"] = int(z["i0"][j]); SPY["a"] = z["a"][at[j]:at[j + 1]].astype(float)
    return SPY
def feats(B, g=None):
    o, h, l, c, v, r, vol = (B[k] for k in ("o", "h", "l", "c", "v", "r", "vol")); n = len(c)
    hi, lo = rmax(h, 252), rmin(l, 252); ma50, ma200 = rmean(c, 50), rmean(c, 200); tr = np.maximum(h, lag(c, 1)) - np.minimum(l, lag(c, 1)); s = vol * np.sqrt(21)
    at = np.arange(n); nh = np.where(h >= np.where(np.isfinite(hi), hi, np.inf), at, -1); prev = lag(np.maximum.accumulate(nh).astype(float), 6)     # the last high before this week
    up = c > lag(c, 1); V50 = lag(rmean(v, 50), 5)
    z = {"near_high": (c / hi - 1) / s, "since_high": np.where(prev >= 0, at - prev, 999), "depth": (rmin(l, 126) / hi - 1) / s, "run15": (c / lag(c, 15) - 1) / (vol * np.sqrt(15)), "ret21": (c / lag(c, 21) - 1) / s, "ret63": (c / lag(c, 63) - 1) / (vol * np.sqrt(63)), "mom12": B["mom"] / (vol * np.sqrt(231)),
         "vol5": rmean(v, 5) / V50, "vol20": rmean(v, 20) / lag(rmean(v, 60), 20), "upvol40": rmean(np.where(up, v, 0), 40) / rmean(v, 40), "tight": rmean(tr, 10) / rmean(tr, 60), "width40": (rmax(h, 40) / rmin(l, 40) - 1) / (vol * np.sqrt(40)), "ext50": (c / ma50 - 1) / s, "ma_gap": (ma50 / ma200 - 1) / s, "slope200": (ma200 / lag(ma200, 21) - 1) / s,
         "worst10": rmin(r, 10) / vol, "best10": rmax(r, 10) / vol, "clv10": rmean((c - l) / np.maximum(h - l, 1e-9), 10), "up_from_low": (c / lo - 1) / (vol * np.sqrt(252)), "above200_share": rmean((c > ma200).astype(float), 120), "lows_rise": (rmin(l, 20) / lag(rmin(l, 20), 20) - 1) / s, "highs_rise": (rmax(h, 20) / lag(rmax(h, 20), 20) - 1) / s,
         "gap_days": rmean((np.abs(r) > 2.5 * vol).astype(float), 40), "swing": vol, "size": B["adv"]}
    if g is not None:
        S = spy(); a = np.full(n, np.nan); q = np.arange(g, g + n) - S["g"]; ok = (q >= 0) & (q < len(S["a"])); a[ok] = S["a"][q[ok]]; x = c / a
        z["rs63"] = (x / lag(x, 63) - 1) / (vol * np.sqrt(63)); z["rs_lead"] = (x / rmax(np.nan_to_num(x), 126) - c / rmax(c, 126)) / s
    else: z["rs63"] = z["ret63"]; z["rs_lead"] = np.zeros(n)
    return np.stack([z[k] for k in NAMES]).astype(np.float32)
def one(arg):
    k, nd, infl, kinds, step = arg
    X, Y = [], []
    for t, g, P, se in T.load((k[0], k[1], kinds)):
        B = T.base(P); n = len(B["c"])
        if n < 300: continue
        day = np.arange(g, g + n); ok = (np.arange(n) >= 260) & (B["adv"] >= infl[day]) & ~B["bad"] & np.isfinite(B["mom"]) & (B["vol"] > .003) & (P["d"] > 0) & (day % step == 0)
        ix = np.nonzero(ok)[0]
        if not len(ix): continue
        F = feats(B, g)[:, ix]; c, o = B["c"], B["o"]; E = []
        for i in ix:
            if i + 1 >= n: E.append((np.nan,) * 5); continue
            w = c[i + 1:i + 127] / o[i + 1] - 1; d = g + i
            su = B["vol"][i] * np.sqrt(126); lw = np.log1p(w); a_ = np.nonzero(lw >= 1.25 * su)[0]; z_ = np.nonzero(lw <= -.6 * su)[0]; clean = len(a_) > 0 and (not len(z_) or a_[0] < z_[0])
            b_ = np.nonzero(lw <= -1.0 * su)[0]; n_ = np.nonzero(lw >= .6 * su)[0]; fell = len(b_) > 0 and (not len(n_) or b_[0] < n_[0])
            f63 = w[:63]; E.append((np.nan if d + 127 >= nd else float(clean), np.nan if d + 127 >= nd else float(fell), np.nan if d + 64 >= nd else f63[-1], np.nan if d + 127 >= nd else w[-1], float(c[i] / B["l"][max(0, i - 251):i + 1].min() - 1 >= .3 and c[i] >= .85 * B["h"][max(0, i - 251):i + 1].max())))
        X.append(F); Y.append(np.column_stack([day[ix], np.array(E)]))
    return np.concatenate(X, 1), np.concatenate(Y)
def bins(x, q): return np.searchsorted(q, np.nan_to_num(x, nan=0.0), "right").astype(np.int8)
def table(Xb, nb):
    M = np.zeros((Xb.shape[1], sum(nb)), np.float32); a = 0
    for j, k in enumerate(nb): M[np.arange(len(M)), a + Xb[j].astype(int)] = 1; a += k
    return M
def fit(M, y, ridge=200.0, it=12):
    b = np.zeros(M.shape[1]); b0 = np.log(y.mean() / (1 - y.mean()))
    for _ in range(it):
        p = 1 / (1 + np.exp(-(b0 + M @ b))); w = p * (1 - p); A = (M * w[:, None].astype(np.float32)).T @ M + ridge * np.eye(len(b)); g = M.T @ (y - p) - ridge * b
        s = np.linalg.solve(A, g); b += s; b0 += float((y - 1 / (1 + np.exp(-(b0 + M @ b)))).sum() / w.sum())
        if np.abs(s).max() < 1e-4: break
    return b0, b
def auc(s, y):
    o = np.argsort(s); r = np.empty(len(s)); r[o] = np.arange(len(s)); n1 = y.sum(); return float((r[y > 0].sum() - n1 * (n1 - 1) / 2) / (n1 * (len(y) - n1)))
def report(s, sv, y, r3, r6, mon, volq, top=(.02, .05, .1)):
    """every month the names with the highest score against the month, and against names as wild"""
    out = {"auc": round(auc(s, y), 3), "auc_swing_only": round(auc(sv, y), 3), "auc_same_swing": round(float(np.mean([auc(s[volq == q], y[volq == q]) for q in range(5)])), 3), "base": round(float(y.mean()) * 100, 1)}
    o = np.lexsort((s, mon)); m = mon[o]; st = np.searchsorted(m, m, "left"); ct = np.searchsorted(m, m, "right") - st; rk = np.empty(len(s)); rk[o] = (np.arange(len(s)) - st + 1) / ct
    key = mon * 5 + volq; u, inv = np.unique(key, return_inverse=True); by = lambda x: (np.bincount(inv, x) / np.bincount(inv))[inv]
    ey, e3, e6 = y - by(y), np.clip(r3, -1, 3) - by(np.clip(r3, -1, 3)), np.clip(r6, -1, 3) - by(np.clip(r6, -1, 3))
    for a, g in [("top%d" % (t * 100), rk > 1 - t) for t in top] + [("low10", rk <= .1)]:
        mm = np.unique(mon[g], return_inverse=True)[1]; w = np.bincount(mm); t_ = []
        for e, L in ((ey, 5), (e3, 2), (e6, 5)):
            x = np.bincount(mm, e[g]) / w; z = x - x.mean(); v = (z ** 2).sum() + 2 * sum((1 - k / (L + 1)) * (z[k:] * z[:-k]).sum() for k in range(1, L + 1)); t_ += [round(float(x.mean()) * 100, 2), round(float(x.mean() / (np.sqrt(v) / len(x))), 1)]
        out[a] = {"n": int(g.sum()), "rate": round(float(y[g].mean()) * 100, 1), "over_same_swing": t_[:2], "m3": t_[2:4], "m6": t_[4:]}
    return out
def go(what="stock"):
    """targets in the stock's own swings: a rise of 1.25 usual half-year swings before a fall of 0.6, and for uptrends a fall of 1.0 before a rise of 0.6"""
    import multiprocessing as mp, time
    t0 = time.time(); M = T.meta(); days = M["days"]; nd = len(days); infl = T.floor_by_day(days)
    with mp.Pool(4) as p: res = p.map(one, [(("sep", k), nd, infl, ("stock",), 5) for k in range(16)], chunksize=1)
    X = np.concatenate([a for a, _ in res], 1); Y = np.concatenate([b for _, b in res]); del res
    day = Y[:, 0].astype(int); yr = np.array([int(d[:4]) for d in days])[day]; mon = np.array([int(d[:4]) * 12 + int(d[5:7]) for d in days])[day]
    o = np.lexsort((X[NAMES.index("size")], mon)); m = mon[o]; st = np.searchsorted(m, m, "left"); ct = np.searchsorted(m, m, "right") - st; z = np.empty(len(o), np.float32); z[o] = (np.arange(len(o)) - st) / ct; X[NAMES.index("size")] = z
    o = np.lexsort((X[NAMES.index("swing")], mon)); z = np.empty(len(o)); z[o] = (np.arange(len(o)) - st) / ct; volq = np.minimum(z * 5, 4).astype(int)
    print("rows", X.shape, "seconds", round(time.time() - t0), flush=True)
    out = {"names": NAMES}
    from sklearn.ensemble import HistGradientBoostingClassifier as HG
    for tg, col, pick in (("start", 1, np.ones(len(Y), bool)), ("end", 2, Y[:, 5] == 1)):
        y = Y[:, col]; g = np.isfinite(y) & np.isfinite(Y[:, 3]) & np.isfinite(Y[:, 4]) & pick; A = g & (day + 130 < next(i for i, d in enumerate(days) if d >= "2011")); L = g & (yr >= 2011)
        qs = [np.unique(np.nanquantile(X[j][A], [.1, .2, .3, .4, .5, .6, .7, .8, .9])) for j in range(len(NAMES))]
        Xb = np.stack([bins(X[j], qs[j]) for j in range(len(NAMES))]); nb = [len(q) + 1 for q in qs]; sw = NAMES.index("swing")
        b0, b = fit(table(Xb[:, A], nb), y[A]); ofs = np.concatenate([[0], np.cumsum(nb)])
        sc = b0 + sum(b[ofs[j]:ofs[j + 1]][Xb[j]] for j in range(len(NAMES))); sv = X[sw]
        out[tg] = {"b0": b0, "pts": {NAMES[j]: {"q": [float(x) for x in qs[j]], "b": [round(float(x), 3) for x in b[ofs[j]:ofs[j + 1]]]} for j in range(len(NAMES))}, "early": report(sc[A], sv[A], y[A], Y[A, 3], Y[A, 4], mon[A], volq[A]), "late": report(sc[L], sv[L], y[L], Y[L, 3], Y[L, 4], mon[L], volq[L])}
        p = 1 / (1 + np.exp(-sc[L])); ed = np.quantile(p, np.linspace(0, 1, 11)); out[tg]["calib"] = [[round(float(p[(p >= a) & (p <= z_)].mean()) * 100, 1), round(float(y[L][(p >= a) & (p <= z_)].mean()) * 100, 1)] for a, z_ in zip(ed[:-1], ed[1:])]
        hg = HG(max_iter=200, learning_rate=.06, min_samples_leaf=2000, l2_regularization=10).fit(X[:, A].T, y[A]); sg = hg.decision_function(X[:, L].T)
        out[tg]["boost_late"] = report(sg, sv[L], y[L], Y[L, 3], Y[L, 4], mon[L], volq[L]); print(tg, "done", round(time.time() - t0), flush=True)
    return json.dumps(out)
