"""lab: one frame for testing chart rules on every well traded US stock since 1998, the ones that are gone included.
A rule is a list of sessions on which it fired, known at that close; bought at the next open. What followed is held against the stocks of
the same day with the same swings and the same 12-month rise (15 groups), so a rule gets nothing for just picking wild or strong names."""
import io, json, math, multiprocessing as mp, os, sys, time
import numpy as np
H = os.path.dirname(os.path.abspath(__file__)); R = os.path.dirname(os.path.dirname(H))
sys.path[:0] = [R + "/scripts/explosive", R + "/aws/lambdas/justhodl-explosive/source", R + "/aws/shared"]
ROOT = "khalid-tape-bank/v1/"
HZ = (21, 63, 126)
def raw(k):
    p = "/tmp/labc/" + k.replace("/", "_")
    if os.path.exists(p): return open(p, "rb").read()
    import bank; b = bank.raw(k); os.makedirs("/tmp/labc", exist_ok=True); q = p + str(os.getpid()); open(q, "wb").write(b); os.replace(q, p); return b
def meta():
    return json.loads(raw(ROOT + "meta.json"))
def who():
    import xp_build as B
    return B.universe(json.loads(raw("sharadar-bank/tickers.json.gz")), json.loads(raw(B.ETFS_KEY)))
def load(arg):
    kind, k, kinds = arg
    z = np.load(io.BytesIO(raw(ROOT + "px-%s-%02d.npz" % (kind, k))))
    inf, out = who(), []
    at = np.concatenate([[0], np.cumsum(z["n"])])
    Z = {q: z[q] for q in "ocadhl"}
    for j, t in enumerate(z["names"]):
        w = inf.get((kind, str(t)))
        if not w or w["k"] not in kinds: continue
        s, e = at[j], at[j + 1]
        out.append((str(t), int(z["i0"][j]), {q: Z[q][s:e].astype(np.float64) for q in "ocadhl"}, w.get("se")))
    return out
def rmean(x, n):
    c = np.cumsum(np.insert(np.nan_to_num(x), 0, 0.0)); o = np.full(len(x), np.nan); o[n - 1:] = (c[n:] - c[:-n]) / n; return o
def rmax(x, n):
    from numpy.lib.stride_tricks import sliding_window_view as W
    o = np.full(len(x), np.nan)
    if len(x) >= n: o[n - 1:] = W(x, n).max(1)
    return o
def rmin(x, n): return -rmax(-x, n)
def rstd(x, n):
    m, q = rmean(x, n), rmean(x * x, n); return np.sqrt(np.maximum(q - m * m, 0))
def lag(x, n):
    o = np.full(len(x), np.nan)
    if n < len(x): o[n:] = x[:-n]
    return o
def fix(P):
    """a one-day jump that turns back the next day, or over 400 percent, is a fault of the data: such a name's rows around it don't count"""
    a = P["a"]; r = np.zeros(len(a)); r[1:] = a[1:] / a[:-1] - 1
    bad = np.zeros(len(a), bool)
    for i in np.nonzero(np.abs(r) > .6)[0]:
        if r[i] > 4 or (i + 1 < len(a) and abs((1 + r[i]) * (1 + r[i + 1]) - 1) < .1): bad[max(0, i - 5):i + 6] = True
    return bad
def base(P):
    """what every rule needs; d = dollars, v = shares"""
    a, c = P["a"], P["c"]; n = len(a)
    f = a / c
    B = {"o": P["o"] * f, "h": P["h"] * f, "l": P["l"] * f, "c": a, "d": P["d"], "v": P["d"] / c, "raw": c}
    r = np.zeros(n); r[1:] = np.log(a[1:] / a[:-1]); B["r"] = r
    B["adv"] = rmean(P["d"], 63); B["vol"] = rstd(r, 63); B["mom"] = lag(a, 21) / lag(a, 252) - 1
    B["bad"] = fix(P)
    return B
def forward(B, h):
    """from the next open to the close h sessions on; a name that stops trading ends at its last price; not over yet = nan"""
    n = len(B["c"]); o = np.full(n, np.nan); i = np.arange(n - 1)
    o[:n - 1] = B["c"][np.minimum(i + h, n - 1)] / B["o"][1:] - 1
    return o
def prep(args):
    """pass 1: day, swings, momentum and what followed, for every name and day that counts"""
    arg, nd, infl = args
    out = []
    for t, g, P, se in load(arg):
        B = base(P); n = len(B["c"])
        if n < 300: continue
        day = np.arange(g, g + n)
        ok = (np.arange(n) >= 252) & (B["adv"] >= infl[day]) & ~B["bad"] & np.isfinite(B["mom"]) & (B["vol"] > .003) & (P["d"] > 0)
        F = []
        for h in HZ:
            f = forward(B, h); f[day + h >= nd] = np.nan; F.append(f)
        up = rmax(B["c"][::-1], 126)[::-1]; lo = rmin(B["c"][::-1], 63)[::-1]           # best close within 126, worst within 63 sessions
        nxt = np.append(B["o"][1:], np.nan)
        big = np.where(np.isfinite(up), (np.append(up[1:], np.nan) / nxt - 1 >= .5), np.nan); big[day + 127 >= nd] = np.nan
        fall = np.where(np.isfinite(lo), (np.append(lo[1:], np.nan) / nxt - 1 <= -.2), np.nan); fall[day + 64 >= nd] = np.nan
        ix = np.nonzero(ok)[0]
        out.append((t, g, ix.astype(np.int32), B["vol"][ix].astype(np.float32), B["mom"][ix].astype(np.float32), np.stack(F + [big, fall])[:, ix].astype(np.float32), se))
    return arg, out
def floor_by_day(days, usd=5e6):
    """five million dollars a day in today's money, less in the past as trading was smaller"""
    return np.array([usd * 1.06 ** (int(d[:4]) - 2026) for d in days])
def frame(kinds=("stock",), kind="sep", shards=None):
    t0 = time.time(); M = meta(); days = M["days"]; nd = len(days)
    K = [(kind, k, kinds) for k in range(M["shards"][kind])][:shards]
    with mp.Pool(4) as p: res = p.map(prep, [(k, nd, floor_by_day(days)) for k in K], chunksize=1)
    names, D, N, IX, VO, MO, FW = [], [], [], [], [], [], []
    for _, rows in res:
        for t, g, ix, vo, mo, f, se in rows:
            j = len(names); names.append((t, g, se))
            D.append(ix + g); N.append(np.full(len(ix), j, np.int32)); IX.append(ix); VO.append(vo); MO.append(mo); FW.append(f)
    D, N, IX, VO, MO = (np.concatenate(x) for x in (D, N, IX, VO, MO)); FW = np.concatenate(FW, 1)
    def rank(x):                                                                     # share of the day's stocks below
        o = np.lexsort((x, D)); d = D[o]; st = np.searchsorted(d, d, "left"); cnt = np.searchsorted(d, d, "right") - st
        r = np.empty(len(x), np.float32); r[o] = (np.arange(len(x)) - st) / cnt; return r
    cell = (np.minimum(rank(VO) * 5, 4).astype(int) * 3 + np.minimum(rank(MO) * 3, 2).astype(int)).astype(np.int8)
    key = D.astype(np.int64) * 15 + cell
    EX = np.empty_like(FW); BASE = []
    for q in range(len(FW)):
        y = FW[q]; g = np.isfinite(y)
        y = np.clip(y, -1, 3) if q < 3 else y                                         # one name that rose tenfold may not carry a group
        s = np.bincount(key[g], y[g], nd * 15); c = np.bincount(key[g], minlength=nd * 15)
        EX[q] = y - (s / np.maximum(c, 1))[key]
        BASE.append(float(y[g].mean()))
    print("stocks", len(names), "stock days", len(D), "days", nd, "seconds", round(time.time() - t0), flush=True)
    return {"days": days, "names": names, "D": D, "N": N, "IX": IX, "FW": FW, "EX": EX, "base": BASE, "cell": cell, "K": K, "nd": nd}
_fn = None
def _run(a):
    arg, fn, kw = a
    out = []
    for t, g, P, se in load(arg):
        B = base(P)
        if len(B["c"]) < 300: continue
        try: out.append((t, fn(B, **kw)))
        except Exception as ex:
            out.append((t, {"_error": np.array([0]), "_why": type(ex).__name__ + " %d" % ex.__traceback__.tb_next.tb_lineno if ex.__traceback__.tb_next else ""}))
    return arg, out
def fire(F, fn, **kw):
    """fn(B) -> {rule: sessions it fired on}; -> {rule: rows of the frame}"""
    t0 = time.time()
    with mp.Pool(4) as p: res = p.map(_run, [(k, fn, kw) for k in F["K"]], chunksize=1)
    st = np.concatenate([[0], np.cumsum(np.bincount(F["N"], minlength=len(F["names"])))])
    j, Z, err = 0, {}, {}
    for _, rows in res:
        for t, S in rows:
            while F["names"][j][0] != t: j += 1
            ix = F["IX"][st[j]:st[j + 1]]
            if "_why" in S: err[S["_why"]] = err.get(S["_why"], 0) + 1; continue
            for k, v in S.items():
                v = np.asarray(v, int); q = np.searchsorted(ix, v); ok = q < len(ix); ok[ok] = ix[q[ok]] == v[ok]
                Z.setdefault(k, []).append(st[j] + q[ok])
            j += 1
    if err: print("errors", err)
    print("rules", len(Z), "seconds", round(time.time() - t0), flush=True)
    return {k: np.unique(np.concatenate(v)) for k, v in Z.items()}
def judge(F, rows, cut="2011-01-01"):
    """for each of the two halves: how many, by month the edge over the group, its t (Newey-West over the months that overlap), share of firings above
    the group; the chance of a 50 percent rise within half a year and of a 20 percent fall within a quarter, each against the group"""
    days = F["days"]; mon = np.array([int(d[:4]) * 12 + int(d[5:7]) for d in days])[F["D"][rows]]
    late = F["D"][rows] >= next(i for i, d in enumerate(days) if d >= cut)
    out = []
    for half in (~late, late):
        z = {"n": int(half.sum())}
        for q, nm in enumerate(("m1", "m3", "m6", "big", "fall")):
            x = F["EX"][q][rows][half]; m = mon[half]; g = np.isfinite(x)
            if g.sum() < 30: z[nm] = None; continue
            x, m = x[g], m[g]; u, inv = np.unique(m, return_inverse=True)
            w = np.bincount(inv); y = np.bincount(inv, x) / w; wt = np.minimum(w, 20.0); mu = float((y * wt).sum() / wt.sum())
            e = (y - mu) * wt; L = {0: 1, 1: 3, 2: 6, 3: 6, 4: 3}[q]; full = np.zeros(u[-1] - u[0] + 1); full[u - u[0]] = e
            s2 = (full ** 2).sum() + 2 * sum((1 - k / (L + 1)) * (full[k:] * full[:-k]).sum() for k in range(1, L + 1) if k < len(full))
            t = mu / (math.sqrt(max(s2, 1e-12)) / wt.sum())
            z[nm] = [round(mu * 100, 2), round(t, 1)] + ([round(float((x > 0).mean()) * 100, 1)] if q < 3 else [round(float(F["FW"][q][rows][half][g].mean()) * 100, 1)])
        out.append(z)
    return out
