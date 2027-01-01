"""lab: his notes' ideas about breadth, leaders and capitulation read on EVERY US stock instead of the S&P 500's members. Eight readings, written before any was tested."""
import json, bisect, datetime as dt, multiprocessing as mp
import numpy as np, lab_tape as T
from lab_tape import rmean, rmax, lag
def one(a):
    k, nd, infl, ind, K = a; C = {x: np.zeros(nd) for x in ("n", "a200", "a50", "hi", "lo")}; gu, gn = np.zeros((nd, K), np.int32), np.zeros((nd, K), np.int32); tops = np.zeros((nd, 60), np.float32); tot = np.zeros(nd)
    for t, g, P, se in T.load((k[0], k[1], ("stock",))):
        B = T.base(P); n = len(B["c"])
        if n < 300: continue
        day = np.arange(g, g + n); ok = (np.arange(n) >= 260) & (B["adv"] >= infl[day]) & ~B["bad"] & (P["d"] > 0); c = B["c"]; d = day[ok]; up = c > rmean(c, 200)
        C["n"][d] += 1; C["a200"][d] += up[ok]; C["a50"][d] += (c > rmean(c, 50))[ok]; C["hi"][d] += (c >= rmax(c, 252))[ok]; C["lo"][d] += (c <= -rmax(-c, 252))[ok]
        j = ind.get(t, -1)
        if j >= 0: gn[d, j] += 1; gu[d, j] += up[ok]
        v = np.nan_to_num(B["adv"]) * ok; tot[day] += v; w = tops[day]; m = w.argmin(1); i = np.arange(n); b = v > w[i, m]; w[i[b], m[b]] = v[b]; tops[day] = w
    return C, gu, gn, tops, tot
def place(v):
    z, seen = np.full(len(v), np.nan), []
    for i, x in enumerate(v):
        if np.isfinite(x):
            bisect.insort(seen, x)
            if len(seen) >= 252: z[i] = bisect.bisect_left(seen, x) / len(seen) * 100
    return z
def go():
    import trial as TR, lab_stage as LS
    M = T.meta(); days = M["days"]; nd = len(days); infl = T.floor_by_day(days); tk = json.loads(T.raw("sharadar-bank/tickers.json.gz")); C = {n: i for i, n in enumerate(tk["columns"])}; R_ = {r[C["ticker"]]: r[C["industry"]] for r in tk["rows"] if r[C["table"]] == "SEP" and r[C["industry"]]}; lab = sorted(set(R_.values())); ind = {t: lab.index(v) for t, v in R_.items()}
    with mp.Pool(4) as p: res = p.map(one, [(("sep", k), nd, infl, ind, len(lab)) for k in range(M["shards"]["sep"])], chunksize=1)
    S = {x: sum(r[0][x] for r in res) for x in res[0][0]}; n = np.maximum(S["n"], 1); sh = {x: np.where(S["n"] >= 300, S[x] / n * 100, np.nan) for x in ("a200", "a50", "hi", "lo")}
    gu, gn = sum(r[1] for r in res), sum(r[2] for r in res); big = gn >= 5; weak = np.where(big.sum(1) >= 30, ((gu / np.maximum(gn, 1) < .5) & big).sum(1) / np.maximum(big.sum(1), 1) * 100, np.nan)
    tp = -np.sort(-np.concatenate([r[3] for r in res], 1), 1)[:, :50].sum(1); tot = sum(r[4] for r in res); crowd = np.where(S["n"] >= 300, tp / np.maximum(tot, 1) * 100, np.nan)
    sp = LS.spy(); px = np.full(nd, np.nan); px[sp["g"]:sp["g"] + len(sp["a"])] = sp["a"]; near = px / rmax(px, 252) * 100
    m10 = lambda x: rmean(x, 10); low = lambda x, k: -rmax(-x, k); A = {"thin": ("danger", [near, -(sh["a200"] - lag(sh["a200"], 63))]), "split": ("danger", [np.minimum(m10(sh["hi"]), m10(sh["lo"]))]), "lowsnear": ("danger", [near, m10(sh["lo"])]), "weakindustries": ("danger", [near, weak]), "fewnames": ("danger", [crowd - lag(crowd, 252)]),
         "washout": ("chance", [-rmean(sh["a50"], 5)]), "thrust": ("chance", [sh["a50"] - low(sh["a50"], 42)]), "lowsdry": ("chance", [rmax(rmean(sh["lo"], 5), 63) - rmean(sh["lo"], 5)])}
    D = np.array([dt.date.fromisoformat(d).toordinal() for d in days]); out = {}
    for k, (kind, parts) in A.items():
        z = np.min([place(p) for p in parts], 0)
        cl = [{"of": "spx", "what": "fall5", "n": 63, "dir": 1}, {"of": "spx", "what": "fall10", "n": 126, "dir": 1}] if kind == "danger" else [{"of": "spx", "what": "up", "n": 126, "dir": 1}, {"of": "spx", "what": "up", "n": 252, "dir": 1}]
        E = []
        for c in cl:
            r = TR.judge(z, px, D, c, dt.date(2011, 1, 1).toordinal(), dt.date(1996, 1, 1).toordinal()); E.append([TR.verdict(r, .002), r])
        out[k] = {"tests": E, "now": [round(float(p[-1]), 1) for p in parts] + [round(float(z[-1]))]}
    return json.dumps(out)
