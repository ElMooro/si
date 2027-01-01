"""lab: the videos' rules about the group and the sister stock (174 of them): group first, then its strongest stock, never the laggard; a sister confirms; a group that breaks takes the stock along"""
import json
import numpy as np, lab_tape as T, lab_rules as R, lab_stage as S
from lab_tape import rmean, rmax, lag
NAMES = {"fresh": "new_high_first", "run": "climax_run", "rest": "pull_quiet", "worst": "worst_day_loud", "base": "base_break40", "pivot": "pivot40"}
EDGE = np.array([-.6, -.45, -.35, -.27, -.2, -.14, -.09, -.05, -.02, .01, .04, .07, .1, .14, .18, .23, .29, .36, .45, .6, .8, 1.1, 1.6])
def some(B):
    Z = R.rules(B); Z = {k: Z[v] for k, v in NAMES.items()}; c = B["c"]; m50, m200 = rmean(c, 50), rmean(c, 200)
    Z["_h"] = np.nonzero(c >= rmax(B["h"], 63) * .98)[0]; Z["_l"] = np.nonzero(c <= -rmax(-B["l"], 63) * 1.02)[0]; Z["_u"] = np.nonzero((c > m50) & (m50 > m200))[0]; Z["_y"] = np.nonzero(c >= rmax(B["h"], 252) * .995)[0]
    r = np.searchsorted(EDGE, np.nan_to_num(c / lag(c, 126) - 1))
    for q in range(len(EDGE) + 1): Z["_r%d" % q] = np.nonzero(r == q)[0]
    return Z
def go():
    F = T.frame(); tk = json.loads(T.raw("sharadar-bank/tickers.json.gz")); C = {n: i for i, n in enumerate(tk["columns"])}
    ind = {r[C["ticker"]]: r[C["industry"]] for r in tk["rows"] if r[C["table"]] == "SEP"}; names = [n[0] for n in F["names"]]; lab = sorted({ind.get(n) or "-" for n in names}); ii = np.array([lab.index(ind.get(n) or "-") for n in names]); dash = lab.index("-") if "-" in lab else -1
    Z = T.fire(F, some); D, nd, K = F["D"], F["nd"], len(lab); g = ii[F["N"]]; key = D.astype(np.int64) * K + g; tot = np.bincount(key, minlength=nd * K); n1 = np.maximum(tot[key] - 1, 1); ok = (tot[key] >= 6) & (g != dash); cnt = np.maximum(np.bincount(D, minlength=nd), 1)
    def rest_of(x): return (np.bincount(key, x, nd * K)[key] - x) / n1                         # the group without the stock itself
    def flag(k): x = np.zeros(len(D), np.float32); x[Z[k]] = 1; return x
    H, L, U, Y = (flag(k) for k in ("_h", "_l", "_u", "_y")); gh, gl, gu, gy = (rest_of(x) for x in (H, L, U, Y)); day = lambda x: (np.bincount(D, x, nd) / cnt)[D]; rel = gh - day(H)
    b = np.zeros(len(D), np.float32)
    for q in range(len(EDGE) + 1): b[Z["_r%d" % q]] = q
    gb = rest_of(b); own = b - gb
    def rank(x):
        o = np.lexsort((x, D)); d = D[o]; st = np.searchsorted(d, d, "left"); c = np.searchsorted(d, d, "right") - st; r = np.empty(len(x), np.float32); r[o] = (np.arange(len(x)) - st) / c; return r
    G, O = rank(gb), rank(own)
    sp = S.spy(); a = np.full(nd, np.nan); a[sp["g"]:sp["g"] + len(sp["a"])] = sp["a"]; up = (a > rmean(a, 200))[D]
    def recent(k, n):                                                                            # how many others of the group showed it in the last n sessions
        t = np.zeros(nd * K); np.add.at(t, key[Z[k]], 1); t = t.reshape(nd, K); c = np.cumsum(np.vstack([np.zeros((1, K)), t]), 0); i = np.arange(nd); w = c[i + 1] - c[np.maximum(i + 1 - n, 0)]; return w.reshape(-1)[key]
    sis = {k: recent(k, 15) for k in ("fresh", "run", "pivot")}; out = {}
    def put(nm, rows, m):
        q = rows[m[rows] & ok[rows]]
        if len(q) > 200: out[nm] = T.judge(F, q)
    for k in ("fresh", "run", "rest", "pivot", "base"):
        r = Z[k]
        for nm, m in (("up", up), ("up|group at highs", up & (rel >= .15)), ("up|group trend up", up & (gu >= .6)), ("up|group lags", up & (rel <= -.05)), ("up|group strongest fifth", up & (G >= .8)), ("up|group weakest two fifths", up & (G < .4)), ("up|leads its group", up & (O >= .7)), ("up|strong group and leads", up & (G >= .7) & (O >= .6)), ("down|group at highs", ~up & (rel >= .15))): put(k + "|" + nm, r, m)
        if k in sis: put(k + "|up|two sisters too", r, up & (sis[k] >= 3)); put(k + "|up|alone in its group", r, up & (sis[k] <= 1))
    mo = np.nonzero(D % 21 == 0)[0]; T_ = np.ones(len(D), bool)
    for nm, m in (("leader of a strong group", (G >= .8) & (O >= .7)), ("laggard of a strong group", (G >= .8) & (O <= .3)), ("leader of a weak group", (G <= .2) & (O >= .7)), ("laggard of a weak group", (G <= .2) & (O <= .3)), ("strong group", G >= .8), ("weak group", G <= .2), ("uptrend while the group breaks", (U > 0) & (gl >= .25)), ("new high, group nowhere near", (Y > 0) & (gh <= .1)), ("new high with its group", (Y > 0) & (gh >= .5)), ("strong sell-off in a strong group", (L > 0) & (rel >= .15))):
        put("state|" + nm, mo, m); put("state|" + nm + "|up", mo, m & up); put("state|" + nm + "|down", mo, m & ~up)
    return json.dumps(out)
