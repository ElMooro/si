#!/usr/bin/env python3
"""study assets - the asset classes: one teacher for all of them or one each; order and odds; chosen on 2003-2010, judged on 2011 on."""
from pathlib import Path
import multiprocessing
import os
import sys
import time

os.environ["OPENBLAS_NUM_THREADS"] = "1"
import numpy as np  # noqa: E402

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import assets as A  # noqa: E402
import learn as L  # noqa: E402
import targets as T  # noqa: E402


def job(k):
    P, ids, X, vol, fwd, core = W
    kind, h = k
    if kind == "pooled trees":
        return k, A.pooled(P, ids, X, vol, fwd[h], h, L.trees(leaves=8, rounds=200, child=600, cols=0.4), core)
    if kind == "pooled weights":
        return k, A.pooled(P, ids, X, vol, fwd[h], h, lambda x, y, s: line_fit(x, y), core)
    return k, A.each(P, ids, vol, fwd[h], h, L.ridge(10.0))


def line_fit(X, y):
    Z = np.nan_to_num(X.astype(float))
    mu = Z.mean(0)
    Zc = Z - mu
    w = np.linalg.solve(Zc.T @ Zc / len(y) + 0.3 * np.eye(Z.shape[1]), Zc.T @ (y - y.mean()) / len(y))
    return lambda N: (np.nan_to_num(np.asarray(N, float)) - mu) @ w + y.mean()


def main():
    global W
    t0 = time.time()
    P = T.gather()
    ids, X, vol, fwd = A.own(P)
    core = A.cores(P)
    W = P, ids, X, vol, fwd, core
    print("%d markets, %d core readings, %.0f s" % (len(ids), len(core), time.time() - t0), flush=True)
    S = {}
    with multiprocessing.get_context("fork").Pool(4) as pool:
        for k, s in pool.imap_unordered(job, [(m, h) for h in (28, 91) for m in ("each on everything", "pooled trees", "pooled weights")]):
            S[k] = s
            print("learned", k, "%.0f s" % (time.time() - t0), flush=True)
    for h in (28, 91):
        S["momentum (rival)", h] = X[:, :, 3]
        S["trees + weights", h] = A.spread(S["pooled trees", h]) + A.spread(S["pooled weights", h])
        S["all three", h] = S["trees + weights", h] + A.spread(S["each on everything", h])
        S["all three + momentum", h] = S["all three", h] + A.spread(X[:, :, 3])
        for (m, hh), s in S.items():
            if hh == h:
                for lab, lo, hi in (("dev", 2003, 2010), ("unseen", 2011, 2100)):
                    print("order %dd %-22s %-6s %s" % (h, m, lab, A.line(A.judge_order(ids, s, fwd[h], P["days"], h, lo, hi))), flush=True)
        bill = P["ser"]["fred:DTB3"].at(P["days"], 20) / 100 * h / 365
        for m in ("each on everything", "pooled trees", "pooled weights", "momentum (rival)"):
            tot = {"dev": [], "unseen": []}
            for i, a in enumerate(ids):
                e = np.where(np.isfinite(fwd[h][i]), (fwd[h][i] > bill).astype(float), np.nan)
                p, b = L.odds(S[m, h][i], e, P["days"], h, h // 7)
                for lab, lo, hi in (("dev", 2003, 2010), ("unseen", 2011, 2100)):
                    j = L.judge_odds(p, b, e, P["days"], lo, hi, h // 7 * 2)
                    if j:
                        tot[lab].append((a, j["skill"], j["luck"]))
            for lab, v in tot.items():
                if v:
                    print("odds %dd %-20s %-6s mean skill %+.4f better on %d of %d | %s" % (h, m, lab, np.mean([x[1] for x in v]), sum(x[1] > 0 for x in v), len(v),
                          " ".join("%s%+.3f%s" % (a, s, "*" if (l or 1) < .05 else "") for a, s, l in v)), flush=True)


if __name__ == "__main__":
    main()
