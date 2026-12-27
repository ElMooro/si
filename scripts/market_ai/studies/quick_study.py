#!/usr/bin/env python3
"""quick_study - do the short predictions know anything? Chosen on 2003-2010, judged on 2011 on. Prints only; writes nothing.
Also: how much of the older VIX and high yield records came from an answer that was already known (the close of the day itself)."""
import multiprocessing
import os
import sys
import time

for _k in ("OPENBLAS_NUM_THREADS", "OMP_NUM_THREADS"):
    os.environ[_k] = "1"
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import numpy as np  # noqa: E402

import learn as L  # noqa: E402
import quick as K  # noqa: E402
import series as Q  # noqa: E402
import targets as T  # noqa: E402

W, T0 = {}, time.time()


def job(a):
    i, rc = a
    return a, K.study(W["X"], W["names"], W["ts"][i], W["days"], rc)


def main():
    P = T.gather(newest=True, log=lambda *a: None)
    print("%4.0fs gathered" % (time.time() - T0), len(P["ser"]), P["as_of"], flush=True)
    days = K.rows(P)
    X, names = K.table(P, days)
    ts = K.targets(P, days)
    W.update(X=X, names=names, ts=ts, days=days)
    print("%4.0fs table" % (time.time() - T0), X.shape, len(ts), "targets", flush=True)
    recs = {}
    with multiprocessing.get_context("fork").Pool(4) as pool:
        for (i, rc), r in pool.imap_unordered(job, [(i, rc) for i in range(len(ts)) for rc in K.RECIPES]):
            recs.setdefault(i, {})[rc] = r
    print("%4.0fs studied" % (time.time() - T0), flush=True)
    for i, t in enumerate(ts):
        c = K.choose(recs[i])
        u = recs[i][c]["unseen"]
        z = t["y"][np.isfinite(t["y"])]
        p, b = recs[i][c]["p"], recs[i][c]["base"]
        m = np.isfinite(p) & np.isfinite(t["y"]) & (L.years(days) >= 2011)
        lean = m & (abs(p - b) >= .02)
        hit = np.where(p > b, t["y"], 1 - t["y"])[lean]
        usual = np.where(p > b, b, 1 - b)[lean]
        print("%-18s rate %.2f | %-18s dev %+.4f | 2011+ skill %+.4f auc %.3f luck %.4f | leans %4.0f%% right %.3f usual %.3f | %s" % (
            t["id"], z.mean(), c, recs[i][c]["dev"]["skill"] if recs[i][c]["dev"] else 0, u["skill"], u["auc"], u["luck"], 100 * lean.sum() / max(m.sum(), 1), hit.mean() if len(hit) else 0, usual.mean() if len(hit) else 0,
            " ".join("%s %+.4f" % (k[:6], r["unseen"]["skill"]) for k, r in recs[i].items() if r["unseen"])), flush=True)
    # the older set's VIX and high yield: the same target, measured from tonight's own reading instead of last night's
    dd = P["days"]
    for tid, sid in (("vix_up_28", "fred:VIXCLS"), ("hy_wider_91", "ice:BAMLH0A0HYM2"), ("cp", "gap:cp_bill")):
        t = next((x for x in T.macro_targets(P) if x["id"].startswith(tid)), None)
        s = K._seen(P["ser"][sid], K.LAG[sid])
        h = t["h"]
        for lab in ("as built", "honest"):
            if lab == "honest":
                if tid == "cp":
                    continue
                d = s.at(dd + h, 21) - s.at(dd, 21)
                d[dd + h > s.t[-1]] = np.nan
                sd = np.nanstd(d)
                t = dict(t, y=np.where(np.isfinite(d), (d > 0).astype(float), np.nan), train=np.clip(d, -3 * sd, 3 * sd))
            r = T.compare(P, t, [(T.OWN, None, L.ridge(1.0)), ("both together", "without the web", L.METHODS["both together"])])
            print(tid, lab, [(x["method"], T.short(x["dev"]), T.short(x["unseen"])) for x in r], flush=True)
    print("%4.0fs done" % (time.time() - T0))


if __name__ == "__main__":
    main()
