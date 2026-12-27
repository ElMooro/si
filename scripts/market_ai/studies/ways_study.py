#!/usr/bin/env python3
"""ways_study - the ways of making money and the risk to reward list, on history. Prints only; writes nothing."""
import multiprocessing
import os
import sys
import time

for _k in ("OPENBLAS_NUM_THREADS", "OMP_NUM_THREADS"):
    os.environ[_k] = "1"
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import numpy as np  # noqa: E402

import assets as A  # noqa: E402
import learn as L  # noqa: E402
import reward as R  # noqa: E402
import sources  # noqa: E402
import targets as T  # noqa: E402
import ways as Y  # noqa: E402

W, T0 = {}, time.time()


def one(i):
    y = np.clip(W["fwd"][i] / (W["vol"][i] * np.sqrt(28 / 365)), -3, 3)
    return i, L.walk(W["X"], y, W["days"], 28, L.ridge(10.0), min_rows=300)


def main():
    P = T.gather(newest=True, log=lambda *a: None, with_web=False)
    print("%4.0fs gathered" % (time.time() - T0), flush=True)
    for r in Y.learn(P):
        f = lambda s: "none" if not s else "%+5.1f%% sharpe %+.2f worst %4.0f%%" % (100 * s["y"], s["sharpe"], 100 * s["worst"])  # noqa: E731
        print("%-7s %-18s luck %-7s| early %s vs %s | late %s vs %s | now %s | %s" % (r["verdict"], r["id"], r["luck"], f(r["early"]["way"]), f(r["early"]["ref"]), f(r["late"]["way"]), f(r["late"]["ref"]), r["now"][:4], r["from"]), flush=True)
    ids, own, vol, fwd = A.own(P)
    days = P["days"]
    W.update(X=P["X"][:, T.pick(P, "without the web")], vol=vol, fwd=fwd[28], days=days)
    ai = np.full(vol.shape, np.nan)
    with multiprocessing.get_context("fork").Pool(4) as pool:
        for i, s in pool.imap_unordered(one, range(len(ids))):
            ai[i] = s
    print("%4.0fs order" % (time.time() - T0), flush=True)
    meta = {a[0]: a for a in sources.ASSETS}
    cls = [meta[a][2] for a in ids]
    fri = (days - days[0]) % 7 == 0
    bill = P["ser"]["fred:DTB3"].at(days, 20) / 100
    q = lambda x: x[..., fri]  # noqa: E731
    pt = R.parts(ids, own[:, fri], q(vol), q(fwd[28]), q(bill), days[fri], cls, q(ai))
    st = R.study(pt, days[fri])
    for k, v in st.items():
        for lab in ("dev", "unseen"):
            x = v[lab]
            print("%-18s %-6s" % (k, lab), None if not x else "list %+5.1f%% sharpe %.2f worst %.0f%% | all %+5.1f%% sharpe %.2f worst %.0f%% | luck %s n %d" % (100 * x["list"]["y"], x["list"]["sharpe"], 100 * x["list"]["worst"], 100 * x["all"]["y"], x["all"]["sharpe"], 100 * x["all"]["worst"], x["luck"], x["n"]), flush=True)
    w = R.choose(st)
    print("chosen", w)
    pt = R.parts(ids, own, vol, fwd[28], bill, days, cls, ai)
    for r in R.board(ids, {a: meta[a][1] for a in ids}, cls, pt, vol, days, w, float(bill[-1])):
        print(r)
    print("%4.0fs done" % (time.time() - T0))


if __name__ == "__main__":
    main()
