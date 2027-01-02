#!/usr/bin/env python3
"""study macro - liquidity, risk and plumbing: which method, which readings, chosen on 2003-2010, judged on 2011 on."""
from pathlib import Path
import multiprocessing
import os
import sys
import time

os.environ["OPENBLAS_NUM_THREADS"] = "1"
import numpy as np  # noqa: E402

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import targets as T  # noqa: E402
import learn as L  # noqa: E402


def one(ij):
    P, ts = W
    r = T.compare(P, ts[ij[0]], [T.plans()[ij[1]]])
    r = r[0] if r else None
    return ij + ((r["method"], r["inputs"], T.short(r["dev"]), T.short(r["unseen"])) if r else ("-", "-", "-", "-"),)


def main():
    t0 = time.time()
    P = T.gather()
    print("gathered %.0f s; readings %d, features %d, rows %d" % (time.time() - t0, len(P["ser"]), P["X"].shape[1], len(P["days"])), flush=True)
    print("groups", {g: int(n) for g, n in zip(*np.unique([P["ser"][s].group for s, _ in P["names"]], return_counts=True))}, flush=True)
    print("repo names", sorted(s for s in P["ser"] if s.startswith("repo:")), "web", sorted(s for s in P["ser"] if s.startswith("web:")), flush=True)
    global W
    W = P, T.macro_targets(P)
    jobs = [(i, j) for i in range(len(W[1])) for j in range(8)]
    got = {}
    with multiprocessing.get_context("fork").Pool(4) as pool:
        for i, j, r in pool.imap_unordered(one, jobs):
            got[i, j] = r
            t = W[1][i]
            print("%4.0fs %-46s now %-8s %-28s %-24s dev %s | unseen %s" % ((time.time() - t0, t["name"][:46], ("%.4g" % t["now"]) if t["now"] is not None else "-") + r), flush=True)


if __name__ == "__main__":
    main()
