#!/usr/bin/env python3
"""study macro - liquidity, risk and plumbing: which method, which readings, chosen on 2003-2010, judged on 2011 on."""
from pathlib import Path
import sys
import time

import numpy as np

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import targets as T  # noqa: E402
import learn as L  # noqa: E402


def main():
    t0 = time.time()
    P = T.gather()
    print("gathered %.0f s; readings %d, features %d, rows %d" % (time.time() - t0, len(P["ser"]), P["X"].shape[1], len(P["days"])), flush=True)
    print("groups", {g: int(n) for g, n in zip(*np.unique([P["ser"][s].group for s, _ in P["names"]], return_counts=True))}, flush=True)
    for t in T.macro_targets(P):
        print("\n== %s | now %s" % (t["name"], t["now"]), flush=True)
        for r in T.compare(P, t):
            print("%-34s %-12s dev %s | unseen %s" % (r["method"], r["inputs"], T.short(r["dev"]), T.short(r["unseen"])), flush=True)
        print("%.0f s" % (time.time() - t0), flush=True)


if __name__ == "__main__":
    main()
