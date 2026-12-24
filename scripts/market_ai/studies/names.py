#!/usr/bin/env python3
"""study names - stocks and funds: which method ranks them best. Chosen on 2003-2010, judged on 2011 on."""
from pathlib import Path
import sys
import time

import numpy as np

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import cross as C  # noqa: E402
import stocks as K  # noqa: E402


def main():
    t0 = time.time()
    for kind in sys.argv[1:] or ("funds", "stocks"):
        P = K.panel(kind)
        print("%s panel %.0f s, %d rows, features %d, coverage %s" % (kind, time.time() - t0, int(P["ok"].sum()), len(P["feats"]), {k: round(float(np.isfinite(v[P["ok"]]).mean()), 2) for k, v in P["feats"].items()}), flush=True)
        groups = {"all": None} if kind == "funds" else {"S&P 500": P["member"] & P["ok"], "all": None}
        if kind == "stocks":
            print("members in the running", {m: int((P["member"] & P["ok"])[:, j].sum()) for j, m in enumerate(P["months"]) if m[5:] == "12"}, flush=True)
        k2 = "funds" if kind == "funds" else "stocks"
        S = {"momentum (rival)": P["feats"][C.MOM].astype(float)}
        for tgt, k in (("fwd1", 1), ("fwd3", 3)):
            for name, fit in C.METHODS.items():
                S["%s, taught on %s" % (name, "1 month" if k == 1 else "3 months")] = C.walk(P, tgt, fit, 2003, k)
                print("   learned %s %s %.0f s" % (name, tgt, time.time() - t0), flush=True)
        for g, m in groups.items():
            for name, s in S.items():
                for tgt in ("fwd1", "fwd3"):
                    print("%-7s %-8s %-28s %s dev    %s" % (kind, g, name, tgt, C.line(C.judge(P, s, tgt, m, k2, "2003-01", "2010-12"))), flush=True)
                    print("%-7s %-8s %-28s %s unseen %s" % (kind, g, name, tgt, C.line(C.judge(P, s, tgt, m, k2, "2011-01"))), flush=True)


if __name__ == "__main__":
    main()
