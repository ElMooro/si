#!/usr/bin/env python3
"""ops 19725 - industry booms and busts (Khalid, Dec 30 2026): the signs joined into one score, known-at-the-time only, picked to 2010 and judged since.
Reads private banks; the report holds results of tests only."""
import subprocess
import sys
import warnings
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "aws" / "ops"), str(ROOT / "aws" / "shared"), str(ROOT / "scripts" / "boom_signs")]
from ops_report import report  # noqa: E402

with report("ops_19725_boom_signs_join") as r:
    subprocess.run([sys.executable, "-m", "pip", "install", "-q", "openpyxl", "numpy"], check=True)
    warnings.filterwarnings("ignore")
    import numpy as np
    import join as J
    import study as Y
    r.heading("The signs joined")
    b, W, X, L = Y.world()
    M, ret, sp = [str(x) for x in b["months"]], b["ret"].astype(float), b["sp"]
    T = Y.Test(M, ret, sp)
    S, R, keep, w = J.ways(T, X, M)
    f = lambda v, d=1: "-" if v is None else "%.*f" % (d, 100 * v)  # noqa: E731
    for k, s in S.items():
        for h in (3, 6, 12):
            q = T.sums(np.where(np.array(M)[:, None] >= "2003-01", s, np.nan), h)
            r.log("%s, %d months: " % (k, h) + "  ||  ".join("%s (%.1f) | %s (%.1f) %s (%.1f) | boom %s (%s) bust %s (%s) n%s" % (f(x["ic"]), x["t"], f(x["top"] - x["mid"]), x["t_top"], f(x["low"] - x["mid"]), x["t_low"], f(x["up"], 0), f(x["b_up"], 0), f(x["dn"], 0), f(x["b_dn"], 0), f(x["n"] / 100, 0)) if x["months"] else "none" for x in (q["then"], q["since"])))
        for a, z in (("2003-01", "2010-12"), ("2011-01", M[-1])):
            for low in (False, True):
                try:
                    o = J.owned(s, ret, sp, M, a, z, low=low)
                    r.log("   own the %s 10, %s on: %s%% a year, S&P 500 %s, all industries %s, t %.1f / %.1f, worst fall %s (%s), swings %s (%s), replaced a month %s%%" % ("lowest" if low else "highest", a, f(o["year"]), f(o["sp"]), f(o["all"]), o["t"], o["t_all"], f(o["fall"], 0), f(o["sp_fall"], 0), f(o["swings"], 0), f(o["sp_swings"], 0), f(o["turn"], 0)))
                except Exception as ex:  # noqa: BLE001
                    r.log("   none (%s)" % type(ex).__name__)
    r.log("fitted 6m weights now: " + ", ".join("%s %.3f" % (k, v) for k, v in sorted(w[0].items(), key=lambda x: -abs(x[1]))[:16]))
    r.log("signs kept now: " + ", ".join(k for k, v in keep.items() if v[-1]) + " | share of months kept since 2011: " + ", ".join("%s %.0f" % (k, 100 * v[156:].mean()) for k, v in keep.items()))
    ind = np.array([str(x) for x in b["inds"]])
    for k in ("plain", "fitted 6m"):
        o = [j for j in np.argsort(-np.nan_to_num(S[k][-1], nan=-9)) if np.isfinite(S[k][-1][j])]
        r.log("%s, %s: highest %s; lowest %s" % (k, M[-1], ", ".join(ind[o[:14]]), ", ".join(ind[o[-14:]])))
