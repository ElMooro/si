#!/usr/bin/env python3
"""ops 19731 - industry booms and busts (Khalid, Dec 30 2026): the same score when a sign counts only while its own record up to that day supports it,
out of every sign tried.  Reads private banks; the report holds results of tests only."""
import subprocess
import sys
import warnings
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "aws" / "ops"), str(ROOT / "aws" / "shared"), str(ROOT / "scripts" / "boom_signs")]
from ops_report import report  # noqa: E402

with report("ops_19731_boom_signs_kept") as r:
    subprocess.run([sys.executable, "-m", "pip", "install", "-q", "openpyxl", "numpy"], check=True)
    warnings.filterwarnings("ignore")
    import numpy as np
    import join as J
    import pick as K
    import stocks as Z
    import study as Y
    b, W, X, L = Y.world()
    z = Z.load()
    X.update({"now:" + k: v for k, v in Z.by_industry(z, b["inds"]).items()})
    n = len(b["months"]) - 1
    M, ret, sp = [str(x) for x in b["months"]][:n], b["ret"].astype(float)[:n], b["sp"][:n]
    T = Y.Test(M, ret, sp)
    ALL = {f: dict(q) for f, q in J.ALL.items()}
    ALL["stocks"].update(J.FAMILY["stocks"])
    ALL["sales"].update({"now:hiring_yoy": 1, "own:hiring_yoy": 1, "now:hiring_turn": 1, "own:hiring_turn": 1, "now:insiders_buying": 1})
    R = {k: J.ranks(X[k][:n]) for q in ALL.values() for k in q}
    after = np.array(M)[:, None] >= "2003-01"
    f = lambda v, d=1: "%.*f" % (d, 100 * v)  # noqa: E731
    S = {"plain": J.plain(R)}
    for lim in (1., 1.5):
        keep = {}
        for q in ALL.values():
            for k, d in q.items():
                ic = T.one(X[k][:n], 6)["ic"] * d
                ok = np.zeros(n, bool)
                for t in range(n):
                    x = ic[:max(0, t - 5)]
                    x = x[~np.isnan(x)]
                    if len(x) >= 36:
                        ok[t] = Y.nw(x, 5)[1] > lim
                keep[k] = ok
        S["kept of the chosen, t>%s" % lim] = J.plain(R, need=2, keep=keep)
        S["kept of all, t>%s" % lim] = J.plain(R, ALL, need=2, keep=keep)
        r.log("t>%s, counted in the last month: %s" % (lim, ", ".join(k for k, v in keep.items() if v[-1])))
    for k, s in S.items():
        q = T.sums(np.where(after, s, np.nan), 6)
        o = {(a, w): J.owned(s, ret, sp, M, a, e, low=w, cost=0 if w else .0025, stay=None if w else 30) for a, e in (("2003-01", "2010-12"), ("2011-01", M[-1])) for w in (False, True)}
        r.log("%s: link %s (%.1f) || %s (%.1f), whole t %.1f | best 10 after costs %s (t %.1f) || %s (t %.1f), worst 10 %s (t %.1f) || %s (t %.1f)" % (k, f(q["then"]["ic"]), q["then"]["t"], f(q["since"]["ic"]), q["since"]["t"], Y.nw(T.one(np.where(after, s, np.nan), 6)["ic"], 5)[1],
              *sum(((f(o[a, w]["year"]), o[a, w]["t"]) for w in (False, True) for a in ("2003-01", "2011-01")), ())))
