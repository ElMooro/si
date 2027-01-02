#!/usr/bin/env python3
"""ops 19729 - industry booms and busts (Khalid, Dec 30 2026: "demand for industrial metals, and demand for different metals used in different
industrials"): each metal's price, its users' output and its makers' orders against what the stocks of its makers and users did next, since 1972 where
the record allows.  Public data and industry sums; the report holds results of tests only."""
import subprocess
import sys
import warnings
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "aws" / "ops"), str(ROOT / "aws" / "shared"), str(ROOT / "scripts" / "boom_signs")]
from ops_report import report  # noqa: E402

with report("ops_19729_boom_signs_metals") as r:
    subprocess.run([sys.executable, "-m", "pip", "install", "-q", "openpyxl", "numpy"], check=True)
    warnings.filterwarnings("ignore")
    import json
    import numpy as np
    import inputs as I
    import metals as Q
    import panel as P
    import signs as G
    import store as S
    import study as Y
    b = P.load()
    f = lambda v, d=1: "-" if v is None or v != v else "%.*f" % (d, 100 * v)  # noqa: E731
    months = P.months_between("1960-01", str(b["months"][-1]))
    use, names = I.bea_use(S.kept("in/IOUse_After_Redefinitions_PRO_DET.xlsx"))
    W = G.World(json.loads(S.kept("phys.json")), months, b["inds"], use)
    F = I.french(S.kept("in/49_Industry_Portfolios_CSV.zip"), "Average Value Weighted Returns -- Monthly")
    ff = I.french(S.kept("in/F-F_Research_Data_Factors_CSV.zip"), "Mkt-RF")
    mkt = np.array([ff["Mkt-RF"].get(m, np.nan) + ff["RF"].get(m, np.nan) for m in months])
    T = Q.table(W)
    cut = months.index(str(b["months"][0]))
    pad = lambda x: np.r_[np.full(cut, np.nan), x]  # noqa: E731
    sp = pad(b["sp"])
    ret, ind = b["ret"].astype(float), [str(x) for x in b["inds"]]
    eras = {"1972-1997": ("1972-01", "1997-12"), "1998-2010": ("1998-01", "2010-12"), "2011-": ("2011-01", "2099-12")}
    M = np.array(months)
    r.heading("Metal by metal")
    pool = {}
    for m, (p, rows, ip, m3, mk, fr) in Q.METAL.items():
        B, seen = Q.buyers(W, rows), Q.demand(W, rows)[1]
        r.log("%s: users seen %.0f%%; biggest: %s" % (m, 100 * seen, ", ".join("%s %.0f%%" % (names.get(c, c)[:34], 100 * v) for c, v in list(B.items())[:6])))
        long = np.array([F[fr].get(x, np.nan) for x in months])
        own = pad(np.nanmean(ret[:, [ind.index(k) for k in mk]], 1))
        w = Q.users(W, rows, b["inds"], ret)
        A = np.where(np.isfinite(ret), ret, 0) @ w / (np.isfinite(ret) @ w)
        use_ = pad(A)
        PR = W.line(p)
        for h in (6, 12):
            nxt = lambda x, q: Y.forward(x[:, None], q, h)[:, 0]  # noqa: E731
            tg = {"makers": np.where(M >= "1998-01", nxt(own, sp), nxt(long, mkt)), "users": nxt(use_, sp), "price": np.r_[np.log(PR[h:] / PR[:-h]), np.full(h, np.nan)]}
            for k, x in T[m].items():
                for n, y in tg.items():
                    for e, (a, z) in eras.items():
                        s = (M >= a) & (M <= z)
                        o = Q.when(x[s], y[s], h)
                        if o:
                            pool.setdefault((k, n, h, e), []).append((m, o))
    r.heading("Every metal together: after a rising sign less after a falling one, points; metals right of all; median t")
    for (k, n, h, e), v in sorted(pool.items()):
        d = [o[0] - o[1] for _, o in v]
        r.log("%s -> %s, %d months, %s: %s; up in %d of %d; median t %.1f | %s" % (k, n, h, e, f(float(np.mean(d))), sum(x > 0 for x in d), len(d), float(np.median([o[2] for _, o in v])),
                                                                         " ".join("%s %s(%.1f)" % (q, f(o[0] - o[1], 0), o[2]) for q, o in v)) if h == 12 else
              "%s -> %s, %d months, %s: %s; up in %d of %d; median t %.1f" % (k, n, h, e, f(float(np.mean(d))), sum(x > 0 for x in d), len(d), float(np.median([o[2] for _, o in v]))))
    r.heading("Today")
    for m, d in T.items():
        r.log(m + ": " + ", ".join("%s %s" % (k, f(v[np.isfinite(v)][-1]) if np.isfinite(v).any() else "-") for k, v in d.items() if "use_chg" not in k))
