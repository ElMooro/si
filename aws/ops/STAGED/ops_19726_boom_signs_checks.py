#!/usr/bin/env python3
"""ops 19726 - industry booms and busts (Khalid, Dec 30 2026): trying to break the joined score: every sign tried counted, data held back further, trading
costs, slower trading, luck, year by year, how far ahead.  Reads private banks; the report holds results of tests only."""
import subprocess
import sys
import warnings
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "aws" / "ops"), str(ROOT / "aws" / "shared"), str(ROOT / "scripts" / "boom_signs")]
from ops_report import report  # noqa: E402

with report("ops_19726_boom_signs_checks") as r:
    subprocess.run([sys.executable, "-m", "pip", "install", "-q", "openpyxl", "numpy"], check=True)
    warnings.filterwarnings("ignore")
    import numpy as np
    import join as J
    import study as Y
    r.heading("Trying to break the joined score")
    b, W, X, L = Y.world()
    M, ret, sp = [str(x) for x in b["months"]], b["ret"].astype(float), b["sp"]
    T = Y.Test(M, ret, sp)
    f = lambda v, d=1: "-" if v is None else "%.*f" % (d, 100 * v)  # noqa: E731
    after = np.array(M)[:, None] >= "2003-01"

    def show(name, s, R=ret, **k):
        q = T.sums(np.where(after, s, np.nan), 6)
        o = {(a, w): J.owned(s, R, sp, M, a, z, low=w, **k) for a, z in (("2003-01", "2010-12"), ("2011-01", M[-1])) for w in (False, True)}
        r.log("%s: link 6m %s (%.1f) || %s (%.1f); " % (name, f(q["then"]["ic"]), q["then"]["t"], f(q["since"]["ic"]), q["since"]["t"]) + " || ".join(
            "best 10 %s (S&P 500 %s, t %.1f, against all %.1f, fall %s, replaced %s), worst 10 %s (t %.1f)" % (f(o[a, False]["year"]), f(o[a, False]["sp"]), o[a, False]["t"], o[a, False]["t_all"], f(o[a, False]["fall"], 0), f(o[a, False]["turn"], 0),
                                                                                                f(o[a, True]["year"]), o[a, True]["t"]) for a in ("2003-01", "2011-01")))
    RK = {k: J.ranks(v) for k, v in X.items()}
    P = J.plain(RK)
    N = J.plain(RK, {k: v for k, v in J.FAMILY.items() if k != "stocks"})
    show("plain", P)
    show("every sign tried", J.plain(RK, J.ALL))
    show("every sign tried, no stock prices", J.plain(RK, {k: v for k, v in J.ALL.items() if k != "stocks"}))
    for c in (.001, .0025, .005):
        show("plain, %.2f%% lost a side" % (100 * c), P, cost=c)
    for st in (20, 30, 45):
        show("plain, kept while in the best %d, 0.25%% a side" % st, P, cost=.0025, stay=st)
    for e in (3, 6):
        show("plain, looked at every %d months, 0.25%% a side" % e, P, cost=.0025, every=e)
    show("plain, average stock instead of weighted", P, R=b["ret_eq"].astype(float), cost=.0025)
    show("no stock prices, kept in the best 30, 0.25% a side", N, cost=.0025, stay=30)
    big = np.where(b["mcap"] >= 5000, P, np.nan)
    show("industries worth $5 billion or more", big, cost=.0025)
    for f_ in J.FAMILY:
        show("without " + f_, J.plain(RK, {k: v for k, v in J.FAMILY.items() if k != f_}))
    for w in (1, 3):
        X2 = Y.world(b, w)[2]
        show("public data %d months later" % w, J.plain({k: J.ranks(v) for q in J.FAMILY.values() for k, v in ((k, X2[k]) for k in q)}))
    for n, s in (("plain", P), ("no stock prices", N)):
        r.log("%s, luck: link %.3f; slid to other dates as good in %.3f of tries (95th %.3f); names shuffled %.3f (95th %.3f)" % ((n,) + J.luck(T, s)))
        r.log("%s, link with the month k ahead: " % n + ", ".join("%d %.1f (%.1f)" % (k, 100 * a, t) for k, a, t in J.ahead(T, s, ret, sp)))
        for since in ("2003-01", "2011-01"):
            r.log("%s, tenths since %s, 12 months, lowest first: " % (n, since) + "; ".join("%s mid %s boom %s bust %s" % (f(a), f(m), f(u, 0), f(d, 0)) for _, a, m, u, d in J.tenths(T, s, since=since)))
    o, l = (J.owned(P, ret, sp, M, "2003-01", M[-1], low=w, cost=.0025, stay=None if w else 30, years=True) for w in (False, True))
    r.log("by year, best 10 (kept in the best 30, after costs) / S&P 500 / worst 10: " + ", ".join("%s %s/%s/%s" % (y, f(v[0], 0), f(v[1], 0), f(l["by"][y][0], 0)) for y, v in o["by"].items()))
