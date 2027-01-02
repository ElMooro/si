#!/usr/bin/env python3
"""ops 19728 - industry booms and busts (Khalid, Dec 30 2026): (1) further signs (jobs, insiders, how many of the industry's stocks are near their high);
(2) which stocks inside the industries with good and bad signs did best.  Reads private banks; the report holds results of tests only."""
import subprocess
import sys
import warnings
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "aws" / "ops"), str(ROOT / "aws" / "shared"), str(ROOT / "scripts" / "boom_signs")]
from ops_report import report  # noqa: E402

with report("ops_19728_boom_signs_pick") as r:
    subprocess.run([sys.executable, "-m", "pip", "install", "-q", "openpyxl", "numpy"], check=True)
    warnings.filterwarnings("ignore")
    import numpy as np
    import join as J
    import pick as K
    import signs as G
    import stocks as Z
    import study as Y
    f = lambda v, d=1: "-" if v is None else "%.*f" % (d, 100 * v)  # noqa: E731
    b, W, X, L = Y.world()
    z = Z.load()
    r.log("read")
    M, ret, sp = [str(x) for x in b["months"]], b["ret"].astype(float), b["sp"]
    T = Y.Test(M, ret, sp)
    more = {"now:" + k: v for k, v in Z.by_industry(z, b["inds"]).items()}
    more.update({"own:" + k[4:]: G.own_past(v, 120, 36) for k, v in list(more.items())})
    for k in ("now:hiring_yoy", "now:hiring_turn", "own:hiring_yoy", "own:hiring_turn"):
        more[k] = X[k]
    r.heading("Further industry signs")
    for k, v in more.items():
        q = {h: T.sums(v, h) for h in (3, 6, 12)}
        r.log("%s: " % k + " | ".join("%dm %s (%.1f), since %s (%.1f)" % (h, f(x["then"]["ic"]), x["then"]["t"], f(x["since"]["ic"]), x["since"]["t"]) for h, x in q.items()) + " n%s" % (q[6]["since"]["n"] and int(q[6]["since"]["n"])))
    RK = {k: J.ranks(v) for k, v in dict(X, **more).items() if any(k in q for q in J.FAMILY.values()) or k in more}
    P = J.plain(RK)
    fam2 = dict(J.FAMILY, people={"now:hiring_yoy": 1, "own:hiring_yoy": 1, "now:hiring_turn": 1, "own:hiring_turn": 1})
    fam3 = dict(J.FAMILY, stocks=dict(J.FAMILY["stocks"], **{"now:near_high": 1, "now:above_average": 1}))
    fam4 = dict(J.FAMILY, insiders={"now:insiders_buying": 1, "own:insiders_buying": 1})
    for n, q in (("as it was", J.FAMILY), ("with jobs", fam2), ("with stocks near their high", fam3), ("with insiders", fam4)):
        s = J.plain(RK, q)
        o = T.sums(np.where(np.array(M)[:, None] >= "2003-01", s, np.nan), 6)
        w = [J.owned(s, ret, sp, M, a, e, low=l, cost=.0025, stay=None if l else 30) for a, e in (("2003-01", "2010-12"), ("2011-01", M[-1])) for l in (False, True)]
        r.log("joined, %s: link 6m %s (%.1f), since %s (%.1f); best 10 %s then %s, worst 10 %s then %s; t since %.1f, %.1f" % (n, f(o["then"]["ic"]), o["then"]["t"], f(o["since"]["ic"]), o["since"]["t"], f(w[0]["year"]), f(w[2]["year"]), f(w[1]["year"]), f(w[3]["year"]), w[2]["t"], w[3]["t"]))

    r.heading("Stocks")
    R, Mc, V, g = z["R"].astype(float), z["M"], z["V"], z["g"].astype(int)
    old = [str(x) for x in z["inds"]]
    to = {str(x): j for j, x in enumerate(b["inds"])}
    IR = J.ranks(P)
    I = np.stack([IR[:, to[old[q]]] if old[q] in to else np.full(len(M), np.nan) for q in g])
    N = J.ranks(J.plain(RK, {k: v for k, v in J.FAMILY.items() if k != "stocks"}))
    I2 = np.stack([N[:, to[old[q]]] if old[q] in to else np.full(len(M), np.nan) for q in g])
    F6, F12 = K.after(R, 6), K.after(R, 12)
    sp12 = np.array([np.prod(1 + sp[t + 1:t + 13]) - 1 if t + 12 < len(sp) else np.nan for t in range(len(sp))])
    era = {"then": np.array([("2003-01" <= m <= "2010-12") for m in M]), "since": np.array([m >= "2011-01" for m in M])}
    O = K.own_signs(z)
    for size, name in ((300, "worth $300 million or more"), (2000, "worth $2 billion or more")):
        ok = (Mc >= size) & (V >= 2e7)
        r.log("%s: %d stocks in the latest month" % (name, ok[:, -1].sum()))
        rk = {k: K.rankc(O[k] * d, ok) for k, d in K.OWN.items()}
        r.log("own signs, link with 6 months ahead, then / since: " + ", ".join("%s %s (%.1f) / %s (%.1f)" % (k, *sum(((f(c.mean()), Y.nw(c, 5)[1]) for c in (K.link(v, F6, era[e], ok) for e in ("then", "since"))), ())) for k, v in rk.items()))
        with np.errstate(all="ignore"):
            grp = [np.nanmean([rk[k] for k in q], 0) for q in (("return_6m", "return_12_1"), ("sales_faster", "gross_margin_chg", "op_margin_chg"), ("stock_less_sales", "assets_yoy", "shares_yoy", "capex_yoy"), ("sales_yield",), ("profit", "cash_less_profit"), ("calm",))]
        own = np.where(np.isfinite(grp).sum(0) >= 4, np.nanmean(grp, 0), np.nan)
        own = K.rankc(own, ok)
        S = {"industry alone": I + 1e-4 * np.nan_to_num(own), "own alone": own, "both": I + own, "both, no stock prices in the industry's": I2 + own}
        for k, s in S.items():
            for e, (a, q) in {"then": ("2003-01", "2010-12"), "since": ("2011-01", M[-1])}.items():
                c = K.link(s, F6, era[e], ok)
                h, l = K.hold(s, R, sp, M, ok, a, q, per=5, g=g), K.hold(s, R, sp, M, ok, a, q, low=True, per=5, g=g)
                r.log("%s, %s: link 6m %s (%.1f) | best 25 after costs %s a year (S&P 500 %s, all %s) t %.1f / %.1f, fall %s, swings %s, replaced %s | worst 25 %s t %.1f, fall %s" % (k, e, f(c.mean()), Y.nw(c, 5)[1], f(h["year"]), f(h["sp"]), f(h["all"]), h["t"], h["t_all"], f(h["fall"], 0), f(h["swings"], 0), f(h["turn"], 0), f(l["year"]), l["t"], f(l["fall"], 0)))
            r.log("   tenths since 2011, 12 months, lowest first: " + "; ".join("%s mid %s up50 %s down50 %s" % (f(a, 0), f(m, 0), f(u), f(d)) for a, m, u, d in K.parts(s, F12, sp12, era["since"], ok)))
        h = K.hold(S["both"], R, sp, M, ok, "2003-01", M[-1], per=5, g=g)
        r.log("both, by year against the S&P 500: " + ", ".join("%s %s/%s" % (y, f(v[0], 0), f(v[1], 0)) for y, v in h["by"].items()))
