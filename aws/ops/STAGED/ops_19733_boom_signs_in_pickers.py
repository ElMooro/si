#!/usr/bin/env python3
"""ops 19733 - do the industry scores make the stock-picking lists better? (Khalid, Dec 30 2026)  Each list as it stood every month since 2003
is split by the score its stocks' industries had that day; the names from the worst fifth are held against the rest, and the list without them
against the list with them.  Reads private banks; the report holds results of tests only."""
import subprocess
import sys
import warnings
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "aws" / "ops"), str(ROOT / "aws" / "shared"), str(ROOT / "scripts" / "boom_signs")]
from ops_report import report  # noqa: E402

with report("ops_19733_boom_signs_in_pickers") as r:
    subprocess.run([sys.executable, "-m", "pip", "install", "-q", "openpyxl", "numpy"], check=True)
    warnings.filterwarnings("ignore")
    import numpy as np
    import join as J
    import pick as K
    import stocks as Z
    import store as S
    import study as Y
    b, W, X, L = Y.world()
    z = Z.load()
    X.update({"now:" + k: v for k, v in Z.by_industry(z, b["inds"]).items()})
    M, inds, ret, sp = [str(x) for x in b["months"]], [str(x) for x in b["inds"]], b["ret"].astype(float), b["sp"].astype(float)
    n = len(M) - 1
    T = Y.Test(M[:n], ret[:n], sp[:n])
    RA = {k: J.ranks(X[k]) for q in J.FAMILY.values() for k in q}
    kept = {k: (lambda v: np.r_[v, v[-1]])(J.record_so_far(T, X[k][:n], d)) for q in J.FAMILY.values() for k, d in q.items()}
    IR = J.ranks(J.plain(RA, need=2, keep=kept))[:n]
    at = {x: j for j, x in enumerate(inds)}
    R, Mc, V, g, old = z["R"].astype(float)[:, :n], z["M"][:, :n], z["V"][:, :n], z["g"].astype(int), [str(x) for x in z["inds"]]
    I = np.stack([IR[:, at[old[q]]] if old[q] in at else np.full(n, np.nan) for q in g])
    I = I if np.nanmax(I) <= 1.01 else I / 100.
    r.log("read; scores run from %.2f to %.2f" % (np.nanmin(I), np.nanmax(I)))
    F1 = np.c_[R[:, 1:], np.full(len(R), np.nan)]
    F6 = K.after(R, 6)
    sp1 = np.r_[sp[1:n], np.nan]
    sp6 = np.array([np.prod(1 + sp[t + 1:t + 7]) - 1 if t + 6 < n else np.nan for t in range(n)])
    names = {str(t): i for i, t in enumerate(z["names"])}
    ok = (Mc >= 2000) & (V >= 2e7)
    big = (Mc >= 10000) & (V >= 2e7)
    O = {k: v[:, :n] for k, v in K.own_signs(z).items()}

    def top(score, m, sel):
        q = K.rankc(score, sel)
        c = np.sort(np.where(np.isfinite(q), q, -np.inf), 0)[::-1][m - 1]
        return np.isfinite(q) & (q >= c)
    blend = np.nanmean(np.stack([K.rankc(O[k] * d, ok) for k, d in K.OWN.items() if k not in ("insiders", "return_1m")]), 0)
    vmq = np.zeros_like(ok)
    miss = tot = 0
    for x in S.doc("data/pick-models/monthly-top.json")["rows"]:
        for y in x[1]:
            if x[0][:7] in M[:n]:
                tot += 1
                i = names.get(y[0])
                if i is None:
                    miss += 1
                else:
                    vmq[i, M.index(x[0][:7])] = True
    r.log("value, momentum and quality list: %d names in %d months, %d not in the bank" % (tot, int(vmq.any(0).sum()), miss))
    LISTS = {"value, momentum and quality (first ten, S&P 500 members)": vmq, "strongest year (50 of $2 billion or more)": top(O["return_12_1"], 50, ok), "strongest six months (50)": top(O["return_6m"], 50, ok),
             "best own record (50 of $2 billion or more)": top(blend, 50, ok), "every stock of $2 billion or more": ok, "every stock of $10 billion or more": big}
    MA = np.array(M[:n])
    for nm, A in LISTS.items():
        r.heading(nm)
        for lab, a, e in (("2003 to 2010", "2003-01", "2010-12"), ("since 2011", "2011-01", "2099-12")):
            era = (MA >= a) & (MA <= e)
            for cut in (.1, .2, .3):
                low, rest, high = A & (I < cut), A & (I >= cut), A & (I >= 1 - cut)
                with np.errstate(all="ignore"):
                    mean = lambda q, F: np.nansum(np.where(q, np.nan_to_num(F), 0), 0) / np.maximum(1, (q & np.isfinite(F)).sum(0))  # noqa: E731
                    nl = (low & np.isfinite(F1)).sum(0)
                    d1 = np.where((nl > 0) & era, mean(low, F1) - mean(rest, F1), np.nan)
                    d6 = np.where(((low & np.isfinite(F6)).sum(0) > 0) & era, mean(low, F6) - mean(rest, F6), np.nan)
                    dh = np.where(((high & np.isfinite(F6)).sum(0) > 0) & era, mean(high, F6) - mean(A & (I < 1 - cut), F6), np.nan)
                    al, wo = mean(A, F1)[era], np.where(((A & ~(I < cut)) & np.isfinite(F1)).sum(0) > 0, mean(A & ~(I < cut), F1), sp1)[era]
                    good = np.isfinite(sp1[era])
                    yr = lambda q: 12 / good.sum()  # noqa: E731
                    ann = lambda q: np.prod(1 + q[good]) ** (12 / good.sum()) - 1  # noqa: E731
                    bust = lambda q: np.nanmean(np.where(q & np.isfinite(F6), (F6 - sp6) <= -.15, np.nan)[:, era])  # noqa: E731
                r.log("%s, worst %d%%: %d names in %d months; next month %+.2f points against the rest (t %.1f), six months %+.1f (t %.1f); best %d%% six months %+.1f (t %.1f); fell 15+ behind in six months %.0f of 100 against %.0f; list %.1f%% a year, without them %.1f%%, S&P 500 %.1f%%" % (
                    lab, 100 * cut, int(nl[era].sum()), int((nl[era] > 0).sum()), 100 * np.nanmean(d1), Y.nw(d1, 1)[-1] if np.isfinite(d1).sum() > 12 else 0, 100 * np.nanmean(d6), Y.nw(d6, 5)[-1] if np.isfinite(d6).sum() > 12 else 0,
                    100 * cut, 100 * np.nanmean(dh), Y.nw(dh, 5)[-1] if np.isfinite(dh).sum() > 12 else 0, 100 * bust(low), 100 * bust(rest), 100 * ann(al), 100 * ann(wo), 100 * ann(sp1[era])))
