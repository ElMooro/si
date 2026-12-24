"""mistakes - what the stock and ETF picks got wrong, what they had in common, and whether correcting for it really helps.

Every finished pick, right or wrong, is already in the next lesson. This goes one step further: a second small teacher looks only
at the misses (where a name finished against where it was put) and learns what to trust less or more. Its correction is used only
if picks made with it beat picks made without it in years neither had seen, and then on live graded days."""
from __future__ import annotations

import numpy as np

import cross as C
import learn as L

LOOKBACK = 60            # the correction learns from the misses of the last five years


def miss(P, sc, target):
    """how far above (+) or below (-) its given place each name finished, on the scale of the group's places."""
    import stocks
    ok = P["ok"] & np.isfinite(sc) & np.isfinite(P[target])
    return stocks.rank(P[target], ok) - 0.05 * stocks.rank(sc, ok)      # a place is only faintly telling, so it is taken lightly


def corrected(P, sc, target, k, fit, first=2005, lookback=LOOKBACK, strength=1.0, last=None):
    """walks forward: each year's picks corrected by lessons from misses known before that year began -> new scores. With `last`
    (the newest finished month) the final column, today, is corrected by every miss known by now."""
    m = miss(P, sc, target)
    names = list(P["feats"])
    yr = np.array([int(x[:4]) for x in P["months"]])
    out = np.full(sc.shape, np.nan)
    for Y in list(range(first, yr.max() + 1)) + ([0] if last else []):
        j0 = int(np.flatnonzero(yr == Y)[0]) if Y else last + 1
        J = [j for j in range(max(12, j0 - lookback), j0 - k) if np.isfinite(m[:, j]).any()]
        te = np.flatnonzero(yr == Y) if Y else [sc.shape[1] - 1]
        if len(J) < 18:
            continue
        i, j = np.nonzero(np.isfinite(m[:, J]))
        X = np.column_stack([P["feats"][f][i, np.array(J)[j]] for f in names]).astype(np.float32)
        f, _ = fit(X, m[:, J][i, j], Y)
        for t in te:
            a = np.flatnonzero(P["ok"][:, t] & np.isfinite(sc[:, t]))
            if len(a) > 20:
                c = f(np.column_stack([P["feats"][q][a, t] for q in names]).astype(np.float32))
                b = sc[a, t]
                out[a, t] = (b - b.mean()) / (b.std() + 1e-12) + strength * (c - c.mean()) / (c.std() + 1e-12)
    return out


def monthly_ic(P, s, target, ok, lo="2011", hi="9999"):
    out = []
    for j, m in enumerate(P["months"]):
        if lo <= m <= hi:
            a = np.flatnonzero(ok[:, j] & np.isfinite(s[:, j]) & np.isfinite(P[target][:, j]))
            if len(a) >= 30:
                rk = lambda z: np.argsort(np.argsort(z))  # noqa: E731
                out.append((j, float(np.corrcoef(rk(s[a, j]), rk(P[target][a, j]))[0, 1])))
    return dict(out)


def helped(P, new, old, target, ok, lo="2011", hi="9999", block=6):
    """did the new way order the names better than the old way, month by month? -> gain, luck, months."""
    a, b = monthly_ic(P, new, target, ok, lo, hi), monthly_ic(P, old, target, ok, lo, hi)
    d = np.array([a[j] - b[j] for j in sorted(a) if j in b])
    if len(d) < 24:
        return None
    return {"gain": float(d.mean()), "luck": L.boot(d, block, 10000), "months": len(d), "new": float(np.mean([a[j] for j in a if j in b])), "old": float(np.mean([b[j] for j in a if j in b]))}


def common(P, sc, target, ok, last=12, share=.2):
    """what the wrong picks had in common, over the newest finished months: traits on which wrong and right picks differ most."""
    J = [j for j in range(sc.shape[1]) if np.isfinite(sc[:, j]).any() and np.isfinite(P[target][:, j]).any()][-last:]
    names, diff, wrong, right = list(P["feats"]), {}, 0, 0
    for j in J:
        a = np.flatnonzero(ok[:, j] & np.isfinite(sc[:, j]) & np.isfinite(P[target][:, j]))
        if len(a) < 30:
            continue
        r = P[target][a, j]
        o = np.argsort(-sc[a, j], kind="mergesort")[:max(5, int(len(a) * share))]
        bad = r[o] < np.median(r)
        wrong, right = wrong + int(bad.sum()), right + int((~bad).sum())
        for f in names:
            v = P["feats"][f][a[o], j]
            if np.isfinite(v[bad]).sum() > 2 and np.isfinite(v[~bad]).sum() > 2:
                diff.setdefault(f, []).append(float(np.nanmean(v[bad]) - np.nanmean(v[~bad])))
    t = {f: (np.mean(d), np.mean(d) / (np.std(d, ddof=1) + 1e-9) * np.sqrt(len(d))) for f, d in diff.items() if len(d) >= 6}
    top = sorted(t.items(), key=lambda z: -abs(z[1][1]))[:5]
    return {"wrong": wrong, "right": right, "months": len(J), "traits": [[f, round(float(d), 3), round(float(s), 1)] for f, (d, s) in top]}


def weights(P, sc, target, k, upto, lookback=LOOKBACK):
    """today's correction as plain weights: which traits to trust more (+) or less (-) than the picks have been doing."""
    m, names = miss(P, sc, target), list(P["feats"])
    J = [j for j in range(max(12, upto - lookback), upto - k + 1) if np.isfinite(m[:, j]).any()]
    if len(J) < 18:
        return None
    i, j = np.nonzero(np.isfinite(m[:, J]))
    _, w = C.fit_line(0.05)(np.column_stack([P["feats"][f][i, np.array(J)[j]] for f in names]), m[:, J][i, j])
    return dict(zip(names, (float(x) for x in w)))


def newest(P, sc, target, ok, k, n=8):
    """the newest finished picks held against what happened: the worst misses, the best hits and the best names passed over.
    Places only (100 = top of the group), never a price or a return."""
    import cross
    J = [j for j in range(P["last"] + 1) if np.isfinite(sc[:, j]).any() and np.isfinite(P[target][:, j]).any()]
    if not J:
        return None
    j = J[-1]
    a = ok & np.isfinite(sc) & np.isfinite(P[target])
    put, got = cross.places(sc[:, j:j + 1], a[:, j:j + 1])[:, 0], cross.places(P[target][:, j:j + 1], a[:, j:j + 1])[:, 0]
    i = np.flatnonzero(np.isfinite(put) & np.isfinite(got))
    row = lambda q: [[P["names"][x], P["title"][x], int(round(100 * put[x])), int(round(100 * got[x]))] for x in q]  # noqa: E731
    up, dn = i[put[i] >= .8], i[put[i] <= .2]
    return {"month": P["months"][j], "ahead": int((got[up] > .5).sum()), "picks": int(len(up)), "misses": row(up[np.argsort(got[up])][:n]), "hits": row(up[np.argsort(-got[up])][:n]), "passed": row(dn[np.argsort(-got[dn])][:n])}
