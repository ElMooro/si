"""What rising and falling orders said about later returns: held against history as it could be known at the time.

Each month-end t reads only figures already published then (`lag` months late).  Measured: the S&P 500 with dividends over the next 3, 6 and 12
months, and each country's own index.  Judged on 1996-2010 and since 2011 apart; `both` needs the same sign in both, t of 1 or more before and 2 since."""
import os
import sys

import numpy as np

sys.path[:0] = [os.path.dirname(os.path.abspath(__file__))]
import measure as M  # noqa: E402

HOR = (3, 6, 12)
ERA = {"old": ("1957-01", "1995-12"), "then": ("1996-01", "2010-12"), "since": ("2011-01", "2059-12")}


def nw(x, lag):
    """mean and its t, with the overlap of the windows counted"""
    x = x[np.isfinite(x)]
    n = len(x)
    if n < 24:
        return np.nan, np.nan
    e = x - x.mean()
    v = (e @ e) / n
    for k in range(1, lag + 1):
        v += 2 * (1 - k / (lag + 1)) * (e[k:] @ e[:-k]) / n
    return x.mean(), x.mean() / np.sqrt(max(v, 1e-12) / n)


def slope(x, y, lag):
    """per cent of return for one ordinary swing of the sign, its t (overlap counted), the plain correlation and the months"""
    ok = np.isfinite(x) & np.isfinite(y)
    x, y = x[ok], y[ok]
    n = len(x)
    if n < 48 or x.std() == 0:
        return None
    z = (x - x.mean()) / x.std()
    b = (z * y).mean()
    e = (y - y.mean() - b * z) * z
    v = (e @ e) / n
    for k in range(1, lag + 1):
        v += 2 * (1 - k / (lag + 1)) * (e[k:] @ e[:-k]) / n
    return b, b / np.sqrt(max(v, 1e-12) / n), float(np.corrcoef(x, y)[0, 1]), n


def ahead(px, h):
    """return over the next h months, per cent"""
    f = np.full(len(px), np.nan)
    with np.errstate(invalid="ignore", divide="ignore"):
        f[:-h] = 100 * (px[h:] / px[:-h] - 1)
    return f


def fell(day, months=6, by=.10):
    """1 where the S&P 500 stood 10% or more under that month's close at some close of the next six months"""
    ends, k = {}, sorted(day)
    v = np.array([day[x] for x in k])
    for i, x in enumerate(k):
        ends[x[:7]] = i
    out = np.full(M.N, np.nan)
    for m, i in ends.items():
        j = ends.get(M.month(M.at(m) + months))
        if j:
            out[M.at(m)] = float(v[i + 1:j + 1].min() <= v[i] * (1 - by))
    return out


def own_past(x, need=60, most=None):
    """how far from its own average to that month, in ordinary swings"""
    y = np.full(len(x), np.nan)
    ok = np.nonzero(np.isfinite(x))[0]
    if len(ok) < need:
        return y
    c, s, q = np.cumsum(x[ok]), None, np.cumsum(x[ok] ** 2)
    n = np.arange(1, len(ok) + 1)
    sd = np.sqrt(np.maximum(q / n - (c / n) ** 2, 1e-12))
    z = (x[ok] - c / n) / sd
    y[ok[need - 1:]] = z[need - 1:]
    return y


def forms(x, kind):
    """the three ways an orders figure can be read: how strong, whether it speeds up over three months, over a year"""
    r = M.reading(M.held(x) if M.gap(x) == 3 else x, "amt" if kind == "amt" else kind)
    return {"level": r, "turn3": r - M.ago(r, 3), "turn12": r - M.ago(r, 12)}


def verdict(a, b):
    if not a or not b:
        return "short"
    same = a[0] * b[0] > 0
    if same and abs(a[1]) >= 1 and abs(b[1]) >= 2:
        return "both"
    if abs(b[1]) >= 2:
        return "since"
    if abs(a[1]) >= 2:
        return "then"
    return "no"


def gauge(x, kind, lag, tr, falls):
    """one gauge against the S&P 500: for each form and era the slope and t at 3, 6, 12 months, and what followed when it was strong or weak"""
    out = {}
    F = {h: ahead(tr, h) for h in HOR}
    for f, s in forms(x, kind).items():
        z = M.ago(own_past(s), lag) if lag else own_past(s)
        row = {"h": {}, "up": {}}
        for e, (a, b) in ERA.items():
            i, j = M.at(a), M.at(b) + 1
            row["h"][e] = {h: slope(z[i:j], F[h][i:j], h - 1) for h in HOR}
            sg = M.ago(s, lag) if lag else s
            hi, lo = (sg[i:j] > 0), (sg[i:j] <= 0)
            k = np.isfinite(F[12][i:j]) & np.isfinite(sg[i:j])
            w = np.isfinite(falls[i:j]) & np.isfinite(sg[i:j])
            q = lambda c: [float(F[12][i:j][k & c].mean()), float((F[12][i:j][k & c] > 0).mean()), float(falls[i:j][w & c].mean()) if (w & c).any() else None, int((k & c).sum())] if (k & c).sum() >= 12 else None  # noqa: E731,B023
            row["up"][e] = [q(hi), q(lo)]
        row["v"] = {h: verdict(row["h"]["then"][h], row["h"]["since"][h]) for h in HOR}
        out[f] = row
    return out


def tide(x, kind, y, most=18):
    """how many months an orders figure runs ahead of another series' yearly change: the correlation at every lead from -6 to +18"""
    a, b = M.reading(x, kind), M.yoy(M.mean3(y))
    out = []
    for k in range(-6, most + 1):
        u = M.ago(a, k) if k > 0 else (np.r_[a[-k:], np.full(-k, np.nan)] if k < 0 else a)
        ok = np.isfinite(u) & np.isfinite(b)
        out.append([k, float(np.corrcoef(u[ok], b[ok])[0, 1]) if ok.sum() > 60 else None])
    return out


def recessions(x, kind, rec, below=0.0, lag=1, wait=3):
    """each recession: how many months before (or after) its first month the reading had been under `below` for `wait` months; false alarms apart"""
    r = M.reading(x, kind)
    ok = np.isfinite(r)
    under = np.where(ok, r < below, False)
    warn = np.array([bool(under[max(0, i - wait + 1):i + 1].all()) and i >= wait for i in range(len(r))])
    first = int(np.nonzero(ok)[0][0])
    starts = [i for i in range(1, len(rec)) if rec[i] == 1 and rec[i - 1] == 0 and i > first + 12]
    rows, used = [], set()
    # spells of warning
    spells, i = [], first
    while i < len(warn):
        if warn[i]:
            j = i
            while j + 1 < len(warn) and warn[j + 1]:
                j += 1
            if spells and i - spells[-1][1] <= 3:
                spells[-1][1] = j
            else:
                spells.append([i, j])
            i = j + 1
        else:
            i += 1
    for s in starts:
        e = next((k for k in range(s, len(rec)) if rec[k] == 0), len(rec))
        hit = [q for q in spells if q[0] + lag <= e and q[1] >= s - 12]
        if hit:
            used.update(tuple(q) for q in hit)
            rows.append([M.month(s), int(s - (hit[0][0] + lag)) if hit[0][0] >= s - 24 else 24])
        else:
            rows.append([M.month(s), None])
    end = M.last(r)
    false = [M.month(q[0] + lag) for q in spells if tuple(q) not in used and q[1] < end - 12 and not np.nansum(rec[q[0]:q[0] + 13])]
    return {"rows": rows, "false": false, "on": bool(warn[end])}


def rank(x):
    ok = np.isfinite(x)
    r = np.full(len(x), np.nan)
    if ok.sum() > 1:
        u, i, n = np.unique(x[ok], return_inverse=True, return_counts=True)
        r[ok] = ((np.cumsum(n) - n) + (n - 1) / 2)[i] / (ok.sum() - 1)
    return r


def across(X, F, h, need=8):
    """countries (or industries) ordered by a sign each month: rank link with what followed, best third less worst third"""
    out = {}
    T = len(X)
    ic, gap = np.full(T, np.nan), np.full(T, np.nan)
    for t in range(T):
        ok = np.isfinite(X[t]) & np.isfinite(F[t])
        if ok.sum() < need:
            continue
        a, f = rank(X[t][ok]), F[t][ok]
        if np.nanstd(a) == 0:
            continue
        ic[t] = np.corrcoef(a, rank(f))[0, 1]
        gap[t] = f[a >= 2 / 3].mean() - f[a <= 1 / 3].mean()
    for e, (a, b) in ERA.items():
        i, j = M.at(a), min(M.at(b) + 1, T)
        k = ic[i:j]
        if np.isfinite(k).sum() >= 48:
            m, t = nw(k, h - 1)
            g, tg = nw(gap[i:j], h - 1)
            out[e] = [float(m), float(t), float(g), float(tg), int(np.isfinite(k).sum())]
    return out


def luck(Z, F, draws=200, seed=7):
    """how often signs that know nothing do as well: every gauge slid along time by the same random stretch, its link with the S&P 500 judged the same way.
    Z {name: (sign lined up with the month it is known)}, F {horizon: return ahead} -> (how many held in both halves, the usual number by luck, share of draws with as many)"""
    rng = np.random.default_rng(seed)

    def count(shift):
        n = 0
        for z in Z.values():
            k = np.nonzero(np.isfinite(z))[0]
            a, b = k[0], k[-1] + 1
            w = z.copy()
            if shift:
                w[a:b] = np.roll(z[a:b], int(shift * (b - a)))
            for h, f in F.items():
                q = [slope(w[M.at(x):M.at(y) + 1], f[M.at(x):M.at(y) + 1], h - 1) for x, y in (ERA["then"], ERA["since"])]
                n += verdict(*q) == "both"
        return n
    real = count(0)
    by = np.array([count(s) for s in rng.uniform(.08, .92, draws)])
    return real, float(by.mean()), float((by >= real).mean())
