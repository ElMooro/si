"""Season test on companies as they were (Khalid, 2026-12-30: "tracks stocks and etfs seasonality and how much they pump or dump during that season").

Each month since 2008 every US company that was then among the 1,500 largest (failed ones included) and every plain ETF then trading over
$5M a day is given a label from its OWN earlier years only: what it did in this calendar month against its ordinary month.  Then the month
it had not seen is looked at.  Reads the private Sharadar month ends (his personal licence); only sums leave this file, never a name."""
from __future__ import annotations

import re

import numpy as np

KEEP = ("Domestic Common Stock", "Domestic Common Stock Primary Class")
GEARED = re.compile(r"\b(\d(\.\d+)?x|ultrapro|ultrashort|inverse|leveraged|bull|bear|short)\b|\bultra\b|\bvix\b|volatility", re.I)
MIN_YEARS, LARGEST, FUND_DV = 10, 1500, 5e6


def months_between(a, b):
    y, m = int(a[:4]), int(a[5:7])
    out = []
    while "%04d-%02d" % (y, m) <= b:
        out.append("%04d-%02d" % (y, m))
        m += 1
        if m == 13:
            y, m = y + 1, 1
    return out


def matrix(book, names, months):
    """total-return month closes -> [name, month] returns; a month needs a close in the month before it"""
    at = {m: i for i, m in enumerate(months)}
    P = np.full((len(names), len(months)), np.nan)
    V = np.full_like(P, np.nan)
    for i, t in enumerate(names):
        for m, v in book[t].items():
            j = at.get(m)
            if j is not None and v and v[1] and v[1] > 0:
                P[i, j] = v[1]
                if len(v) > 2 and v[2]:
                    V[i, j] = v[2]
    R = np.full_like(P, np.nan)
    R[:, 1:] = P[:, 1:] / P[:, :-1] - 1
    R[np.abs(R) > 4] = np.nan                      # a five-fold month is a bad print or a reverse split nobody recorded
    return R, V


def features(R, t):
    """what was known before month t: the same calendar month in earlier years against the name's ordinary month"""
    past = R[:, :t]
    n_all = np.sum(~np.isnan(past), axis=1)
    usual = np.where(n_all > 0, np.nansum(past, axis=1) / np.maximum(n_all, 1), np.nan)
    cols = list(range(t - 12, -1, -12))            # newest year first
    H = R[:, cols]
    D = H - usual[:, None]
    ok = ~np.isnan(D)
    n = ok.sum(1)
    D0 = np.where(ok, D, 0.0)
    rank = np.cumsum(ok, axis=1)                   # 1 = the newest year it has
    late = ok & (rank <= (n // 2)[:, None])
    early = ok & ~late

    def tstat(mask):
        k = mask.sum(1)
        with np.errstate(all="ignore"):
            mean = (D0 * mask).sum(1) / k
            sd = np.sqrt(np.maximum(((D0 - mean[:, None]) ** 2 * mask).sum(1) / (k - 1), 1e-12))
            return mean, mean / (sd / np.sqrt(k)), k
    m, tt, _ = tstat(ok)
    _, t1, _ = tstat(early)
    _, t2, _ = tstat(late)
    up = np.where(n > 0, ((H > 0) & ok).sum(1) / np.maximum(n, 1), np.nan)
    return {"n": n, "mean": m, "t": tt, "t1": t1, "t2": t2, "up": up, "usual": usual}


BUCKETS = (("t over 3", lambda f: f["t"] >= 3), ("t 2 to 3", lambda f: (f["t"] >= 2) & (f["t"] < 3)), ("t 1 to 2", lambda f: (f["t"] >= 1) & (f["t"] < 2)),
           ("middle", lambda f: np.abs(f["t"]) < 1), ("t -1 to -2", lambda f: (f["t"] <= -1) & (f["t"] > -2)),
           ("t -2 to -3", lambda f: (f["t"] <= -2) & (f["t"] > -3)), ("t under -3", lambda f: f["t"] <= -3),
           ("A up: both halves 1.0", lambda f: (f["t1"] >= 1) & (f["t2"] >= 1)), ("A down", lambda f: (f["t1"] <= -1) & (f["t2"] <= -1)),
           ("B up: both halves 1.3", lambda f: (f["t1"] >= 1.3) & (f["t2"] >= 1.3)), ("B down", lambda f: (f["t1"] <= -1.3) & (f["t2"] <= -1.3)),
           ("C up: both halves 1.7", lambda f: (f["t1"] >= 1.7) & (f["t2"] >= 1.7)), ("C down", lambda f: (f["t1"] <= -1.7) & (f["t2"] <= -1.7)),
           ("D up: t 2.5 and halves 1", lambda f: (f["t"] >= 2.5) & (f["t1"] >= 1) & (f["t2"] >= 1)), ("D down", lambda f: (f["t"] <= -2.5) & (f["t1"] <= -1) & (f["t2"] <= -1)),
           ("E up: t 2, one half only", lambda f: (f["t"] >= 2) & ((f["t1"] < 1) | (f["t2"] < 1))), ("E down", lambda f: (f["t"] <= -2) & ((f["t1"] > -1) | (f["t2"] > -1))))


def tstat(x):
    x = np.asarray([v for v in x if v == v])
    return None if len(x) < 8 or x.std(ddof=1) == 0 else round(float(x.mean() / (x.std(ddof=1) / np.sqrt(len(x)))), 2)


def walk(R, member, sp, months, first, buckets=BUCKETS, min_years=MIN_YEARS):
    """per bucket and month: names, average move, against all names of that month, share up, share ahead of the middle name"""
    out = {b: [] for b, _ in buckets}
    field = []
    for t in range(months.index(first), len(months)):
        f = features(R, t)
        use = member[:, t - 1] & (f["n"] >= min_years) & ~np.isnan(R[:, t])
        if use.sum() < 40:
            continue
        r = R[:, t]
        avg, mid = float(r[use].mean()), float(np.median(r[use]))
        field.append((months[t], int(use.sum()), avg, float((r[use] > 0).mean()), sp.get(months[t])))
        for b, rule in buckets:
            with np.errstate(all="ignore"):
                k = use & rule(f)
            if k.sum():
                own = r[k] - f["usual"][k]
                out[b].append((months[t], int(k.sum()), float(r[k].mean()), float(r[k].mean() - avg), float((r[k] > 0).mean()), float((r[k] > mid).mean()), float(own.mean()), float(f["mean"][k].mean())))
    return out, field


def table(out, field, a="0000", b="9999"):
    F = {m: x for m, *x in field if a <= m <= b}
    rows = [{"bucket": "all names", "months": len(F), "names": int(np.mean([x[0] for x in F.values()])), "avg": round(100 * float(np.mean([x[1] for x in F.values()])), 2), "up": round(100 * float(np.mean([x[2] for x in F.values()])), 1)}]
    for k, v in out.items():
        v = [x for x in v if a <= x[0] <= b]
        if not v:
            continue
        w = np.array([x[1] for x in v], float)
        W = lambda j: float(np.sum(w * np.array([x[j] for x in v])) / w.sum())  # noqa: E731,B023
        rows.append({"bucket": k, "months": len(v), "cases": int(w.sum()), "avg": round(100 * W(2), 2), "vs_all": round(100 * W(3), 2), "t": tstat([x[3] for x in v]),
                     "up": round(100 * W(4), 1), "ahead": round(100 * W(5), 1), "expected": round(100 * W(7), 2)})
    return rows
