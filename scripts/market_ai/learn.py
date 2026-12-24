"""learn - the methods the market AI may use, and the only way they are judged: each year is predicted by a version that had
seen nothing from that year or after, with the overlap between the last lessons and the first test cut out."""
from __future__ import annotations

import warnings

import numpy as np

import series as Q

warnings.filterwarnings("ignore")
FIRST_RAW, FIRST_ODDS, UNSEEN = 2000, 2003, 2011      # raw scores from, odds from (dev years), and the years never used to choose


def years(days):
    return np.array([int(Q.ds(d)[:4]) for d in days])


# ---------------------------------------------------------------- methods: fit(X, y, seed) -> score(X)
def _fill(X):
    return np.nan_to_num(np.asarray(X, dtype=np.float64), nan=0.0)


def ridge(lam):
    """every reading at once, each with a small weight (dual form, so thousands of readings cost nothing extra)."""
    def fit(X, y, seed=0):
        X = _fill(X)
        mu, ym = X.mean(0), y.mean()
        Z = (X - mu).astype(np.float32)
        K = (Z @ Z.T).astype(np.float64)
        a = np.linalg.solve(K + lam * np.trace(K) / len(y) * np.eye(len(y)), y - ym)
        w = Z.T @ a
        f = lambda N: (_fill(N) - mu) @ w + ym  # noqa: E731
        f.w, f.mu, f.ym = w, mu, float(ym)
        return f
    return fit


def screen(X, y, k):
    """the k readings that moved most with the outcome inside the lesson years (never outside them)."""
    Z = _fill(X)
    with np.errstate(all="ignore"):
        c = np.abs((Z - Z.mean(0)).T @ (y - y.mean())) / (Z.std(0) * len(y) + 1e-9)
    c[~np.isfinite(c)] = 0
    return np.sort(np.argsort(-c)[:k])


def trees(leaves=6, rounds=160, rate=0.03, child=60, cols=0.25, objective="regression"):
    """many small decision trees, each correcting the last (LightGBM), kept shallow because markets repeat little."""
    def fit(X, y, seed=0):
        import lightgbm as lgb
        ix = screen(X, y, 250) if X.shape[1] > 400 else np.arange(X.shape[1])
        X = np.asarray(X)[:, ix]
        p = dict(objective=objective, num_leaves=leaves, learning_rate=rate, min_child_samples=min(child, max(10, len(y) // 12)), feature_fraction=cols, bagging_fraction=0.7,
                 bagging_freq=1, lambda_l2=20.0, verbosity=-1, seed=seed, num_threads=1, deterministic=True, force_row_wise=True, max_bin=63)
        b = lgb.train(p, lgb.Dataset(np.asarray(X, dtype=np.float32), label=y), num_boost_round=rounds)
        f = lambda N: b.predict(np.asarray(N, dtype=np.float32)[:, ix])  # noqa: E731
        f.booster, f.ix = b, ix
        return f
    return fit


def blend(*fits):
    """the average of several methods, each put on the same scale by its own fitted spread."""
    def fit(X, y, seed=0):
        fs = [g(X, y, seed + i) for i, g in enumerate(fits)]
        sc = [(lambda z: (z.mean(), z.std() + 1e-12))(f(X)) for f in fs]
        g = lambda N: np.mean([(f(N) - m) / s for f, (m, s) in zip(fs, sc)], axis=0)  # noqa: E731
        g.parts, g.sc = fs, [(float(m), float(s)) for m, s in sc]
        return g
    return fit


METHODS = {"all readings, small weights": ridge(3.0), "all readings, tiny weights": ridge(30.0), "small trees": trees(), "both together": blend(ridge(10.0), trees())}


# ---------------------------------------------------------------- walking forward
def walk(X, y, days, h, fit, first=FIRST_RAW, last=None, min_rows=300, every=1, groups=None):
    """raw score of every row from `first` on, each year's rows scored by a fit on rows whose outcome was known before it began."""
    yr = years(days)
    out = np.full(len(y), np.nan)
    ok = np.isfinite(y)
    for Y in range(first, (last or int(yr.max())) + 1, every):
        cut = Q.dn("%d-01-01" % Y)
        tr = ok & (days + h < cut)
        te = (yr >= Y) & (yr < Y + every)
        if tr.sum() < min_rows or not te.any() or np.std(y[tr]) == 0:
            continue
        out[te] = fit(X[tr], y[tr], Y)(X[te])
    return out


def logit(s, y, l2=1.0, iters=40):
    """y in {0,1} on a scaled score, slope pulled toward zero (a useless score ends at the plain base rate)."""
    a, b = np.log((y.mean() + 1e-6) / (1 - y.mean() + 1e-6)), 0.0
    for _ in range(iters):
        p = 1 / (1 + np.exp(-(a + b * s)))
        w = p * (1 - p) + 1e-9
        ga, gb = (y - p).sum(), ((y - p) * s).sum() - l2 * b
        haa, hab, hbb = w.sum(), (w * s).sum(), (w * s * s).sum() + l2
        d = haa * hbb - hab * hab
        a, b = a + (hbb * ga - hab * gb) / d, b + (haa * gb - hab * ga) / d
    return a, max(b, 0.0)       # a score that worked backwards so far is ignored, never flipped


def calibrate(score, event, ok, overlap):
    """how a score has read so far -> the four numbers that turn it into odds, and the plain base rate; None with too little to go on."""
    tr = ok & np.isfinite(score) & np.isfinite(event)
    if tr.sum() < 60 or not np.isfinite(event[ok]).any():
        return None
    m, s = float(score[tr].mean()), float(score[tr].std() + 1e-12)
    a, b = logit((score[tr] - m) / s, event[tr], l2=1.0 * overlap)
    return {"m": m, "s": s, "a": float(a), "b": float(b), "base": float(np.nanmean(event[ok])), "n": int(tr.sum())}


def to_odds(cal, score):
    return 1 / (1 + np.exp(-(cal["a"] + cal["b"] * np.clip((np.asarray(score) - cal["m"]) / cal["s"], -3, 3))))


def better(p, q, event, days, lo, hi, block):
    """is p nearer the truth than q? -> (average gain, chance that it is luck, how many days)."""
    yr = years(days)
    m = np.isfinite(p) & np.isfinite(q) & np.isfinite(event) & (yr >= lo) & (yr <= hi)
    if m.sum() < 60:
        return None
    g = (q[m] - event[m]) ** 2 - (p[m] - event[m]) ** 2
    return {"gain": float(g.mean()), "luck": boot(g, block), "n": int(m.sum())}


def odds(score, event, days, h, overlap, first=FIRST_ODDS):
    """turn raw scores into odds using only earlier years' scores and outcomes. overlap: how many rows tell the same story."""
    yr = years(days)
    p, base = np.full(len(score), np.nan), np.full(len(score), np.nan)
    for Y in range(first, int(yr.max()) + 1):
        tr = np.isfinite(score) & np.isfinite(event) & (days + h < Q.dn("%d-01-01" % Y))
        te = (yr == Y) & np.isfinite(score)
        if tr.sum() < 60 or not te.any():
            continue
        m, s = score[tr].mean(), score[tr].std() + 1e-12
        a, b = logit((score[tr] - m) / s, event[tr], l2=1.0 * overlap)
        p[te] = 1 / (1 + np.exp(-(a + b * np.clip((score[te] - m) / s, -3, 3))))
    for Y in range(first, int(yr.max()) + 1):
        tr = np.isfinite(event) & (days + h < Q.dn("%d-01-01" % Y))
        if tr.sum() > 60:
            base[yr == Y] = event[tr].mean()
    return p, base


# ---------------------------------------------------------------- judging
def brier(p, y):
    return float(np.mean((p - y) ** 2))


def boot(d, block, n=2000, seed=7):
    """chance that an average gain this large is luck: whole blocks of neighbouring weeks redrawn, centred on no gain."""
    d = np.asarray(d, dtype=float)
    if len(d) < 3 * block:
        return None
    r = np.random.default_rng(seed)
    k = int(np.ceil(len(d) / block))
    st = r.integers(0, len(d) - block + 1, size=(n, k))
    c = np.append(0, np.cumsum(d - d.mean()))
    m = (c[st + block] - c[st]).sum(1) / (k * block)
    return float((np.sum(m >= d.mean()) + 1) / (n + 1))


def auc(p, y):
    a, b = p[y == 1], p[y == 0]
    if not len(a) or not len(b):
        return None
    o = np.argsort(np.concatenate([a, b]), kind="mergesort")
    v = np.concatenate([a, b])[o]
    rk = np.empty(len(v))
    i = 0
    while i < len(v):
        j = i
        while j + 1 < len(v) and v[j + 1] == v[i]:
            j += 1
        rk[i:j + 1] = (i + j) / 2 + 1
        i = j + 1
    ranks = np.empty(len(v))
    ranks[o] = rk
    return float((ranks[:len(a)].sum() - len(a) * (len(a) + 1) / 2) / (len(a) * len(b)))


def judge_odds(p, base, event, days, lo, hi, block, n=2000):
    """odds against the plain base rate, on the years lo..hi."""
    yr = years(days)
    m = np.isfinite(p) & np.isfinite(base) & np.isfinite(event) & (yr >= lo) & (yr <= hi)
    if m.sum() < 60:
        return None
    P, B, E = p[m], base[m], event[m]
    gain = (B - E) ** 2 - (P - E) ** 2
    return {"n": int(m.sum()), "rate": float(E.mean()), "brier": brier(P, E), "brier_base": brier(B, E), "skill": float(1 - brier(P, E) / max(brier(B, E), 1e-9)),
            "auc": auc(P, E), "luck": boot(gain, block, n)}
