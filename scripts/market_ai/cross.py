"""cross - which stocks or funds beat the rest of their group over the next month or three: learned from every earlier month,
judged on months never seen, after trading costs, against buying them all and against plain momentum."""
from __future__ import annotations

import numpy as np

import learn as L
import store as S

import strict_test as ST  # noqa: E402  (the system's own bar for back tests)

MOM = "12-month momentum (last month left out)"


def table(P, target):
    """long form: one row per name and month in the running."""
    j, i = np.nonzero(P["ok"].T)
    F = np.column_stack([P["feats"][k][i, j] for k in P["feats"]]).astype(np.float32)
    y = P[target][i, j]
    r = np.full(P["ok"].shape, np.nan)
    ok = P["ok"] & np.isfinite(P[target])
    import stocks
    r = stocks.rank(P[target], ok)[i, j]
    return F, r, y, i, j


def fit_trees(leaves=16, rounds=250, rate=0.03, child=800, cols=0.4, mono=None):
    def fit(X, y, seed=0, threads=4):
        import lightgbm as lgb
        p = dict(objective="regression", num_leaves=leaves, learning_rate=rate, min_child_samples=min(child, len(y) // 50), feature_fraction=cols, bagging_fraction=0.6, bagging_freq=1,
                 lambda_l2=50.0, verbosity=-1, seed=seed, num_threads=threads, deterministic=True, force_row_wise=True, max_bin=63)
        b = lgb.train(p, lgb.Dataset(X, label=y), num_boost_round=rounds)
        f = b.predict
        return f, b
    return fit


def fit_line(lam=0.02):
    def fit(X, y, seed=0, threads=4):
        X = np.nan_to_num(X.astype(np.float64))
        G = X.T @ X / len(y)
        w = np.linalg.solve(G + lam * np.eye(X.shape[1]), X.T @ y / len(y))
        return (lambda N: np.nan_to_num(np.asarray(N, dtype=np.float64)) @ w), w
    return fit


def fit_both():
    a, b = fit_line(), fit_trees()

    def fit(X, y, seed=0, threads=4):
        f, w = a(X, y, seed)
        g, m = b(X, y, seed, threads)
        sf, sg = np.std(f(X)) + 1e-12, np.std(g(X)) + 1e-12
        return (lambda N: f(N) / sf + g(N) / sg), (w, m)
    return fit


METHODS = {"weights": fit_line(), "trees": fit_trees(), "both": fit_both()}


def walk(P, target, fit, first=2003, k=1, lookback=None):
    """score of every name and month from `first` on; each year scored by lessons whose outcomes were known before it began."""
    F, r, y, i, j = table(P, target)
    yr = np.array([int(m[:4]) for m in P["months"]])
    out = np.full(P["ok"].shape, np.nan)
    for Y in range(first, yr.max() + 1):
        j0 = int(np.flatnonzero(yr == Y)[0])
        tr = np.isfinite(r) & (j + k <= j0 - 1 + 0) & (j >= 12)
        if lookback:
            tr &= j >= j0 - lookback
        te = yr[j] == Y
        if tr.sum() < 3000 or not te.any():
            continue
        f, _ = fit(F[tr], r[tr], Y)
        out[i[te], j[te]] = f(F[te])
    return out


def judge(P, score, target="fwd1", group=None, kind="stocks", lo="2011-01", hi="9999", top=0.2, most=None):
    """monthly record of the top (and bottom) share of the group by score, against the whole group held equally."""
    ok = P["ok"] if group is None else group
    ic, rows, low, spread, beat = [], [], [], [], []
    for j, m in enumerate(P["months"]):
        if not lo <= m <= hi:
            continue
        a = np.flatnonzero(ok[:, j] & np.isfinite(score[:, j]) & np.isfinite(P[target][:, j]))
        if len(a) < 30:
            continue
        s, f = score[a, j], P[target][a, j]
        n = max(5, int(len(a) * top)) if not most else most
        o = np.argsort(-s, kind="mergesort")
        ic.append(np.corrcoef(np.argsort(np.argsort(s)), np.argsort(np.argsort(f)))[0, 1])
        T, B = a[o[:n]], a[o[-n:]]
        rows.append((m, [P["names"][x] for x in T], float(P[target][T, j].mean()), float(f.mean())))
        low.append((m, [P["names"][x] for x in B], float(P[target][B, j].mean()), float(f.mean())))
        spread.append(P[target][T, j].mean() - P[target][B, j].mean())
        beat.append(float(np.mean(P[target][T, j] > np.median(f))))
    if len(ic) < 12:
        return None
    t = lambda x: float(np.mean(x) / np.std(x, ddof=1) * np.sqrt(len(x)))  # noqa: E731
    out = {"months": len(ic), "ic": float(np.mean(ic)), "ic_t": t(ic), "spread_m": float(np.mean(spread)), "spread_t": t(spread), "beat": float(np.mean(beat))}
    if target == "fwd1":
        a, b = ST.net_months(rows, kind), ST.net_months(low, kind, costs=False)
        out.update(top=ST.period(a, lo, "9999"), low=ST.period(b, lo, "9999"))
    return out


def line(x):
    if not x:
        return "none"
    s = "n%3d ic %+.4f t%5.1f | top-low %+.2f%%/m t%5.1f | beats median %.1f%%" % (x["months"], x["ic"], x["ic_t"], 100 * x["spread_m"], x["spread_t"], 100 * x["beat"])
    if x.get("top"):
        s += " | top %.1f%% all %.1f%% t%s worst %.0f%%/%.0f%% turn %.2f | low %.1f%%" % (100 * x["top"]["net_ann"], 100 * x["top"]["base_ann"], x["top"]["t"], 100 * x["top"]["net_worst"], 100 * x["top"]["base_worst"], x["top"]["turnover_m"], 100 * x["low"]["net_ann"])
    return s
