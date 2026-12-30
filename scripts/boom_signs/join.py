"""The signs joined into one score per industry, three ways, each using at every date only what was known then.

plain   every sign with the direction economics gives it, by family, families counting the same (nothing fitted)
kept    the same, but a sign counts only while its own record so far supports it (link with t above 1 on results already in)
fitted  a ridge line through all signs' ranks, learned again every January on results already in
The way is picked on 2003-2010 and judged on 2011 onward."""
import numpy as np

import study as Y

# family -> {sign: direction}; the direction comes from what the sign means, not from the results
FAMILY = {
    "orders": {"own:orders_yoy": 1, "own:backlog_yoy": 1, "own:book_to_bill": 1, "own:shipments_yoy": 1, "now:what_drives_it": 1, "now:what_drives_it_6m": 1},
    "price": {"now:price_yoy": 1, "own:price_yoy": 1, "now:price_3m": 1, "own:price_less_cost": 1},
    "room": {"now:new_capacity": -1, "own:new_capacity": -1, "now:capex_yoy": -1, "now:assets_yoy": -1, "now:shares_mid": -1, "now:inv_yoy": -1, "own:stock_to_sales_chg": -1, "own:stock_less_sales": -1},
    "customers": {"now:customers_return_1m": 1, "now:customers_return_6m": 1, "now:customers_faster": 1, "own:customers_sales": 1},
    "sales": {"own:breadth_faster": 1, "own:sales_faster": 1, "now:gross_margin_chg": 1, "now:op_margin_chg": 1, "own:sales_yoy": 1},
    "stocks": {"now:return_1m": 1, "now:return_6m": 1, "now:return_12m": 1},
}


def ranks(X):
    return np.array([Y.rank(x) for x in X])


def mean_of(L):
    with np.errstate(all="ignore"):
        return np.nanmean(np.array(L), 0) if L else None


def plain(R, fams=FAMILY, need=3, keep=None):
    """mean of the families' mean ranks (0 to 1); an industry needs some families"""
    out = []
    for f, q in fams.items():
        L = []
        for k, d in q.items():
            x = R[k] if d > 0 else 1 - R[k]
            if keep is not None:
                x = np.where(keep[k][:, None], x, np.nan)
            L.append(x)
        out.append(mean_of(L))
    A = np.array(out)
    n = (~np.isnan(A)).sum(0)
    return np.where(n >= need, mean_of(out), np.nan)


def record_so_far(T, X, d, h=6, least=36):
    """True in the months when the sign's own link, on returns already complete, has the right direction with t above 1"""
    ic = T.one(X, h)["ic"] * d
    ok = np.zeros(len(ic), bool)
    for t in range(len(ic)):
        x = ic[:max(0, t - h + 1)]
        x = x[~np.isnan(x)]
        if len(x) >= least:
            ok[t] = Y.nw(x, h - 1)[1] > 1
    return ok


def fitted(T, R, months, h=6, lam=300., start="2003-01", signs=None):
    """ridge on centred ranks (blank = middle), target = rank of the next h months; learned again each January"""
    K = signs or [k for q in FAMILY.values() for k in q]
    Z = np.stack([np.nan_to_num(R[k], nan=.5) - .5 for k in K], -1)
    F = ranks(T.F[h]) - .5
    some = np.isfinite(np.stack([R[k] for k in K], -1)).sum(-1) >= 6
    out, w = np.full(F.shape, np.nan), None
    for t in range(len(months)):
        if months[t] >= start and (w is None or months[t].endswith("-01")):
            m = np.zeros(len(months), bool)
            m[:t - h + 1] = True
            ok = m[:, None] & some & np.isfinite(F)
            A, y = Z[ok], F[ok]
            w = np.linalg.solve(A.T @ A + lam * np.eye(len(K)), A.T @ y)
        if w is not None:
            out[t] = np.where(some[t], Z[t] @ w, np.nan)
    return out, dict(zip(K, w))


def owned(score, ret, sp, months, a, b, n=10, low=False, least=None):
    """own the n industries with the best (or worst) score, equal parts, looked at again each month: yearly return, S&P 500's, all industries', worst fall, share replaced"""
    r, s, al, turn, old = [], [], [], [], set()
    for t in range(len(months) - 1):
        if not a <= months[t + 1] <= b:
            continue
        ok = np.nonzero(~np.isnan(score[t]) & ~np.isnan(ret[t + 1]))[0]
        if len(ok) < 3 * n:
            continue
        o = ok[np.argsort(score[t][ok])]
        k = o[:n] if low else o[-n:]
        r.append(ret[t + 1][k].mean())
        s.append(sp[t + 1])
        al.append(ret[t + 1][ok].mean())
        turn.append(1 - len(old & set(k)) / n if old else 0)
        old = set(k)
    r, s, al = map(np.array, (r, s, al))
    y = lambda x: float(np.prod(1 + x) ** (12 / len(x)) - 1)  # noqa: E731
    c = np.cumprod(1 + r)
    sc = np.cumprod(1 + s)
    d = r - s
    return dict(year=y(r), sp=y(s), all=y(al), fall=float((c / np.maximum.accumulate(c) - 1).min()), sp_fall=float((sc / np.maximum.accumulate(sc) - 1).min()), swings=float(r.std() * 12 ** .5), sp_swings=float(s.std() * 12 ** .5),
                t=float(d.mean() / d.std() * len(d) ** .5), t_all=float((r - al).mean() / (r - al).std() * len(d) ** .5), turn=float(np.mean(turn)), months=len(r))


def ways(T, X, months):
    R = {k: ranks(X[k]) for q in FAMILY.values() for k in q}
    keep = {k: record_so_far(T, X[k], d) for q in FAMILY.values() for k, d in q.items()}
    S = {"plain": plain(R), "kept": plain(R, need=2, keep=keep)}
    phys = {f: FAMILY[f] for f in ("orders", "price", "room", "customers", "sales")}
    S["plain, no stock prices"] = plain(R, phys)
    S["fitted 6m"], w6 = fitted(T, R, months, 6)
    S["fitted 12m"], w12 = fitted(T, R, months, 12)
    S["stock returns alone"] = plain(R, {"stocks": FAMILY["stocks"]}, need=1)
    for f in FAMILY:
        S["family " + f] = plain(R, {f: FAMILY[f]}, need=1)
    return S, R, keep, (w6, w12)
