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
    "stocks": {"now:return_1m": 1, "now:return_6m": 1, "now:return_12m": 1, "now:near_high": 1, "now:above_average": 1},
}


# every sign tried, those that did nothing included, in the direction economics gives it: the check that the choice above isn't what makes it work
ALL = {
    "orders": dict(FAMILY["orders"], **{"now:orders_yoy": 1, "now:orders_turn": 1, "own:orders_turn": 1, "now:backlog_yoy": 1, "now:backlog_months_chg": 1, "own:backlog_months_chg": 1, "now:book_to_bill": 1,
                                        "now:shipments_yoy": 1, "now:output_yoy": 1, "own:output_yoy": 1, "now:output_turn": 1, "own:output_turn": 1, "now:capacity_use": 1, "own:capacity_use": 1,
                                        "now:capacity_use_chg": 1, "own:capacity_use_chg": 1}),
    "price": dict(FAMILY["price"], **{"own:price_3m": 1, "now:price_less_cost": 1, "now:cost_yoy": -1, "own:cost_yoy": -1, "now:cost_3m": -1, "own:cost_3m": -1, "now:metal_bill": -1, "own:metal_bill": -1}),
    "room": dict(FAMILY["room"], **{"own:capex_yoy": -1, "now:capex_to_sales_chg": -1, "own:capex_to_sales_chg": -1, "own:assets_yoy": -1, "own:shares_mid": -1, "own:inv_yoy": -1, "now:stock_to_sales_chg": -1,
                                    "now:stock_less_sales": -1, "now:inv_minus_sales_mid": -1, "own:inv_minus_sales_mid": -1, "now:listed_3y": -1, "own:listed_3y": -1, "now:recv_yoy": -1, "own:recv_yoy": -1}),
    "customers": dict(FAMILY["customers"], **{"now:customers_sales": 1, "own:customers_faster": 1, "now:customers_capex": 1, "own:customers_capex": 1, "now:customers_stock": -1, "own:customers_stock": -1,
                                              "now:suppliers_sales": 1, "own:suppliers_sales": 1, "now:suppliers_return_1m": 1, "now:suppliers_return_6m": 1}),
    "sales": dict(FAMILY["sales"], **{"now:sales_yoy": 1, "now:sales_faster": 1, "now:sales_mid": 1, "own:sales_mid": 1, "now:breadth_faster": 1, "now:breadth_growing": 1, "own:breadth_growing": 1,
                                      "own:gross_margin_chg": 1, "own:op_margin_chg": 1, "now:rnd_yoy": 1, "own:rnd_yoy": 1, "now:breadth_profit": 1, "own:breadth_profit": 1, "now:sales_yield": 1, "own:sales_yield": 1}),
    "stocks": dict(FAMILY["stocks"], **{"now:return_4y_before": -1}),
}
ALL["sales"].update({"now:hiring_yoy": 1, "own:hiring_yoy": 1, "now:hiring_turn": 1, "own:hiring_turn": 1, "now:insiders_buying": 1})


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


def owned(score, ret, sp, months, a, b, n=10, low=False, cost=0., stay=None, every=1, years=False):
    """own the n industries with the best (or worst) score, equal parts, looked at again each month: yearly return, S&P 500's, all industries', worst fall, share replaced.
    cost = lost on each side of a trade; stay = an industry is kept while it is among the best `stay`; every = months between looks"""
    r, s, al, turn, old, yr = [], [], [], [], set(), []
    for t in range(len(months) - 1):
        if not a <= months[t + 1] <= b:
            continue
        ok = np.nonzero(~np.isnan(score[t]) & ~np.isnan(ret[t + 1]))[0]
        if len(ok) < 3 * n:
            continue
        o = ok[np.argsort(score[t][ok])]
        o = o if low else o[::-1]
        if old and every > 1 and (len(r) % every):
            k = np.array([x for x in old if x in set(ok)])
        else:
            k = o[:n]
            if stay and old:
                held = [x for x in o[:stay] if x in old][:n]
                k = np.array(held + [x for x in o if x not in set(held)][:n - len(held)])
        new = 1 - len(old & set(k)) / len(k) if old else 1
        r.append(ret[t + 1][k].mean() - 2 * new * cost * (-1 if low else 1))
        yr.append(months[t + 1][:4])
        s.append(sp[t + 1])
        al.append(ret[t + 1][ok].mean())
        turn.append(new if old else 0)
        old = set(k)
    r, s, al = map(np.array, (r, s, al))
    y = lambda x: float(np.prod(1 + x) ** (12 / len(x)) - 1)  # noqa: E731
    c = np.cumprod(1 + r)
    sc = np.cumprod(1 + s)
    d = r - s
    return dict(year=y(r), sp=y(s), all=y(al), fall=float((c / np.maximum.accumulate(c) - 1).min()), sp_fall=float((sc / np.maximum.accumulate(sc) - 1).min()), swings=float(r.std() * 12 ** .5), sp_swings=float(s.std() * 12 ** .5),
                t=float(d.mean() / d.std() * len(d) ** .5), t_all=float((r - al).mean() / (r - al).std() * len(d) ** .5), turn=float(np.mean(turn)), months=len(r),
                **({"by": {q: (float(np.prod(1 + r[np.array(yr) == q]) - 1), float(np.prod(1 + s[np.array(yr) == q]) - 1)) for q in sorted(set(yr))}} if years else {}))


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


def luck(T, score, h=6, tries=400, seed=5):
    """the link of the score with what came next, against the same score slid to other dates (its own rhythm kept, the timing broken)"""
    F = T.F[h]
    a = np.array([x >= "2003-01" for x in T.m]) & np.isfinite(F).any(1)
    A, B = ranks(score[a]), ranks(F[a])
    n = len(A)

    def link(P, Q):
        ok = np.isfinite(P) & np.isfinite(Q)
        p, q = np.where(ok, P, 0), np.where(ok, Q, 0)
        k = ok.sum(1)
        mp, mq = p.sum(1) / k, q.sum(1) / k
        c = (p * q).sum(1) / k - mp * mq
        return float(np.nanmean(c / np.sqrt(((p ** 2).sum(1) / k - mp ** 2) * ((q ** 2).sum(1) / k - mq ** 2))))
    real = link(A, B)
    rng = np.random.default_rng(seed)
    out = np.array([link(np.roll(A, int(s), 0), B) for s in rng.integers(24, n - 24, tries)])
    J = np.array([link(A[:, p], B) for p in (rng.permutation(A.shape[1]) for _ in range(tries))])
    return real, float((out >= real).mean()), float(np.quantile(out, .95)), float((J >= real).mean()), float(np.quantile(J, .95))


def ahead(T, score, ret, sp, since="2011-01", upto=24):
    """link of the score with the return of the one month that comes k months later"""
    a = [t for t in range(len(T.m)) if T.m[t] >= since]
    out = []
    for k in range(1, upto + 1):
        c = []
        for t in a:
            if t + k < len(ret):
                x, y = score[t], ret[t + k]
                ok = np.isfinite(x) & np.isfinite(y)
                if ok.sum() > 20:
                    c.append(np.corrcoef(Y.rank(x[ok]), Y.rank(y[ok]))[0, 1])
        c = np.array(c)
        out.append((k, float(c.mean()), float(c.mean() / c.std() * len(c) ** .5)))
    return out


def tenths(T, score, h=12, since="2011-01", parts=10):
    """per tenth of the score: mean lead on the S&P 500, share 15 points or more ahead, share 15 or more behind"""
    F, out = T.F[h], [[] for _ in range(parts)]
    for t in range(len(F)):
        if T.m[t] < since:
            continue
        ok = np.isfinite(score[t]) & np.isfinite(F[t])
        if ok.sum() < 20:
            continue
        x, f = Y.rank(score[t][ok]), F[t][ok]
        for q in range(parts):
            out[q] += list(f[(x >= q / parts) & ((x < (q + 1) / parts) | (q == parts - 1))])
    return [(len(v), float(np.mean(v)), float(np.median(v)), float((np.array(v) >= Y.BIG).mean()), float((np.array(v) <= -Y.BIG).mean())) for v in out]
