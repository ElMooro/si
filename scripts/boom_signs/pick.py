"""Which stocks inside the industries with the best (and worst) signs: each stock's own record joined with its industry's score, on what was known then."""
import numpy as np

import join as J
import study as Y

# a stock's own signs and the direction each should have
OWN = {"return_6m": 1, "return_12_1": 1, "sales_faster": 1, "gross_margin_chg": 1, "op_margin_chg": 1, "stock_less_sales": -1, "assets_yoy": -1, "shares_yoy": -1, "capex_yoy": -1, "sales_yield": 1, "profit": 1,
       "cash_less_profit": 1, "calm": 1, "insiders": 1, "return_1m": -1}


def rankc(A, ok):
    """per month (column) ranks 0 to 1 of the allowed stocks"""
    out = np.full(A.shape, np.nan, np.float32)
    for t in range(A.shape[1]):
        k = ok[:, t] & np.isfinite(A[:, t])
        n = k.sum()
        if n > 30:
            o = np.empty(n)
            o[np.argsort(A[k, t], kind="stable")] = np.arange(n)
            out[k, t] = o / (n - 1)
    return out


def own_signs(z):
    R = z["R"].astype(float)
    L = np.log1p(np.nan_to_num(R))
    C = np.cumsum(L, 1)
    seen = np.cumsum(~np.isnan(R), 1)

    def back(a, b):
        out = np.full(R.shape, np.nan)
        out[:, b:] = np.where((seen[:, b:] - seen[:, :-b]) == b, C[:, b - a:-a or None] - C[:, :-b], np.nan) if a else np.where((seen[:, b:] - seen[:, :-b]) == b, C[:, b:] - C[:, :-b], np.nan)
        return out
    f = {n: z["X"][:, :, i].astype(float) for i, n in enumerate(("sales_yoy", "sales_faster", "gross_margin_chg", "op_margin_chg", "stock_less_sales", "assets_yoy", "capex_yoy", "shares_yoy", "sales_yield", "profit",
                                                                 "cash_less_profit", "margin"))}
    f["return_1m"], f["return_6m"], f["return_12_1"] = back(0, 1), back(0, 6), back(1, 12)
    q = np.cumsum(L ** 2, 1)
    v = np.full(R.shape, np.nan)
    v[:, 12:] = np.where((seen[:, 12:] - seen[:, :-12]) == 12, q[:, 12:] - q[:, :-12], np.nan)
    f["calm"] = -v
    b, s = np.cumsum(z["buyers"].astype(float), 1), np.cumsum(z["sellers"].astype(float), 1)
    i = np.full(R.shape, np.nan)
    i[:, 3:] = (b[:, 3:] - b[:, :-3]) - .25 * (s[:, 3:] - s[:, :-3])
    i[:, :[str(x) for x in z["months"]].index("2008-06")] = np.nan
    f["insiders"] = i
    return f


def after(R, h):
    """what a holder got over the next h months; a stock that stops trading keeps its last value"""
    L = np.cumsum(np.log1p(np.nan_to_num(R)), 1)
    out = np.full(R.shape, np.nan)
    out[:, :-h] = np.exp(L[:, h:] - L[:, :-h]) - 1
    out[:, :-1] = np.where(np.isnan(R[:, 1:]), np.nan, out[:, :-1])
    return out


def link(S, F, m, ok):
    c = []
    for t in np.nonzero(m)[0]:
        k = ok[:, t] & np.isfinite(S[:, t]) & np.isfinite(F[:, t])
        if k.sum() > 100:
            c.append(np.corrcoef(Y.rank(S[k, t]), Y.rank(F[k, t]))[0, 1])
    return np.array(c)


def hold(S, R, sp, M, ok, a, b, n=25, stay=75, cost=.0025, low=False, per=None, g=None):
    """own n stocks in equal parts, kept while among the best `stay`; at most `per` from one industry; what a dead stock lost is counted"""
    r, s, al, tn, old, yr = [], [], [], [], [], []
    for t in range(len(M) - 1):
        if not a <= M[t + 1] <= b:
            continue
        k = np.nonzero(ok[:, t] & np.isfinite(S[:, t]))[0]
        o = k[np.argsort(S[k, t])]
        o = o if low else o[::-1]
        top = set(o[:stay])
        new, cnt = [], {}

        def add(x):
            if per is None or cnt.get(g[x], 0) < per:
                new.append(x)
                cnt[g[x]] = cnt.get(g[x], 0) + 1
        for x in o:
            if len(new) < n and x in top and x in old:
                add(x)
        for x in o:
            if len(new) >= n:
                break
            if x not in new:
                add(x)
        q = R[new, t + 1]
        turn = 1 - len(set(new) & set(old)) / n if old else 1
        r.append(np.nan_to_num(q).mean() - (2 * turn * cost if not low else 0))
        s.append(sp[t + 1])
        al.append(np.nan_to_num(R[k, t + 1]).mean())
        tn.append(turn)
        yr.append(M[t + 1][:4])
        old = new
    r, s, al, yr = map(np.array, (r, s, al, yr))
    y = lambda x: float(np.prod(1 + x) ** (12 / len(x)) - 1)  # noqa: E731
    c = np.cumprod(1 + r)
    return dict(year=y(r), sp=y(s), all=y(al), t=float((r - s).mean() / (r - s).std() * len(r) ** .5), t_all=float((r - al).mean() / (r - al).std() * len(r) ** .5), fall=float((c / np.maximum.accumulate(c) - 1).min()),
                swings=float(r.std() * 12 ** .5), turn=float(np.mean(tn)), by={q: (float(np.prod(1 + r[yr == q]) - 1), float(np.prod(1 + s[yr == q]) - 1)) for q in sorted(set(yr))})


def parts(S, F, sp12, m, ok, n=10, up=.5):
    """per tenth of the score over the next year: middle lead on the S&P 500, share that gained `up` or more on it, share that lost that much"""
    O = [[] for _ in range(n)]
    for t in np.nonzero(m)[0]:
        k = ok[:, t] & np.isfinite(S[:, t]) & np.isfinite(F[:, t])
        if k.sum() < 100 or not np.isfinite(sp12[t]):
            continue
        x, f = Y.rank(S[k, t]), F[k, t] - sp12[t]
        for q in range(n):
            O[q].append(f[(x >= q / n) & ((x < (q + 1) / n) | (q == n - 1))])
    return [(float(np.mean(v)), float(np.median(v)), float((v >= up).mean()), float((v <= -up).mean())) for v in map(np.concatenate, O)]
