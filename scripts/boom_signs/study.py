"""Which signs came before an industry's stocks rose or fell: chosen on the years to 2010, judged on the years since.

For each sign, each month, the industries are ordered by it.  Measured afterwards: the return of each industry's stocks (failed companies included)
less the S&P 500's over the next 3, 6 and 12 months.  A boom is 15 points or more ahead of the S&P 500 within the year, a bust 15 or more behind."""
import os
import sys
import time

import numpy as np

sys.path[:0] = [os.path.dirname(os.path.abspath(__file__))]
import inputs as I  # noqa: E402
import json  # noqa: E402
import panel as P  # noqa: E402
import signs as G  # noqa: E402
import store as S  # noqa: E402

HOR = (3, 6, 12)
SPLIT = "2010-12"
BIG = .15


def rank(x):
    """0 to 1 along a row, blanks left blank, equals share a place"""
    ok = ~np.isnan(x)
    r = np.full(len(x), np.nan)
    if ok.sum() > 1:
        u, i, n = np.unique(x[ok], return_inverse=True, return_counts=True)
        r[ok] = ((np.cumsum(n) - n) + (n - 1) / 2)[i] / (ok.sum() - 1)
    return r


def nw(x, lag):
    """mean and its t, with the overlap of the windows counted"""
    x = x[~np.isnan(x)]
    n = len(x)
    if n < 24:
        return np.nan, np.nan
    e = x - x.mean()
    v = (e @ e) / n
    for k in range(1, lag + 1):
        v += 2 * (1 - k / (lag + 1)) * (e[k:] @ e[:-k]) / n
    return x.mean(), x.mean() / np.sqrt(max(v, 1e-12) / n)


def forward(ret, sp, h):
    """industry less S&P 500 over the months t+1 .. t+h"""
    T = len(ret)
    F = np.full(ret.shape, np.nan)
    for t in range(T - h):
        F[t] = np.prod(1 + ret[t + 1:t + 1 + h], 0) - np.prod(1 + sp[t + 1:t + 1 + h])
    return F


def past(ret, a, b, part=1.):
    """return from b months ago to a months ago; `part` = how much of the last month has passed (the months before are then cut accordingly)"""
    X = np.full(ret.shape, np.nan)
    for t in range(b, len(ret)):
        X[t] = np.prod(1 + ret[t - b + 1:t - a + 1], 0) - 1
    if part < 1 and len(ret) > b + 1:
        L = np.vstack([np.zeros((1,) + ret.shape[1:]), np.cumsum(np.nan_to_num(np.log1p(ret)), 0)])
        now = len(L) - 1
        at = lambda k: L[now] if k == 0 else part * L[now - k] + (1 - part) * L[now - k - 1]  # noqa: E731  - a point between two month-ends
        bad = np.isnan(ret[-b - 1:]).any(0)
        X[-1] = np.where(bad, np.nan, np.exp(at(a) - at(b)) - 1)
    return X


class Test:
    def __init__(self, months, ret, sp, ret_eq=None):
        self.m, self.sp = [str(x) for x in months], sp
        self.F = {h: forward(ret, sp, h) for h in HOR}
        self.early = np.array([x <= SPLIT for x in self.m])

    def one(self, X, h, sel=None):
        """per month: rank link, top fifth, bottom fifth (against the S&P 500 and the average industry)"""
        F = self.F[h]
        T = len(F)
        ic, top, low, mid, up, dn, b_up, b_dn, n = (np.full(T, np.nan) for _ in range(9))
        for t in range(T):
            ok = ~np.isnan(X[t]) & ~np.isnan(F[t])
            k = ok.sum()
            if k < 10:
                continue
            x, f = rank(X[t][ok]), F[t][ok]
            if np.nanstd(x) == 0:
                continue
            ic[t] = np.corrcoef(x, rank(f))[0, 1]
            a, b = x >= .8, x <= .2
            if a.any() and b.any():
                top[t], low[t], mid[t] = f[a].mean(), f[b].mean(), f.mean()
                up[t], dn[t] = (f[a] >= BIG).mean(), (f[b] <= -BIG).mean()
                b_up[t], b_dn[t] = (f >= BIG).mean(), (f <= -BIG).mean()
            n[t] = k
        return dict(ic=ic, top=top, low=low, mid=mid, up=up, dn=dn, b_up=b_up, b_dn=b_dn, n=n)

    def sums(self, X, h):
        q = self.one(X, h)
        out = {}
        for name, s in (("then", self.early), ("since", ~self.early)):
            r = {k: float(np.nanmean(v[s])) if np.isfinite(v[s]).any() else None for k, v in q.items()}
            r["t"] = float(nw(q["ic"][s], h - 1)[1])
            r["t_top"], r["t_low"] = float(nw((q["top"] - q["mid"])[s], h - 1)[1]), float(nw((q["low"] - q["mid"])[s], h - 1)[1])
            r["months"] = int(np.isfinite(q["ic"][s]).sum())
            out[name] = r
        return out


def world(b=None, wait=0):
    """(panel, World, {sign: months x industries}) with signs cut to the panel's months"""
    b = b or P.load()
    months = [str(x) for x in b["months"]]
    long = P.months_between("1980-01", months[-1])
    use, _ = I.bea_use(S.kept("in/IOUse_After_Redefinitions_PRO_DET.xlsx"))
    W = G.World(json.loads(S.kept("phys.json")), long, b["inds"], use, wait)
    cut = long.index(months[0])
    raw = W.physical()
    X = {"now:" + k: v[cut:] for k, v in raw.items()}
    X.update({"own:" + k: G.own_past(v)[cut:] for k, v in raw.items() if not k.startswith("what_")})
    ret = b["ret"].astype(float)
    C = {k: b[k].astype(float) for k in ("sales_yoy", "inv_yoy", "capex_yoy", "assets_yoy", "recv_yoy", "rnd_yoy", "gross_margin_chg", "op_margin_chg", "capex_to_sales_chg",
                                         "sales_mid", "breadth_faster", "breadth_growing", "shares_mid", "inv_minus_sales_mid", "sales_yield", "breadth_profit")}
    C["sales_faster"] = C["sales_yoy"] - b["sales_yoy_2q"]
    C["stock_less_sales"] = C["inv_yoy"] - C["sales_yoy"]
    n = b["firms"].astype(float)
    C["listed_3y"] = G.grow(np.where(n >= 4, n, np.nan), 36)
    sales, buys, metal = W.links()
    C.update({"customers_sales": G.spread(sales, C["sales_yoy"]), "customers_faster": G.spread(sales, C["sales_faster"]), "customers_capex": G.spread(sales, C["capex_yoy"]),
              "customers_stock": G.spread(sales, C["stock_less_sales"]), "suppliers_sales": G.spread(buys, C["sales_yoy"])})
    M = np.array([W.basket_line(k) for k in G.METALS.values()]).T[cut:]
    C["metal_bill"] = np.where(metal.sum(1) > .01, np.nan_to_num(M) @ metal.T, np.nan)
    X.update({"now:" + k: v for k, v in C.items()})
    X.update({"own:" + k: G.own_past(v, 120, 36) for k, v in C.items()})
    part = float(b["part"]) if "part" in b else 1.
    m1, m6, m12, m36 = past(ret, 0, 1, part), past(ret, 0, 6, part), past(ret, 1, 12, part), past(ret, 12, 48, part)
    X.update({"now:return_1m": m1, "now:return_6m": m6, "now:return_12m": m12, "now:return_4y_before": m36, "now:customers_return_1m": G.spread(sales, m1), "now:customers_return_6m": G.spread(sales, m6),
              "now:suppliers_return_1m": G.spread(buys, m1), "now:suppliers_return_6m": G.spread(buys, m6)})
    return b, W, X, (sales, buys, metal)


def main(log=print):
    t0 = time.time()
    b, W, X, L = world()
    log("%d signs in two forms, %.0f s" % (len(X), time.time() - t0))
    T = Test(b["months"], b["ret"].astype(float), b["sp"])
    R = {k: {h: T.sums(v, h) for h in HOR} for k, v in X.items()}
    log("tested, %.0f s" % (time.time() - t0))
    return b, W, X, L, T, R
