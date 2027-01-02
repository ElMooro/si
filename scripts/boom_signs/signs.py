"""The signs: for every industry and month, what the public record and the companies' own reports said, dated by the day they could be read.

A sign is a months x industries table.  Row t uses nothing that was published after the end of month t."""
import os
import sys

import numpy as np

sys.path[:0] = [os.path.dirname(os.path.abspath(__file__))]
from industries import HIRE, MAP  # noqa: E402
from inputs import SERIES  # noqa: E402

BASIC = ("steel", "fabmetal", "machinery")
METALS = {"331110": "ppi:steel_mill", "331200": "ppi:steel_mill", "331313": "pink:Aluminum", "33131B": "pink:Aluminum", "331410": "ppi:nonferrous", "331420": "pink:Copper",
          "331490": "ppi:nonferrous", "212230": "pink:Copper", "2122A0": "pink:Iron ore, cfr spot"}
NAMES = {"oil": ["pink:Crude oil, average"], "gas": ["pink:Natural gas, US"], "coal": ["pink:Coal, Australian", "ppi:coalppi"], "ironore": ["pink:Iron ore, cfr spot"],
         "Iron ore": ["pink:Iron ore, cfr spot"], "crops": ["pink:Maize", "pink:Soybeans", "pink:Wheat, US HRW"], "meat": ["pink:Beef", "pink:Chicken"], "Cotton": ["pink:Cotton, A Index"],
         "Rubber": ["pink:Rubber, RSS3"], "Potassium": ["pink:Potassium chloride"], "Sugar": ["pink:Sugar, world"], "Palm oil": ["pink:Palm oil"], "Palm": ["pink:Palm oil"], "resin": ["ppi:resin"],
         "lumber": ["ppi:lumber"], "buildprod": ["ppi:buildprod_old"], "truckrate": ["ppi:truckrate"]}
RATE = {k for k in SERIES if k.startswith(("philly", "empire"))}          # already a balance of answers, not a level


def grow(x, n):
    """log change over n months of a months-long line (balances: plain change)"""
    y = np.full_like(x, np.nan)
    with np.errstate(all="ignore"):
        y[n:] = np.log(x[n:] / x[:-n])
    y[~np.isfinite(y)] = np.nan
    return y


def smooth(x, n):
    """mean of the last n months, all present"""
    y = np.full_like(x, np.nan)
    c = np.cumsum(np.where(np.isnan(x), 0, x), axis=0)
    k = np.cumsum(~np.isnan(x), axis=0)
    c0, k0 = np.vstack([np.zeros((1,) + x.shape[1:]), c])[:-n] if x.ndim > 1 else np.r_[0, c][:-n], np.vstack([np.zeros((1,) + x.shape[1:]), k])[:-n] if x.ndim > 1 else np.r_[0, k][:-n]
    ok = (k[n - 1:] - k0) == n
    y[n - 1:] = np.where(ok, (c[n - 1:] - c0) / n, np.nan)
    return y


def later(x, n):
    y = np.full_like(x, np.nan)
    y[n:] = x[:len(x) - n] if n else x
    return y


def own_past(X, n=120, least=48):
    """how unusual today's reading is against the industry's own last ten years (standard deviations, held within 4)"""
    out = np.full_like(X, np.nan)
    for t in range(least, len(X)):
        w = X[max(0, t - n):t + 1]
        k = (~np.isnan(w)).sum(0)
        with np.errstate(all="ignore"):
            m, s = np.nanmean(w, 0), np.nanstd(w, 0)
            z = (X[t] - m) / s
        out[t] = np.where((k >= least) & (s > 0), np.clip(z, -4, 4), np.nan)
    return out


class World:
    """months run from 1985 so that a sign has its own past when the stocks start in 1998"""

    def __init__(self, D, months, inds, use=None, wait=0):
        self.soft = True                 # the last row may use the last figure published while this month's is still to come
        self.wait = wait                 # further months every public series is held back (a test of its timing)
        self.D, self.inds, self.J = D, [str(x) for x in inds], len(inds)
        self.months = months
        self.at = {m: i for i, m in enumerate(months)}
        self.use = use

    def line(self, key):
        x = np.full(len(self.months), np.nan)
        for m, v in (self.D.get(key) or {}).items():
            if m in self.at and v is not None:
                x[self.at[m]] = v
        return x

    def code(self, kind, codes):
        """the series of the first code that exists, else of its parent industry"""
        for c in codes:
            for q in [c] + {"G3313": ["G331"], "G3331": ["G333"], "G3345": ["G334"], "G3361": ["G3361T3"], "G3363": ["G3361T3"], "G3362": ["G3361T3"], "G3364": ["G3364T9"], "G3343": ["G334"],
                            "G3353": ["G335"], "G21222": ["G2122", "G212"], "N213111": ["G213"], "N22111": ["G2211"], "G22111": ["G2211"], "N2212T": ["G2212"], "G32411": ["G324"], "N3391": ["G339"],
                            "G3333A9": ["G333"], "N3322": ["G332"], "G3372A9": ["G337"], "G3251": ["G325"], "G325@4": ["G325"], "G3255T9": ["G325"], "G3253": ["G325"], "G3254": ["G325"],
                            "G3256": ["G325"], "G3116": ["G311"], "G3113": ["G311"], "N31212": ["G312"], "N31211": ["G312"], "G3121": ["G312"], "G3122": ["G312"]}.get(c, []):
                if kind + ":" + q in self.D:
                    return self.line(kind + ":" + q)
        return None

    def basket(self, words, months):
        """mean change over some months of the prices behind these words, and only from what is public: exchange prices at once, producer prices a month later"""
        L = []
        for w in words:
            for k in NAMES.get(w) or (["ppi:" + w] if "ppi:" + w in self.D else ["pink:" + w]):
                if k in self.D:
                    L.append(later(grow(self.line(k), months), 0 if k.startswith("pink") else 1))
        if not L:
            return None
        with np.errstate(all="ignore"):
            return np.nanmean(np.array(L), 0)

    def basket_line(self, key, months=12):
        return later(grow(self.line(key), months), 0 if key.startswith("pink") else 1)

    def each(self, f):
        X = np.full((len(self.months), self.J), np.nan)
        for j, n in enumerate(self.inds):
            if n in MAP:
                v = f(MAP[n])
                if v is not None:
                    X[:, j] = v
        return X

    def m3(self, d, part):
        return self.line("m3:%s%s" % (d["m3"][0], part)) if d["m3"] and "m3:%s%s" % (d["m3"][0], part) in self.D else None

    def physical(self):
        S = {}
        ip = lambda d: self.code("ip", d["ip"])  # noqa: E731
        S["output_yoy"] = self.each(lambda d: None if not d["ip"] else later(grow(smooth(ip(d), 3), 12), 1))
        S["output_turn"] = self.each(lambda d: None if not d["ip"] else later(grow(smooth(ip(d), 3), 6) - later(grow(smooth(ip(d), 3), 6), 6), 1))

        def ut(d, f):
            u = self.code("utl", d["ip"]) if d["ip"] else None
            return None if u is None else later(f(smooth(u, 3)), 1)
        S["capacity_use"] = self.each(lambda d: ut(d, lambda u: u))
        S["capacity_use_chg"] = self.each(lambda d: ut(d, lambda u: u - later(u, 12)))

        def cp(d, n):
            u = self.code("cap", d["ip"]) if d["ip"] else None
            return None if u is None else later(grow(u, n), 1)
        S["new_capacity"] = self.each(lambda d: cp(d, 24))

        def m(d, f, *parts):
            v = [self.m3(d, p) for p in parts]
            return None if any(x is None for x in v) else later(f(*[smooth(x, 3) for x in v]), 2)
        S["orders_yoy"] = self.each(lambda d: m(d, lambda n: grow(n, 12), "NO"))
        S["orders_turn"] = self.each(lambda d: m(d, lambda n: grow(n, 6) - later(grow(n, 6), 6), "NO"))
        S["backlog_yoy"] = self.each(lambda d: m(d, lambda u: grow(u, 12), "UO"))
        S["backlog_months_chg"] = self.each(lambda d: m(d, lambda u, v: grow(u / v, 12), "UO", "VS"))
        S["book_to_bill"] = self.each(lambda d: m(d, lambda n, v: n / v, "NO", "VS"))
        S["shipments_yoy"] = self.each(lambda d: m(d, lambda v: grow(v, 12), "VS"))
        S["stock_to_sales_chg"] = self.each(lambda d: m(d, lambda i, v: grow(i / v, 12), "TI", "VS"))
        S["price_yoy"] = self.each(lambda d: self.basket(d["price"], 12) if d["price"] else None)
        S["price_3m"] = self.each(lambda d: self.basket(d["price"], 3) if d["price"] else None)
        S["cost_yoy"] = self.each(lambda d: self.basket(d["cost"], 12) if d["cost"] else None)
        S["cost_3m"] = self.each(lambda d: self.basket(d["cost"], 3) if d["cost"] else None)
        S["price_less_cost"] = self.each(lambda d: self.basket(d["price"], 12) - self.basket(d["cost"], 12) if d["price"] and d["cost"] else None)

        def drive(d, n):
            L = []
            for k in d["drive"]:
                if k in SERIES and "d:" + k in self.D:
                    x = self.line("d:" + k)
                    L.append(later(own_past((smooth(x, 3) if k in RATE else grow(smooth(x, 3), n))[:, None])[:, 0], SERIES[k][1]))
            if not L:
                return None
            with np.errstate(all="ignore"):
                return np.nanmean(np.array(L), 0)
        S["what_drives_it"] = self.each(lambda d: drive(d, 12))
        S["what_drives_it_6m"] = self.each(lambda d: drive(d, 6))
        hire = {}
        for n, f in (("hiring_yoy", lambda x: grow(x, 12)), ("hiring_turn", lambda x: grow(x, 6) - later(grow(x, 6), 6))):
            X = np.full((len(self.months), self.J), np.nan)
            for j, i in enumerate(self.inds):
                if i in HIRE and "ces:" + HIRE[i] in self.D:
                    X[:, j] = later(f(smooth(self.line("ces:" + HIRE[i]), 3)), 2)       # small industries are counted a month after the headline
            hire[n] = X
        S.update(hire)
        if self.soft:
            for X in S.values():
                for back in (2, 3, 4):
                    X[-1] = np.where(np.isnan(X[-1]), X[-back], X[-1])
        return {k: later(v, self.wait) for k, v in S.items()} if self.wait else S

    # ---- who buys from whom, from the government's detailed use table
    def links(self):
        """(sales: seller x buyer shares, buys: buyer x seller shares, metals: industry x metal share of what it makes)"""
        J, use = self.J, self.use
        pre = sorted(((p, j) for j, n in enumerate(self.inds) if n in MAP for p in MAP[n]["bea"]), key=lambda x: -len(x[0]))

        def owner(c):
            for p, j in pre:
                if c.startswith(p):
                    return j
            return None
        cols = sorted({c for r in use.values() for c in r})
        own = {c: owner(c) for c in set(cols) | set(use)}
        F, total = np.zeros((J, J)), np.zeros(J)
        metal = np.zeros((J, len(METALS)))
        made = np.zeros(J)
        for r, row in use.items():
            for c, v in row.items():
                b = own.get(c)
                if own.get(r) is not None and not c.startswith("T") and v > 0:
                    total[own[r]] += v
                    if b is not None and b != own[r]:
                        F[own[r], b] += v
                if b is not None and r in METALS and v > 0:
                    metal[b, list(METALS).index(r)] += v
        for c in cols:
            if own.get(c) is not None:
                for k in ("T008", "T018"):
                    if k in use and c in use[k]:
                        made[own[c]] += use[k][c]
                        break
        with np.errstate(all="ignore"):
            sales = F / total[:, None]
            buys = (F / F.sum(0)).T
            metal = metal / made[:, None]
        return np.nan_to_num(sales), np.nan_to_num(buys), np.nan_to_num(metal)


def spread(W, X, least=.02):
    """each industry's customers' (or suppliers') reading, weighted by what they trade; blank where little is known"""
    ok = ~np.isnan(X)
    w = ok.astype(float) @ W.T
    y = np.where(ok, X, 0) @ W.T
    with np.errstate(all="ignore"):
        return np.where(w >= least, y / w, np.nan)
