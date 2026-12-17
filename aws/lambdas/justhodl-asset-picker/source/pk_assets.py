"""pk_assets - every asset class ranked by expected return for the risk, the growth/inflation regime,
and the record of both since 1996. Pure functions, monthly data.

Series are month-end values [(YYYY-MM-DD, value)] with income in where the source has it (funds with
dividends reinvested, bond indexes as total return, Treasury lines rebuilt from yields with coupons).
Currencies and coins are prices only (no interest), and say so.

Regime (one of four, read with only what was published by then):
  growth    = Chicago Fed National Activity Index, 3-month average, compared with 3 months before
              (rising or falling), read 2 months after the month it covers (it comes out about 3 weeks later)
  inflation = consumer prices (not seasonally adjusted, never revised), change on a year compared with
              3 months before, read 1 month late (it comes out mid next month)
  Goldilocks = growth rising, inflation falling; Boom = both rising; Stagflation = growth falling,
  inflation rising; Slowdown = both falling.

Expected return of an asset on a month end = the average of its next-12-month return over cash in every
earlier month that was in the same state (same regime and same trend, price above or below its 10-month
average), counted only once those 12 months had passed, pulled toward the asset's own average over all
earlier months when few months match (24-month weight). Risk = its volatility over the last 36 months.
Score = expected return / risk (a Sharpe-style ratio). All of it is an estimate from history.
"""
from __future__ import annotations

import math
from functools import lru_cache
from datetime import date, timedelta

REGIMES = ["Goldilocks", "Boom", "Stagflation", "Slowdown"]
REGIME_NOTE = {
    "Goldilocks": "growth picking up, inflation cooling",
    "Boom": "growth picking up, inflation rising",
    "Stagflation": "growth slowing, inflation rising",
    "Slowdown": "growth slowing, inflation cooling",
}
SHRINK = 24
TOP_N = 5


@lru_cache(maxsize=4096)
def _me(ym):
    y, m = int(ym[:4]), int(ym[5:7])
    nm = date(y + (m == 12), m % 12 + 1, 1)
    return (nm - timedelta(days=1)).isoformat()


def month_end(d):
    return _me(d[:7])


def to_monthly(rows, since="1990-01-01", until=None):
    """Daily [(day, value)] -> last value of each month, dated to the calendar month end (months after `until`,
    such as the month still running, left out)."""
    out = {}
    for d, v in rows:
        if d < since or v is None or v <= 0 or (until and d > until):
            continue
        out[month_end(d)] = (d, v)
    return [(k, v) for k, (d, v) in sorted(out.items())]


def splice(primary, backfill):
    """Primary series extended back with the backfill's moves, scaled to meet at the primary's first month."""
    if not primary:
        return backfill[:], (backfill[-1][0] if backfill else None)
    if not backfill or backfill[0][0] >= primary[0][0]:
        return primary[:], None
    bf = dict(backfill)
    a = bf.get(primary[0][0])
    if not a:
        return primary[:], None
    k = primary[0][1] / a
    head = [(d, v * k) for d, v in backfill if d < primary[0][0]]
    return head + primary, (head[-1][0] if head else None)


def bond_from_yields(yields, maturity):
    """Total-return index of a constant-maturity Treasury rebuilt from month-end yields (percent):
    each month buy a par bond at last month's yield, price it a month later at the new yield."""
    out, idx, prev = [], 100.0, None
    for d, y in yields:
        if y is None:
            continue
        if prev is not None:
            c = prev / 100.0
            n = int(round((maturity - 1 / 12) * 2))
            r = y / 100.0 / 2
            if n <= 0 or r <= -0.99:
                price = 1.0
            else:
                price = sum((c / 2) / (1 + r) ** k for k in range(1, n + 1)) + 1 / (1 + r) ** n
            ret = price - 1 + c / 12
            idx *= 1 + ret
        out.append((d, idx))
        prev = y
    return out


def returns(series):
    """{month_end: return over the month} from month-end values."""
    out = {}
    for (d0, v0), (d1, v1) in zip(series, series[1:]):
        if v0 > 0:
            out[d1] = v1 / v0 - 1
    return out


def cash_returns(tbill):
    """{month_end: one month of interest} from month-end 3-month bill yields (percent), earned the month after."""
    out, prev = {}, None
    for d, y in tbill:
        if prev is not None:
            out[d] = prev / 1200.0
        prev = y
    return out


def months_between(a, b):
    return (int(b[:4]) - int(a[:4])) * 12 + int(b[5:7]) - int(a[5:7])


@lru_cache(maxsize=65536)
def _shift(ym, k):
    y, m = int(ym[:4]), int(ym[5:7])
    t = y * 12 + m - 1 + k
    return _me("%04d-%02d" % (t // 12, t % 12 + 1))


def shift(d, k):
    return _shift(d[:7], k)


# ---------------------------------------------------------------------------------------------------- regime
def regime_series(cfnai_ma3, cpi_index, growth_lag=2, infl_lag=1):
    """{month_end: regime name} using only values published by that month end."""
    g = dict(cfnai_ma3)
    p = dict(cpi_index)
    yoy = {}
    for d, v in p.items():
        a = p.get(shift(d, -12))
        if a:
            yoy[d] = v / a - 1
    days = sorted(set(shift(d, growth_lag) for d in g) | set(shift(d, infl_lag) for d in yoy))
    out = {}
    for d in days:
        gd, id_ = shift(d, -growth_lag), shift(d, -infl_lag)
        g1, g0 = g.get(gd), g.get(shift(gd, -3))
        i1, i0 = yoy.get(id_), yoy.get(shift(id_, -3))
        if None in (g1, g0, i1, i0):
            continue
        up_g, up_i = g1 > g0, i1 > i0
        out[d] = "Boom" if up_g and up_i else "Goldilocks" if up_g else "Stagflation" if up_i else "Slowdown"
    # a month whose reading was never published (CPI for October 2025 was skipped in the shutdown) keeps the
    # last regime that was known, so the months after it are not left without one
    if out:
        d, last, prev = min(out), max(out), None
        while d <= last:
            if d in out:
                prev = out[d]
            elif prev is not None:
                out[d] = prev
            d = shift(d, 1)
    return out


def regime_detail(cfnai_ma3, cpi_index, day):
    """The reading behind today's regime, for the page."""
    g, p = dict(cfnai_ma3), dict(cpi_index)
    gd, id_ = shift(day, -2), shift(day, -1)
    while gd not in g and gd > "1990":
        gd = shift(gd, -1)
    while id_ not in p and id_ > "1990":
        id_ = shift(id_, -1)

    def yoy(d):
        a = p.get(shift(d, -12))
        return None if not a or d not in p else p[d] / a - 1
    # a month whose year-ago reading was never published (October 2025 CPI) has no yearly change: show the last
    # month that has one with its comparison three months earlier, the reading the carried regime rests on
    k = 0
    while k < 6 and (yoy(id_) is None or yoy(shift(id_, -3)) is None):
        id_, k = shift(id_, -1), k + 1
    return {"growth_month": gd[:7], "cfnai_3m": g.get(gd), "cfnai_3m_before": g.get(shift(gd, -3)),
            "inflation_month": id_[:7], "cpi_yoy": yoy(id_), "cpi_yoy_before": yoy(shift(id_, -3))}


# ----------------------------------------------------------------------------------------------- per asset
class Asset:
    def __init__(self, sym, name, group, monthly, basis, carried=None):
        self.sym, self.name, self.group, self.basis, self.carried = sym, name, group, basis, carried
        self.m = monthly
        self.v = dict(monthly)
        self.days = [d for d, _ in monthly]
        self.r = returns(monthly)
        self.pos = {d: i for i, d in enumerate(self.days)}
        self._tr = {}
        self._st = None
        self._fx = None

    def prepare(self, regimes, cash):
        """Cache each month's state and next-12-month return over cash (speeds up the walk through history)."""
        self._st, self._fx = {}, {}
        for d in self.days:
            t, rg = self.trend(d), regimes.get(d)
            self._st[d] = None if t is None or rg is None else (rg, t > 0)
            f, c = self.fwd(d, 12), cash_fwd(cash, d, 12)
            self._fx[d] = None if f is None or c is None else f - c

    def fwd(self, d, n):
        a, b = self.v.get(d), self.v.get(shift(d, n))
        return None if not a or not b else b / a - 1

    def trend(self, d):
        if d in self._tr:
            return self._tr[d]
        i = self.pos.get(d, -1)
        if i < 9:
            return None
        avg = sum(v for _, v in self.m[i - 9: i + 1]) / 10
        self._tr[d] = self.v[d] / avg - 1
        return self._tr[d]

    def mom12(self, d):
        return self.fwd(shift(d, -12), 12)

    def vol(self, d, n=36, min_n=24):
        xs = [self.r.get(shift(d, -k)) for k in range(n)]
        xs = [x for x in xs if x is not None]
        if len(xs) < min_n:
            return None
        m = sum(xs) / len(xs)
        return math.sqrt(sum((x - m) ** 2 for x in xs) / (len(xs) - 1) * 12)

    def downside(self, d, n=36, min_n=24):
        xs = [self.r.get(shift(d, -k)) for k in range(n)]
        xs = [x for x in xs if x is not None]
        if len(xs) < min_n:
            return None
        return math.sqrt(sum(min(0.0, x) ** 2 for x in xs) / len(xs) * 12)


def cash_fwd(cash, d, n):
    g = 1.0
    for k in range(1, n + 1):
        c = cash.get(shift(d, k))
        if c is None:
            return None
        g *= 1 + c
    return g - 1


def state_of(asset, regimes, d):
    if asset._st is not None and d in asset._st:
        return asset._st[d]
    t = asset.trend(d)
    rg = regimes.get(d)
    if t is None or rg is None:
        return None
    return (rg, t > 0)


def expected(asset, regimes, cash, d, history=None):
    """Expected next-12-month return over cash and its spread, from earlier months only (see module doc)."""
    st = state_of(asset, regimes, d)
    if st is None:
        return None
    same, allx = [], []
    for k in range(12, 400):
        p = shift(d, -k)
        if p < asset.days[0]:
            break
        if asset._fx is not None:
            x = asset._fx.get(p)
        else:
            f, c = asset.fwd(p, 12), cash_fwd(cash, p, 12)
            x = None if f is None or c is None else f - c
        if x is None:
            continue
        allx.append(x)
        if state_of(asset, regimes, p) == st:
            same.append(x)
    if len(allx) < 36:
        return None
    mu_all = sum(allx) / len(allx)
    n = len(same)
    mu_same = sum(same) / n if n else mu_all
    est = (n * mu_same + SHRINK * mu_all) / (n + SHRINK)
    win = sum(1 for x in same if x > 0) / n if n else None
    srt = sorted(same)
    return {"exp": est, "same_n": n, "same_avg": mu_same if n else None, "all_avg": mu_all, "win": win,
            "p10": srt[int(0.1 * n)] if n >= 10 else None, "p90": srt[int(0.9 * n)] if n >= 10 else None,
            "regime": st[0], "trend_up": st[1]}


def score(asset, regimes, cash, d):
    e = expected(asset, regimes, cash, d)
    v = asset.vol(d)
    if not e or not v:
        return None
    dn = asset.downside(d)
    return dict(e, vol=v, downside=dn, score=e["exp"] / v, sortino=(e["exp"] / dn if dn else None))


# ------------------------------------------------------------------------------------------------ the record
def method_value(a, regimes, cash, d, method):
    """The ranking value one method gives an asset at month end d (above zero = worth holding over cash)."""
    if method == "state":
        s = score(a, regimes, cash, d)
        return None if s is None else s["score"]
    if method == "mom":
        m, cc = a.mom12(d), cash_fwd(cash, shift(d, -12), 12)
        v = a.vol(d)
        return None if m is None or cc is None or not v else (m - cc) / v
    t, v = a.trend(d), a.vol(d)
    return None if t is None or not v else t / v


def backtest(assets, regimes, cash, start="1996-12-31", method="state", top_n=TOP_N):
    """Each month end hold the top_n assets by score (equal weight) for one month; any slot whose score is
    not above zero sits in cash. method: "state" (this module's estimate), "mom" (12-month return over cash),
    "trend" (distance above the 10-month average). Returns month rows and per-asset pick records."""
    days = sorted(set(d for a in assets for d in a.days if d >= start))
    rows, per = [], {}
    for d in days[:-1]:
        nxt = shift(d, 1)
        c = cash.get(nxt)
        if c is None:
            continue
        cands = []
        for a in assets:
            if d not in a.v or a.r.get(nxt) is None:
                continue
            x = method_value(a, regimes, cash, d, method)
            if x is not None:
                cands.append((x, a))
        if len(cands) < top_n + 3:
            continue
        cands.sort(key=lambda z: z[0], reverse=True)
        picks = cands[:top_n]
        legs = [(a.r[nxt] if x > 0 else c) for x, a in picks]
        port = sum(legs) / top_n
        ew = sum(a.r[nxt] for _, a in cands) / len(cands)
        rows.append({"d": nxt, "port": port, "ew": ew, "cash": c, "picks": [a.sym for x, a in picks if x > 0]})
        for x, a in picks:
            if x > 0:
                p = per.setdefault(a.sym, [])
                p.append(a.r[nxt])
    return rows, per


def record(rows, key="port", since=None, cash_key="cash"):
    rs = [r for r in rows if since is None or r["d"] >= since]
    if len(rs) < 12:
        return None
    xs = [r[key] for r in rs]
    cs = [r[cash_key] for r in rs]
    g, peak, mdd, curve = 1.0, 1.0, 0.0, []
    for r, x in zip(rs, xs):
        g *= 1 + x
        peak = max(peak, g)
        mdd = min(mdd, g / peak - 1)
        curve.append([r["d"], round(g, 4)])
    ex = [x - c for x, c in zip(xs, cs)]
    m = sum(ex) / len(ex)
    s = math.sqrt(sum((e - m) ** 2 for e in ex) / (len(ex) - 1))
    dn = math.sqrt(sum(min(0.0, e) ** 2 for e in ex) / len(ex))
    w12 = None
    for i in range(11, len(xs)):
        p = 1.0
        for x in xs[i - 11: i + 1]:
            p *= 1 + x
        w12 = p - 1 if w12 is None else min(w12, p - 1)
    yrs = len(xs) / 12
    return {"months": len(xs), "from": rs[0]["d"], "to": rs[-1]["d"], "cagr": round(g ** (1 / yrs) - 1, 4),
            "vol": round(s * math.sqrt(12), 4), "sharpe": round(m / s * math.sqrt(12), 3) if s else None,
            "sortino": round(m / dn * math.sqrt(12), 3) if dn else None, "max_drawdown": round(mdd, 4),
            "worst_month": round(min(xs), 4), "best_month": round(max(xs), 4),
            "worst_12m": None if w12 is None else round(w12, 4),
            "hit_rate": round(sum(1 for x in xs if x > 0) / len(xs), 4), "curve": curve}


def years_table(rows, key="port", bench="ew"):
    """Calendar-year returns of the picks and of the equal-weight basket, and the change from the year before."""
    by = {}
    for r in rows:
        y = r["d"][:4]
        a = by.setdefault(y, [1.0, 1.0, 0])
        a[0] *= 1 + r[key]
        a[1] *= 1 + r[bench]
        a[2] += 1
    out, prev = [], None
    for y in sorted(by):
        p, b, n = by[y]
        row = {"year": y, "picks": round(p - 1, 4), "basket": round(b - 1, 4), "lead": round(p - b, 4), "months": n}
        row["change"] = None if prev is None else round((p - 1) - prev, 4)
        prev = p - 1
        out.append(row)
    return out


def regime_table(assets, regimes, since="1996-01-31"):
    """Average monthly return, share of up months and count per asset in each regime (regime known at the
    start of the month, return over the month)."""
    out = {}
    for a in assets:
        cell = {}
        for d, rg in regimes.items():
            if d < since:
                continue
            x = a.r.get(shift(d, 1))
            if x is None:
                continue
            cell.setdefault(rg, []).append(x)
        out[a.sym] = {rg: {"avg_m": round(sum(xs) / len(xs), 5), "up": round(sum(1 for x in xs if x > 0) / len(xs), 3),
                           "ann": round((1 + sum(xs) / len(xs)) ** 12 - 1, 4), "n": len(xs)} for rg, xs in cell.items() if len(xs) >= 6}
    return out


def rotation_backtest(assets, regimes, start="1999-12-31", top_n=3, min_months=12):
    """Regime rotation tested walk-forward: each month hold the top_n of `assets` whose average return in the
    current regime, from earlier months only, is highest (needs min_months of that regime seen before)."""
    rows = []
    days = sorted(d for d in regimes if d >= start)
    for d in days:
        nxt = shift(d, 1)
        rg = regimes[d]
        cands = []
        for a in assets:
            if a.r.get(nxt) is None:
                continue
            past = [a.r.get(shift(p, 1)) for p, r in regimes.items() if r == rg and shift(p, 1) <= d]
            past = [x for x in past if x is not None]
            if len(past) < min_months:
                continue
            cands.append((sum(past) / len(past), a))
        if len(cands) < top_n + 2:
            continue
        cands.sort(key=lambda z: z[0], reverse=True)
        port = sum(a.r[nxt] for _, a in cands[:top_n]) / top_n
        ew = sum(a.r[nxt] for _, a in cands) / len(cands)
        rows.append({"d": nxt, "port": port, "ew": ew, "cash": 0.0, "regime": rg, "picks": [a.sym for _, a in cands[:top_n]]})
    return rows


def trend_rule(asset, cash, start="1996-12-31"):
    """Hold the asset while it closes the month above its 10-month average, cash otherwise; vs holding it."""
    rows = []
    for d in asset.days:
        if d < start:
            continue
        nxt = shift(d, 1)
        x, c, t = asset.r.get(nxt), cash.get(nxt), asset.trend(d)
        if x is None or c is None or t is None:
            continue
        rows.append({"d": nxt, "port": x if t > 0 else c, "hold": x, "cash": c})
    return rows
