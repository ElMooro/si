"""is_world - puts prices, statements and market lines on one calendar for the styles. Pure, no I/O.

digest() reads one company alone (it can run in several processes); assemble() ranks the companies against one another each month."""
from array import array
from bisect import bisect_right
from datetime import date

import is_facts as X
from is_facts import F
from is_series import NAN, Series, breakouts, market_states, pivots, strengths
from is_sim import World
from is_styles import NON_MAGIC

SECTOR_FUND = {"Technology": "XLK", "Financial Services": "XLF", "Healthcare": "XLV", "Energy": "XLE", "Industrials": "XLI", "Consumer Cyclical": "XLY", "Consumer Defensive": "XLP",
               "Utilities": "XLU", "Basic Materials": "XLB", "Real Estate": "XLRE", "Communication Services": "XLC"}


class W(World):
    def f(self, m, t, name):
        r = self.rows[m].get(t)
        if r is None:
            return None
        x = r[F[name]]
        return x if x == x else None

    def take(self, m, t, *names):
        return {n: self.f(m, t, n) for n in names if self.f(m, t, n) is not None}

    def r(self, t, i, n):
        s = self.A.get(t)
        k = s.at(i) if s else None
        return s.ret(k, n) if k is not None else None

    def above(self, t, i):
        s = self.A.get(t)
        k = s.at(i) if s else None
        return k is not None and s.m200[k] == s.m200[k] and s.c[k] > s.m200[k]

    def big(self, m, t):
        return self.rank[m]["size"].get(t, 9999)


def month_ends(days):
    """the place of the last market day of every finished month"""
    return [i for i in range(len(days) - 1) if days[i][:7] != days[i + 1][:7]]


def digest(t, s, Y, Q, sector, ends, end_days, caps, bench, first):
    """one company: {month number: row}, {event: [(day, facts)]}. caps: {month number: market value in dollars} for the months it belongs
    to the universe; first: the first day whose events are wanted."""
    s.prepare()
    rows = {}
    for m, cap in caps.items():
        k = s.at(ends[m])
        if k is None or not cap:
            continue
        rows[m] = X.month_row(s, k, cap, X.measures(Y, Q, end_days[m], cap, sector, caps.get(m - 60)))
    k0 = max(0, first - s.i0)
    ev = {"pivot": pivots(s, k0), "breakout": breakouts(s, k0), "strength": strengths(s, k0, bench)}
    return rows, {n: [(k + s.i0, f) for k, f in x] for n, x in ev.items()}


def pct(d):
    """{name: value} -> {name: share of the others it is ahead of, 0 to 1}"""
    o = sorted(d, key=lambda t: (d[t], t))
    n = max(1, len(o) - 1)
    return {t: j / n for j, t in enumerate(o)}


def ranks(rows, info):
    g = lambda t, n: rows[t][F[n]]  # noqa: E731
    val = lambda n: {t: g(t, n) for t in rows if g(t, n) == g(t, n)}  # noqa: E731
    out = {"rs": pct(val("rs"))}
    size = sorted(rows, key=lambda t: -g(t, "mcap"))
    out["size"] = {t: j + 1 for j, t in enumerate(size)}
    ind, names = {}, {}
    for t in size:
        x = g(t, "r126")
        if info[t][2]:
            names.setdefault(info[t][2], []).append(t)
            if x == x:
                ind.setdefault(info[t][2], []).append(x)
    out["ind"] = pct({k: sorted(v)[len(v) // 2] for k, v in ind.items() if len(v) >= 3})
    out["ind_names"] = {k: v[:8] for k, v in names.items()}
    by = {}
    for t, x in val("ev_ebitda").items():
        if x > 0 and info[t][1] not in (X.FINANCIAL, X.PROPERTY):
            by.setdefault(info[t][1], {})[t] = x
    out["ev"] = {t: p for d in by.values() if len(d) >= 10 for t, p in pct(d).items()}
    both = [t for t in rows if g(t, "ebit_ev") > 0 and g(t, "roc") > 0 and info[t][1] not in NON_MAGIC and g(t, "px") >= 5 and g(t, "dvol") >= 1e6]
    a, b = pct({t: g(t, "ebit_ev") for t in both}), pct({t: min(g(t, "roc"), 10.0) for t in both})
    out["magic"], out["magic_n"] = sorted(both, key=lambda t: (-(a[t] + b[t]), t))[:60], len(both)
    debt = {}
    for t, x in val("debt_yoy").items():
        if info[t][1] in SECTOR_FUND and -0.9 < x < 5:
            debt.setdefault(SECTOR_FUND[info[t][1]], []).append(x)
    out["debt"] = {k: sorted(v)[len(v) // 2] for k, v in debt.items() if len(v) >= 10}
    return out


def assemble(days, ends, stocks, rows, events, info, assets, bench, lines, live=False):
    """stocks {t: Series}; rows {t: {month: row}}; events {t: {event: [(day, facts)]}}"""
    table = [{} for _ in ends]
    for t, d in rows.items():
        for m, r in d.items():
            table[m][t] = r
    w = W(days, stocks, assets, ends, table, info, bench, lines, live)
    w.ev = {"pivot": {}, "breakout": {}, "strength": {}}
    for t, d in events.items():
        for n, x in d.items():
            for i, f in x:
                w.ev[n].setdefault(i, []).append((t, f))
    w.rank = [ranks(r, info) if r else {"rs": {}, "size": {}, "ind": {}, "ind_names": {}, "ev": {}, "magic": [], "magic_n": 0, "debt": {}} for r in table]
    st, dd = market_states(bench)
    pad = bench.i0
    w.market = (["up"] * pad + st, [0] * pad + dd)
    return w


# ------------------------------------------------------------------------------------------------- lines and funds on the calendar
def on_days(days, rows, lag=0):
    """[[date, value]] put on the market's days, the last known value carried on; lag: days between the date and its publication"""
    out, ds = array("d", [NAN]) * len(days), []
    vals = []
    for d, v in rows:
        if v is None:
            continue
        ds.append((date.fromisoformat(d[:10]).toordinal() + lag))
        vals.append(float(v))
    for i, d in enumerate(days):
        j = bisect_right(ds, date.fromisoformat(d).toordinal()) - 1
        if j >= 0:
            out[i] = vals[j]
    return out


def fund(t, days, rows, start=None):
    """a line of closes (dividends included) as a Series on the market's days; volume where the rows carry it"""
    v = on_days(days, [(r[0], r[1]) for r in rows])
    vol = on_days(days, [(r[0], r[2]) for r in rows]) if rows and len(rows[-1]) > 2 else None
    i0 = next((i for i, x in enumerate(v) if x == x and (start is None or days[i] >= start)), None)
    if i0 is None:
        return None
    last = rows[-1][0][:10]
    n = len([1 for d in days[i0:] if d <= last]) if last < days[-1] else len(days) - i0
    c = array("f", v[i0:i0 + n])
    vv = array("f", [x if x == x else 0.0 for x in vol[i0:i0 + n]]) if vol else array("f", bytes(4 * len(c)))
    s = Series(t, i0, c, c, c, vv, c, only_close=True)
    return s.prepare()


def joined(before, after):
    """an older line put in front of a fund's own closes, scaled to meet it on the fund's first day"""
    if not after:
        return before
    d0, v0 = after[0][0], after[0][1]
    old = [r for r in before if r[0] < d0]
    at = [r for r in before if r[0] <= d0]
    if not old or not at:
        return after
    k = v0 / at[-1][1]
    return [[r[0], r[1] * k] + ([0] if len(after[0]) > 2 else []) for r in old] + after


def bond(yields, years):
    """a Treasury held at one maturity, dividends included, from its daily yield: [[date, level]]"""
    out, level, p = [], 100.0, None
    for d, y in yields:
        if y is None:
            continue
        if p is not None:
            y0, y1, gap = p[1] / 100, y / 100, (date.fromisoformat(d) - date.fromisoformat(p[0])).days
            half = 1 + y1 / 2
            price = 1.0 if y1 <= 0 else y0 / y1 * (1 - half ** (-2 * years)) + half ** (-2 * years)
            level *= price + y0 * gap / 365
        out.append([d, level])
        p = (d, y)
    return out
