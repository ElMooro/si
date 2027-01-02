"""hf_stock - the stock picking models hedge funds and institutions use, each read only from what was known on the day.

Pure functions, no I/O, no clock. Inputs are the asset picker's banks (asset-picker-bank/), read by lambda_function.py:
  m      [[month_end, close with dividends reinvested, yearly vol of the last 252 days]] ascending
  mc     [[month_end, market value]] ascending
  years  [{"end", "known", <statement fields>}] ascending (a year is usable from "known", its filing day or end + 120 days)

Models added beside the asset picker's own signals (momentum, low volatility, earnings yield, book to price, gross
profitability, return on assets, accruals, Piotroski F, earnings drift, insider buying):
  resmom    residual momentum (Blitz, Huij and Martens 2011): the last 12 months minus the latest, of the part of the
            stock's move the market does not explain, over the swing of that part (36 months of monthly moves)
  high52    nearness to the 52-week high (George and Hwang 2004): close over the highest month-end close of the year
  lowbeta   betting against beta (Frazzini and Pedersen 2014): minus the 36-month beta to the average member
  nsi       net share issuance (Pontiff and Woodgate 2008): minus the yearly change in diluted shares (buybacks score high)
  agr       asset growth (Cooper, Gulen and Schill 2008): minus the yearly growth of total assets
  magic     Greenblatt's magic formula (2005): rank of operating profit to enterprise value plus rank of return on capital
  qmj       quality minus junk (Asness, Frazzini and Pedersen 2019): profitability, growth of profitability, safety, payout
  indmom    industry momentum (Moskowitz and Grinblatt 1999): the 12-1 momentum of the stock's sector
"""
from __future__ import annotations

import math
import zlib
from datetime import date, timedelta
from functools import lru_cache

LAG_STALE = 550       # a newest known year older than this many days is not used
REG_MONTHS = 36
REG_MIN = 24
NO_MAGIC = {"Financial Services", "Financials", "Utilities", "Real Estate"}
NO_GPA = {"Financial Services", "Financials", "Real Estate"}
NO_DD = {"Financial Services", "Financials"}   # deposits and policy reserves are not debt in the Merton sense (KMV leaves banks out too)


# ------------------------------------------------------------------------------------------------ helpers
def num(v):
    try:
        f = float(v)
    except (TypeError, ValueError):
        return None
    return f if math.isfinite(f) else None


def div(a, b):
    if a is None or b is None or b == 0:
        return None
    return a / b


def _me(ym):
    y, m = int(ym[:4]), int(ym[5:7])
    nm = date(y + (m == 12), m % 12 + 1, 1)
    return (nm - timedelta(days=1)).isoformat()


def month_end(d):
    return _me(d[:7])


@lru_cache(maxsize=65536)
def _shift(ym, k):
    y, m = int(ym[:4]), int(ym[5:7])
    t = y * 12 + m - 1 + k
    return _me("%04d-%02d" % (t // 12, t % 12 + 1))


def shift(d, k):
    return _shift(d[:7], k)


def month_days(first, last):
    out, d = [], month_end(first)
    while d <= last:
        out.append(d)
        d = shift(d, 1)
    return out


def rankdata(xs):
    order = sorted(range(len(xs)), key=lambda i: xs[i])
    ranks = [0.0] * len(xs)
    i = 0
    while i < len(order):
        j = i
        while j + 1 < len(order) and xs[order[j + 1]] == xs[order[i]]:
            j += 1
        r = (i + j) / 2 + 1
        for k in range(i, j + 1):
            ranks[order[k]] = r
        i = j + 1
    return ranks


def pct_ranks(d):
    """{key: value} -> {key: rank in (0, 1]} (None values left out)."""
    ks = [k for k, v in d.items() if v is not None]
    if not ks:
        return {}
    r = rankdata([d[k] for k in ks])
    n = len(ks)
    return {k: r[i] / n for i, k in enumerate(ks)}


def mean(xs):
    xs = [x for x in xs if x is not None]
    return sum(xs) / len(xs) if xs else None


def norm_ticker(t):
    return (t or "").strip().upper().replace(".", "-")


def membership(members_now, changes):
    """function(day) -> set of tickers in the S&P 500 on that day, walking FMP's change list back from today."""
    rows = []
    for c in changes or []:
        ds = (c.get("date") or "")[:10]
        if len(ds) == 10:
            rows.append((ds, norm_ticker(c.get("addedTicker")), norm_ticker(c.get("removedTicker"))))
    rows.sort(reverse=True)
    now = set(norm_ticker(t) for t in members_now)
    cache = {}

    def at(day):
        if day in cache:
            return cache[day]
        s = set(now)
        for cd, add, rem in rows:
            if cd <= day:
                break
            if add:
                s.discard(add)
            if rem:
                s.add(rem)
        s.discard("")
        cache[day] = s
        return s
    return at


# ------------------------------------------------------------------------------------------------ one stock
class Stock:
    """One company's monthly closes, returns, market values and statements."""
    last_me = None              # the last finished month end, set once a run

    def __init__(self, t, m, mc, years, sector=None, dead_day=None, ann=None):
        self.t = t
        self.ann = set(ann) if ann else None   # months (YYYY-MM) with an earnings report, for the announcement-month model
        self.sector = sector
        self.close = {}
        self.vol = {}
        for row in m or []:
            if row and row[1]:
                self.close[row[0]] = float(row[1])
                self.vol[row[0]] = row[2] if len(row) > 2 else None
        self.ret = {}
        for d, c in self.close.items():
            p = self.close.get(shift(d, -1))
            if p:
                self.ret[d] = c / p - 1
        self.mc = {r[0]: float(r[1]) for r in mc or [] if r and r[1]}
        self.years = [y for y in years or [] if y.get("known")]
        self.dead_day = dead_day

    def years_at(self, day):
        """(newest known year, the year before, five years before) on `day`, or Nones."""
        ys = [y for y in self.years if y["known"] <= day]
        if not ys:
            return None, None, None
        cur = ys[-1]
        if (date.fromisoformat(day) - date.fromisoformat(cur["end"])).days > LAG_STALE:
            return None, None, None
        prev = ys[-2] if len(ys) > 1 and (date.fromisoformat(cur["end"]) - date.fromisoformat(ys[-2]["end"])).days < 450 else None
        old = None
        for y in reversed(ys[:-1]):
            gap = (date.fromisoformat(cur["end"]) - date.fromisoformat(y["end"])).days
            if 1640 <= gap <= 2000:
                old = y
                break
        return cur, prev, old

    def forward(self, d, n):
        """Return over n months from month end d; a company whose prices stop inside the window counts at its last close.
        The running month is no outcome: its "month end" price is only the latest close."""
        a = self.close.get(d)
        e = shift(d, n)
        if not a or (self.last_me and e > self.last_me):
            return None
        b = self.close.get(e)
        if b:
            return b / a - 1
        if self.dead_day and d < self.dead_day <= e:
            lm = month_end(self.dead_day)
            b = self.close.get(lm) or self.close.get(shift(lm, -1))
            return None if not b else b / a - 1
        return None


def regress(ys, xs):
    """Ordinary least squares y = a + b x: (a, b, residuals) or None."""
    n = len(ys)
    if n < REG_MIN:
        return None
    mx, my = sum(xs) / n, sum(ys) / n
    sxx = sum((x - mx) ** 2 for x in xs)
    if sxx <= 0:
        return None
    b = sum((x - mx) * (y - my) for x, y in zip(xs, ys)) / sxx
    a = my - b * mx
    return a, b, [y - a - b * x for x, y in zip(xs, ys)]


def price_signals(s, d, mkt):
    """Momentum-family and risk reads from month-end prices on month end d."""
    out = {}
    c = s.close.get(d)
    if not c:
        return out
    # 12-1 momentum (also the industry momentum input)
    a, b = s.close.get(shift(d, -12)), s.close.get(shift(d, -1))
    out["mom"] = None if not a or not b else b / a - 1
    # 52-week high nearness (month-end closes)
    hi = [s.close.get(shift(d, -k)) for k in range(0, 12)]
    hi = [x for x in hi if x]
    out["high52"] = c / max(hi) if len(hi) >= 10 else None
    # strict check of the buy checklist's "50% or more under its record high" rule (2026-12-23) on members of each month:
    # depth under the highest month-end close so far (needs 3 years of closes); deeper ranks higher
    rm = getattr(s, "_runmax", None)
    if rm is None:
        rm, top, n = {}, 0.0, 0
        for m in sorted(s.close):
            x = s.close[m]
            if x:
                top = max(top, x)
                n += 1
                rm[m] = (top, n)
        s._runmax = rm
    hv = rm.get(d)
    out["athdeep"] = (1 - c / hv[0]) if hv and hv[1] >= 36 and hv[0] > 0 else None
    v = s.vol.get(d)
    out["lowvol"] = -v if v else None
    # 36-month regression on the average member's monthly move: beta and residual momentum
    months = [shift(d, -k) for k in range(REG_MONTHS - 1, -1, -1)]
    pairs = [(s.ret[m], mkt[m]) for m in months if m in s.ret and m in mkt]
    reg = regress([p[0] for p in pairs], [p[1] for p in pairs])
    if reg:
        _, beta, res = reg
        out["beta"] = beta
        out["lowbeta"] = -beta
        rmap = {}
        k = 0
        for m in months:
            if m in s.ret and m in mkt:
                rmap[m] = res[k]
                k += 1
        win = [rmap.get(shift(d, -j)) for j in range(1, 12)]
        win = [x for x in win if x is not None]
        sdr = math.sqrt(sum(x * x for x in res) / max(1, len(res) - 2))
        out["resmom"] = sum(win) / sdr if len(win) >= 9 and sdr > 0 else None
        # batch 4 (2026-12-22): low idiosyncratic swing, low correlation, low downside beta, from the same 36 months
        if len(pairs) >= 24:
            xs, ys = [p[1] for p in pairs], [p[0] for p in pairs]
            mx, my = sum(xs) / len(xs), sum(ys) / len(ys)
            sxx = sum((x - mx) ** 2 for x in xs)
            syy = sum((y - my) ** 2 for y in ys)
            sxy = sum((x - mx) * (y - my) for x, y in zip(xs, ys))
            out["lowivol"] = -sdr if sdr > 0 else None
            out["lowcorr"] = -(sxy / math.sqrt(sxx * syy)) if sxx > 0 and syy > 0 else None
            dn = [(x, y) for x, y in zip(xs, ys) if x < 0]
            if len(dn) >= 8:
                dx, dy = [q[0] for q in dn], [q[1] for q in dn]
                mdx, mdy = sum(dx) / len(dx), sum(dy) / len(dy)
                vx = sum((x - mdx) ** 2 for x in dx)
                out["lowdbeta"] = -(sum((x - mdx) * (y - mdy) for x, y in zip(dx, dy)) / vx) if vx > 0 else None
    # short-term reversal: last month's loser first
    r1 = s.ret.get(d)
    out["strev"] = -r1 if r1 is not None else None
    # same-month seasonality: the stock's average return in next month's calendar month, 1 to 10 years back (5 needed)
    vals = [s.ret[m] for m in (shift(d, 1 - 12 * y) for y in range(1, 11)) if m in s.ret]
    out["season"] = sum(vals) / len(vals) if len(vals) >= 5 else None
    # earnings-month premium: reported in next month's calendar month a year ago, so likely to report next month
    if s.ann:
        # a fixed tie-break from the ticker's checksum (nothing to do with returns), so the top fifth among the many likely
        # reporters is the same names on every run (Python's set order changes between runs)
        out["annprem"] = (1.0 if shift(d, -11)[:7] in s.ann else 0.0) + (zlib.crc32(s.t.encode()) % 1000003) / 1e12
    return out


def distance_to_default(s, d, cur, mcap):
    """Naive Merton distance to default (Bharath and Shumway, 2008): debt = current liabilities + half of long-term debt, debt
    swing = 5% + a quarter of the stock's swing, one-year horizon, drift = the stock's last 12 months. Higher = safer."""
    sE = s.vol.get(d)
    if not cur or not mcap or not sE or sE <= 0:
        return None
    debt = (num(cur.get("current_liab")) or 0) + 0.5 * (num(cur.get("lt_debt")) or 0)
    if debt <= 0:
        return None
    sD = 0.05 + 0.25 * sE
    v = mcap + debt
    sV = mcap / v * sE + debt / v * sD
    a = s.close.get(shift(d, -12))
    mu = (s.close[d] / a - 1) if a and s.close.get(d) else 0.03
    return (math.log(v / debt) + (mu - 0.5 * sV * sV)) / sV


def altman_z(cur, mcap):
    """Altman's original Z (1968): 1.2 WC/TA + 1.4 RE/TA + 3.3 EBIT/TA + 0.6 MV/TL + 1.0 Sales/TA (below 1.81 = distress)."""
    ta = cur.get("assets") if cur else None
    if not ta or mcap is None:
        return None
    wc = None if cur.get("current_assets") is None or cur.get("current_liab") is None else cur["current_assets"] - cur["current_liab"]
    parts = [div(wc, ta), div(cur.get("retained"), ta), div(cur.get("ebit"), ta), div(mcap, cur.get("liabilities")),
             div(cur.get("revenue"), ta)]
    if any(p is None for p in parts):
        return None
    return 1.2 * parts[0] + 1.4 * parts[1] + 3.3 * parts[2] + 0.6 * parts[3] + 1.0 * parts[4]


def beneish_m(cur, prev):
    """Beneish's 8-ratio M-score (1999); above -1.78 = earnings may be managed."""
    if not cur or not prev:
        return None
    s1, s0 = cur.get("revenue"), prev.get("revenue")
    if not s1 or not s0:
        return None
    dsri = div(div(cur.get("receivables"), s1), div(prev.get("receivables"), s0))
    gmi = div(div(prev.get("gross_profit"), s0), div(cur.get("gross_profit"), s1))

    def aq(y):
        ta = y.get("assets")
        if not ta or y.get("current_assets") is None or y.get("ppe") is None:
            return None
        return 1 - (y["current_assets"] + y["ppe"] + (y.get("securities") or 0)) / ta
    aqi = div(aq(cur), aq(prev))
    sgi = div(s1, s0)

    def dr(y):
        d, p = y.get("dep"), y.get("ppe")
        return div(d, (d or 0) + (p or 0)) if d is not None and p is not None else None
    depi = div(dr(prev), dr(cur))
    sgai = div(div(cur.get("sga"), s1), div(prev.get("sga"), s0))

    def lev(y):
        return div((y.get("current_liab") or 0) + (y.get("lt_debt") or 0), y.get("assets"))
    lvgi = div(lev(cur), lev(prev))
    tata = div(None if cur.get("net_income") is None or cur.get("cfo") is None else cur["net_income"] - cur["cfo"], cur.get("assets"))
    parts = [dsri, gmi, aqi, sgi, depi, sgai, lvgi, tata]
    if any(p is None for p in parts) or any(abs(p) > 50 for p in parts[:7]):
        return None
    return -4.84 + 0.92 * dsri + 0.528 * gmi + 0.404 * aqi + 0.892 * sgi + 0.115 * depi - 0.172 * sgai + 4.679 * tata - 0.327 * lvgi


def fundamental_signals(s, d, known_by=None, mcap=None):
    """Accounting reads from the statements known on `known_by` (default d), with the market value of d."""
    out = {}
    cur, prev, old = s.years_at(known_by or d)
    if not cur:
        return out
    mcap = mcap if mcap is not None else s.mc.get(d)
    ta = cur.get("assets")
    sec = s.sector
    if mcap and mcap > 0:
        out["ey"] = div(cur.get("net_income"), mcap)
        bp = div(cur.get("equity"), mcap)
        out["bp"] = bp if bp is not None and bp > 0 else None
    if ta and cur.get("cfo") is not None and cur.get("net_income") is not None:
        out["accr"] = -(cur["net_income"] - cur["cfo"]) / ta
    if sec not in NO_GPA:
        out["altman"] = altman_z(cur, mcap)
        out["dd"] = distance_to_default(s, d, cur, mcap) if cur.get("liabilities") and s.sector not in NO_DD else None
        out["beneish"] = beneish_m(cur, prev)
    if prev:
        s1, s0 = cur.get("shares"), prev.get("shares")
        if s1 and s0 and s1 > 0 and s0 > 0:
            g = math.log(s1 / s0)
            out["nsi"] = -g if abs(g) < 1.5 else None
        a0 = prev.get("assets")
        if ta and a0 and a0 > 0:
            out["agr"] = -(ta / a0 - 1)
    if sec not in NO_MAGIC and mcap and cur.get("ebit") is not None:
        ev = mcap + (cur.get("lt_debt") or 0) - (cur.get("cash") or 0)
        cap = (cur.get("current_assets") or 0) - (cur.get("current_liab") or 0) + (cur.get("ppe") or 0)
        if ev > 0:
            out["m_ey"] = cur["ebit"] / ev
        if cap > 0.02 * (ta or 0) and cap > 0:
            out["m_roc"] = cur["ebit"] / cap
    # quality minus junk parts
    if ta:
        gp = cur.get("gross_profit") if sec not in NO_GPA else None
        out["q_gpa"] = div(gp, ta)
        out["q_roe"] = div(cur.get("net_income"), cur.get("equity")) if (cur.get("equity") or 0) > 0 else None
        out["q_roa"] = div(cur.get("net_income"), ta)
        out["q_cfoa"] = div(cur.get("cfo"), ta)
        out["q_gm"] = div(gp, cur.get("revenue")) if gp is not None and (cur.get("revenue") or 0) > 0 else None
        if cur.get("cfo") is not None and cur.get("net_income") is not None:
            out["q_acc"] = -(cur["net_income"] - cur["cfo"]) / ta
        out["q_lev"] = None if cur.get("liabilities") is None else -cur["liabilities"] / ta
        if old and old.get("assets"):
            oa = old["assets"]
            if gp is not None and old.get("gross_profit") is not None:
                out["q_dgpa"] = (gp - old["gross_profit"]) / oa
            if cur.get("net_income") is not None and old.get("net_income") is not None:
                out["q_droa"] = (cur["net_income"] - old["net_income"]) / oa
    return out


def market_returns(stocks, days, at):
    """Average member's monthly move: {month_end: r} using last month's members (equal weight)."""
    mkt = {}
    for d in days:
        prev = shift(d, -1)
        rs = [stocks[t].ret[d] for t in at(prev) if t in stocks and d in stocks[t].ret]
        rs = [r for r in rs if -0.95 < r < 5]
        if len(rs) >= 50:
            mkt[d] = sum(rs) / len(rs)
    return mkt


QMJ_PARTS = {
    "profit": ("q_gpa", "q_roe", "q_roa", "q_cfoa", "q_gm", "q_acc"),
    "growth": ("q_dgpa", "q_droa"),
    "safety": ("lowbeta", "q_lev", "lowvol"),
    "payout": ("nsi",),
}


def cross_section(month):
    """Add the models that need the whole month's cross-section: magic formula, quality minus junk, industry momentum."""
    sig = {t: row["sig"] for t, row in month.items()}
    # magic formula: average of the two ranks, only where both exist
    r_ey = pct_ranks({t: s.get("m_ey") for t, s in sig.items() if s.get("m_roc") is not None})
    r_rc = pct_ranks({t: s.get("m_roc") for t, s in sig.items() if s.get("m_ey") is not None})
    for t, s in sig.items():
        s["magic"] = (r_ey[t] + r_rc[t]) / 2 if t in r_ey and t in r_rc else None
    # quality minus junk: each part is the average rank of its inputs, the score the average of the parts (3 of 4 needed)
    ranks = {k: pct_ranks({t: s.get(k) for t, s in sig.items()}) for ks in QMJ_PARTS.values() for k in ks}
    for t, s in sig.items():
        parts = []
        for ks in QMJ_PARTS.values():
            vals = [ranks[k][t] for k in ks if t in ranks[k]]
            if vals:
                parts.append(sum(vals) / len(vals))
        s["qmj"] = sum(parts) / len(parts) if len(parts) >= 3 else None
    # gross profitability on its own (Novy-Marx), and the bottom fifth by distance to default (default-risk warning)
    for t, s_ in sig.items():
        s_["gpa"] = s_.get("q_gpa")
    r_dd = pct_ranks({t: s_.get("dd") for t, s_ in sig.items()})
    for t, s_ in sig.items():
        s_["dd_low"] = (t in r_dd and r_dd[t] <= 0.2) or None
    # industry momentum: the average 12-1 momentum of the sector's members (5 needed)
    by = {}
    for t, row in month.items():
        if row.get("sector") and sig[t].get("mom") is not None:
            by.setdefault(row["sector"], []).append(sig[t]["mom"])
    im = {k: sum(v) / len(v) for k, v in by.items() if len(v) >= 5}
    for t, row in month.items():
        sig[t]["indmom"] = im.get(row.get("sector"))
    return month


def today_month(stocks, members, key, today, mkt, mcaps=None):
    """Scores for the running month: month-end closes up to the latest close (key = the running month's end),
    statements known by today, today's market values where given."""
    month = {}
    for t in members:
        s = stocks.get(t)
        if not s or key not in s.close:
            continue
        sig = price_signals(s, key, mkt)
        sig.update(fundamental_signals(s, key, known_by=today, mcap=(mcaps or {}).get(t) or s.mc.get(key) or s.mc.get(shift(key, -1))))
        month[t] = {"sig": sig, "sector": s.sector}
    return cross_section(month)


def build_panel(stocks, days, at, with_forward=True):
    """{month_end: {ticker: {"sig": {...}, "sector", "f1", "f3", "f12"}}} for members with a close that month."""
    first = shift(days[0], -REG_MONTHS - 1)
    mkt = market_returns(stocks, month_days(first, days[-1]), at)
    panel = {}
    for d in days:
        month = {}
        for t in at(d):
            s = stocks.get(t)
            if not s or d not in s.close:
                continue
            sig = price_signals(s, d, mkt)
            sig.update(fundamental_signals(s, d))
            row = {"sig": sig, "sector": s.sector}
            if with_forward:
                row["f1"], row["f3"], row["f12"] = s.forward(d, 1), s.forward(d, 3), s.forward(d, 12)
            month[t] = row
        panel[d] = cross_section(month)
    return panel, mkt
