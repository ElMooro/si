"""Brain check core: each market idea from the brain notes, written as a rule on free monthly data and tested on history.

Kept free of AWS and of note text. Each rule restates an idea in plain words; the wording is ours, not the note's.

How a rule is tested
  - The rule's measure is worked out month by month (month-end close for prices, monthly average for daily rates).
  - It "fires" in a month when its condition is met. Economic data are shifted by their publication lag, so a month
    only counts once the number was out.
  - The target is what the idea says comes next: the S&P 500's change over the next 3, 6 or 12 months, its worst
    fall over the next 12 months, a recession starting within 12 or 18 months, and so on.
  - Months when the rule fires are compared with all other months, separately for 1996-2009 and 2010-2025, so an
    idea that only worked in one era shows up as such. An "event" is a first firing after six quiet months.
  - Verdicts: held (right direction and big enough in both halves), held_thin (right on the whole sample but the
    history is too short to split), partly (right in one half only), failed, too_few (fewer than 4 events).
The 3, 6 and 12 month windows overlap, so months are not independent; the event counts are the honest sample size.
"""
from __future__ import annotations

import math
import statistics

HALVES = (("1996-01", "2009-12"), ("2010-01", "2025-12"))
START = "1996-01"
GAP = 6

TARGETS = {
    "spx_3m": {"name": "S&P 500, next 3 months", "unit": "%", "thr": 1.5},
    "spx_6m": {"name": "S&P 500, next 6 months", "unit": "%", "thr": 2.0},
    "spx_12m": {"name": "S&P 500, next 12 months", "unit": "%", "thr": 3.0},
    "spx_dd12": {"name": "S&P 500, worst fall within the next 12 months", "unit": "%", "thr": 2.0},
    "rec12": {"name": "Recession starting within 12 months", "unit": "share", "thr": 15.0},
    "rec18": {"name": "Recession starting within 18 months", "unit": "share", "thr": 15.0},
    "eem_6m": {"name": "Emerging market stocks (EEM), next 6 months", "unit": "%", "thr": 2.0},
    "eem_12m": {"name": "Emerging market stocks (EEM), next 12 months", "unit": "%", "thr": 3.0},
    "btc_12m": {"name": "Bitcoin, next 12 months", "unit": "%", "thr": 15.0},
    "eur_3m": {"name": "Euro against the dollar, next 3 months", "unit": "%", "thr": 0.75},
    "dollar_6m": {"name": "Broad dollar, next 6 months", "unit": "%", "thr": 1.0},
    "unrate_12m": {"name": "US unemployment rate, change over the next 12 months", "unit": "pts", "thr": 0.3},
    "spx_vs_eem_6m": {"name": "S&P 500 minus EEM, next 6 months", "unit": "pts", "thr": 2.0},
}


def is_num(v):
    return isinstance(v, (int, float)) and not isinstance(v, bool) and math.isfinite(v)


def add_months(m, k):
    y, mo = int(m[:4]), int(m[5:7]) - 1 + k
    y += mo // 12
    mo %= 12
    return "%04d-%02d" % (y, mo + 1)


def months_between(a, b):
    return (int(b[:4]) - int(a[:4])) * 12 + int(b[5:7]) - int(a[5:7])


def month_range(a, b):
    out, m = [], a
    while m <= b:
        out.append(m)
        m = add_months(m, 1)
    return out


def to_monthly(pairs, how="avg"):
    """pairs [[date, value]] -> {YYYY-MM: value}; how = avg | last | max | min."""
    acc = {}
    for p in pairs or []:
        if not p or len(p) < 2:
            continue
        m, v = str(p[0])[:7], p[1]
        if isinstance(v, str):
            try:
                v = float(v)
            except ValueError:
                continue
        if len(m) != 7 or m[4] != "-" or not is_num(v):
            continue
        acc.setdefault(m, []).append(v)
    f = {"avg": lambda xs: sum(xs) / len(xs), "last": lambda xs: xs[-1], "max": max, "min": min}[how]
    return {m: f(xs) for m, xs in sorted(acc.items())}


def carry(s, months=3):
    """Carry quarterly values forward across the months between releases (at most `months`)."""
    if not s:
        return {}
    ks = sorted(s)
    out = {}
    for i, m in enumerate(ks):
        nxt = ks[i + 1] if i + 1 < len(ks) else add_months(m, months)
        for k in range(min(months, months_between(m, nxt))):
            out[add_months(m, k)] = s[m]
    return out


# ---- measure helpers -------------------------------------------------------------------------------------------
def pct(s, k):
    return {m: (v / s[add_months(m, -k)] - 1) * 100 for m, v in s.items()
            if s.get(add_months(m, -k)) not in (None, 0) and is_num(s.get(add_months(m, -k)))}


def chg(s, k):
    return {m: v - s[add_months(m, -k)] for m, v in s.items() if is_num(s.get(add_months(m, -k)))}


def comb(a, b, f):
    return {m: f(a[m], b[m]) for m in a if m in b and is_num(a[m]) and is_num(b[m])}


def ratio(a, b):
    return {m: a[m] / b[m] for m in a if m in b and b[m]}


def avg_back(s, k):
    out = {}
    for m in s:
        xs = [s.get(add_months(m, -j)) for j in range(k)]
        if all(is_num(x) for x in xs):
            out[m] = sum(xs) / k
    return out


def max_back(s, k, skip=0):
    out = {}
    for m in s:
        xs = [s.get(add_months(m, -j)) for j in range(skip, k + skip)]
        xs = [x for x in xs if is_num(x)]
        if len(xs) >= max(1, k // 2):
            out[m] = max(xs)
    return out


def min_back(s, k, skip=0):
    out = {}
    for m in s:
        xs = [s.get(add_months(m, -j)) for j in range(skip, k + skip)]
        xs = [x for x in xs if is_num(x)]
        if len(xs) >= max(1, k // 2):
            out[m] = min(xs)
    return out


def splice_yoy(new, old):
    """Year change of `new`, with `old`'s year change before `new` has a year of history (two versions of one index)."""
    a, b = pct(new, 12), pct(old, 12)
    first = min(a) if a else None
    out = {m: v for m, v in b.items() if first is None or m < first}
    out.update(a)
    return out


# ---- targets ---------------------------------------------------------------------------------------------------
def fwd_pct(s, k):
    return {m: (s[add_months(m, k)] / v - 1) * 100 for m, v in s.items() if v and is_num(s.get(add_months(m, k)))}


def fwd_chg(s, k):
    return {m: s[add_months(m, k)] - v for m, v in s.items() if is_num(s.get(add_months(m, k)))}


def fwd_drawdown(s, k=12):
    out = {}
    for m, v in s.items():
        nxt = [s.get(add_months(m, j)) for j in range(1, k + 1)]
        if v and all(is_num(x) for x in nxt):
            out[m] = (min(min(nxt), v) / v - 1) * 100
    return out


def fwd_recession(rec, k):
    """1 when a recession month comes within the next k months, for months not already in recession."""
    out = {}
    for m, v in rec.items():
        if v >= 0.5:
            continue
        nxt = [rec.get(add_months(m, j)) for j in range(1, k + 1)]
        if all(is_num(x) for x in nxt):
            out[m] = 100.0 if any(x >= 0.5 for x in nxt) else 0.0
    return out


def build_targets(d):
    t = {}
    spx = d.get("spx") or {}
    if spx:
        t["spx_3m"], t["spx_6m"], t["spx_12m"] = fwd_pct(spx, 3), fwd_pct(spx, 6), fwd_pct(spx, 12)
        t["spx_dd12"] = fwd_drawdown(spx, 12)
    if d.get("usrec"):
        t["rec12"], t["rec18"] = fwd_recession(d["usrec"], 12), fwd_recession(d["usrec"], 18)
    if d.get("eem"):
        t["eem_6m"], t["eem_12m"] = fwd_pct(d["eem"], 6), fwd_pct(d["eem"], 12)
        if spx:
            t["spx_vs_eem_6m"] = comb(fwd_pct(spx, 6), t["eem_6m"], lambda a, b: a - b)
    if d.get("btc"):
        t["btc_12m"] = fwd_pct(d["btc"], 12)
    if d.get("eur"):
        t["eur_3m"] = fwd_pct(d["eur"], 3)
    if d.get("broad"):
        t["dollar_6m"] = fwd_pct(d["broad"], 6)
    if d.get("unrate"):
        t["unrate_12m"] = fwd_chg(d["unrate"], 12)
    return t


# ---- the rules -------------------------------------------------------------------------------------------------
def _need(d, *keys):
    return all(d.get(k) for k in keys)


def m_dollar_yoy(d):
    if d.get("broad") and d.get("broad_old"):
        return splice_yoy(d["broad"], d["broad_old"])
    return pct(d["broad"], 12) if d.get("broad") else {}


def m_credit_first(d):
    hy = d["hy"]
    gap = comb(hy, avg_back(hy, 6), lambda a, b: a - b)
    near_high = comb(d["spx"], max_back(d["spx"], 12), lambda a, b: (a / b - 1) * 100)
    return {m: g for m, g in gap.items() if m in near_high and near_high[m] > -5}


def m_bills_vs_ff(d):
    gap = comb(d["tb3"], d["dff"], lambda a, b: a - b)
    steady = chg(d["dff"], 3)
    return {m: g for m, g in gap.items() if m in steady and steady[m] >= -0.10}


def m_first_cut(d):
    ff = d["dff"]
    out = {}
    for m, v in ff.items():
        prev = ff.get(add_months(m, -1))
        if not is_num(prev):
            continue
        out[m] = 0.0
        if v <= prev - 0.15:
            cuts = [ff.get(add_months(m, -j)) - ff.get(add_months(m, -j - 1))
                    for j in range(1, 19) if is_num(ff.get(add_months(m, -j))) and is_num(ff.get(add_months(m, -j - 1)))]
            hiked = is_num(ff.get(add_months(m, -18))) and prev - ff.get(add_months(m, -18)) > 0.20
            if cuts and min(cuts) > -0.15 and hiked:
                out[m] = 1.0
    return out


def m_resteepen(d):
    c = d["t10y3m"]
    out = {}
    for m, v in c.items():
        back = [c.get(add_months(m, -j)) for j in range(1, 4)]
        out[m] = 1.0 if v > 0 and all(is_num(x) and x < 0 for x in back) else 0.0
    return out


def m_sahm(d):
    u3 = avg_back(d["unrate"], 3)
    return comb(u3, min_back(u3, 12, skip=1), lambda a, b: a - b)


def m_net_liq(d):
    rrp = {m: v * 1000 for m, v in (d.get("rrp") or {}).items()}  # billions -> millions
    nl = {}
    for m, w in d["walcl"].items():
        if m in d["tga"]:
            nl[m] = w - d["tga"][m] - rrp.get(m, 0.0)
    return pct(nl, 3)


def m_dollar_oil(d):
    dy, oy = m_dollar_yoy(d), pct(d["oil"], 12)
    return {m: 1.0 if (dy[m] > 0 and oy[m] > 20) else 0.0 for m in dy if m in oy}


def m_halving(d):
    dates = {"2012-11", "2016-07", "2020-05", "2024-04"}
    s = d.get("btc") or {}
    return {m: (1.0 if m in dates else 0.0) for m in s}


def m_sofr_effr(d):
    return comb(d["sofr_max"], d["effr"], lambda a, b: a - b)


def m_oil_band(d):
    return {m: (1.0 if 40 <= v <= 70 else 0.0) for m, v in d["oil"].items()}


RULES = [
    # key, theme, idea (our words), needs, measure(d), trigger (op, x), target, claimed direction (+1 better, -1 worse), lag,
    # extra: unit of measure, threshold shown on the chart, window (months the rule stays on after an onset)
    dict(key="dollar_surge", theme="Dollar", stated=13,
         idea="A broad dollar more than 5% above a year earlier comes before weaker US stocks",
         needs=("broad",), measure=m_dollar_yoy, op=">", x=5, target="spx_12m", dir=-1, lag=0, unit="% y/y", line=5),
    dict(key="dollar_surge_em", theme="Dollar", stated=13,
         idea="A broad dollar more than 5% above a year earlier hits emerging market stocks",
         needs=("broad", "eem"), measure=m_dollar_yoy, op=">", x=5, target="eem_12m", dir=-1, lag=0, unit="% y/y", line=5),
    dict(key="dollar_oil_em", theme="Dollar", stated=4,
         idea="A rising dollar together with oil up more than 20% in a year is the worst mix for emerging markets",
         needs=("broad", "oil", "eem"), measure=m_dollar_oil, op=">", x=0.5, target="eem_12m", dir=-1, lag=0, unit="on/off"),
    dict(key="rate_gap_dollar", theme="Dollar", stated=6,
         idea="When US short rates rise against euro area short rates, the dollar rises next",
         needs=("tb3", "ea3m", "broad"), measure=lambda d: chg(comb(d["tb3"], d["ea3m"], lambda a, b: a - b), 6),
         op=">", x=0.5, target="dollar_6m", dir=+1, lag=1, unit="pts, 6m change", line=0.5),
    dict(key="milkshake", theme="Dollar", stated=4,
         idea="US 10-year yields rising against German yields pull money into US stocks over emerging markets",
         needs=("dgs10", "bund", "eem"), measure=lambda d: chg(comb(d["dgs10"], d["bund"], lambda a, b: a - b), 6),
         op=">", x=0.5, target="spx_vs_eem_6m", dir=+1, lag=1, unit="pts, 6m change", line=0.5),
    dict(key="yen_surge", theme="Dollar", stated=7,
         idea="A yen jump of more than 4% in a month unwinds carry trades and hits stocks",
         needs=("jpy",), measure=lambda d: pct(d["jpy"], 1), op="<", x=-4, target="spx_3m", dir=-1, lag=0,
         unit="% m/m (USD/JPY)", line=-4),
    dict(key="hy_widen", theme="Credit", stated=11,
         idea="High-yield spreads widening by more than 1 point in three months come before stock market falls",
         needs=("hy",), measure=lambda d: chg(d["hy"], 3), op=">", x=1.0, target="spx_dd12", dir=-1, lag=0,
         unit="pts, 3m change", line=1.0),
    dict(key="baa_widen", theme="Credit", stated=11,
         idea="Corporate (Baa) spreads widening by more than 0.5 point in three months come before stock market falls",
         needs=("baa",), measure=lambda d: chg(d["baa"], 3), op=">", x=0.5, target="spx_dd12", dir=-1, lag=0,
         unit="pts, 3m change", line=0.5),
    dict(key="credit_first", theme="Credit", stated=9,
         idea="Credit cracks first: high-yield spreads rise above their 6-month average while stocks still sit near "
              "their high",
         needs=("hy", "spx"), measure=m_credit_first, op=">", x=0.5, target="spx_dd12", dir=-1, lag=0,
         unit="pts above 6m average", line=0.5),
    dict(key="bills_below_ff", theme="Plumbing", stated=6,
         idea="Treasury bill yields falling well below a steady fed funds rate signal a scramble for collateral",
         needs=("tb3", "dff"), measure=m_bills_vs_ff, op="<", x=-0.40, target="spx_6m", dir=-1, lag=0,
         unit="pts (3m bill minus fed funds)", line=-0.40),
    dict(key="sofr_spike", theme="Plumbing", stated=5,
         idea="SOFR jumping above the fed funds rate (as in September 2019) signals funding stress",
         needs=("sofr_max", "effr"), measure=m_sofr_effr, op=">", x=0.10, target="spx_3m", dir=-1, lag=0,
         unit="pts (monthly high of SOFR minus EFFR)", line=0.10),
    dict(key="reserves_fall", theme="Liquidity", stated=8,
         idea="Bank reserves falling more than 10% in a year means less liquidity and more risk for stocks",
         needs=("reserves",), measure=lambda d: pct(d["reserves"], 12), op="<", x=-10, target="spx_12m", dir=-1, lag=0,
         unit="% y/y", line=-10),
    dict(key="fed_bs_shrink", theme="Liquidity", stated=10,
         idea="A Fed balance sheet smaller than a year earlier is a headwind for stocks",
         needs=("walcl",), measure=lambda d: pct(d["walcl"], 12), op="<", x=0, target="spx_12m", dir=-1, lag=0,
         unit="% y/y", line=0),
    dict(key="fed_bs_shrink_btc", theme="Liquidity", stated=10,
         idea="A Fed balance sheet smaller than a year earlier is a headwind for bitcoin",
         needs=("walcl", "btc"), measure=lambda d: pct(d["walcl"], 12), op="<", x=0, target="btc_12m", dir=-1, lag=0,
         unit="% y/y", line=0),
    dict(key="net_liquidity_up", theme="Liquidity", stated=10,
         idea="Net liquidity (Fed balance sheet minus the Treasury account minus reverse repo) rising over three "
              "months lifts stocks",
         needs=("walcl", "tga"), measure=m_net_liq, op=">", x=0, target="spx_3m", dir=+1, lag=0, unit="% 3m change", line=0),
    dict(key="margin_surge", theme="Liquidity", stated=4,
         idea="Margin debt up more than 40% in a year comes before a stock market unwind",
         needs=("margin",), measure=lambda d: pct(d["margin"], 12), op=">", x=40, target="spx_12m", dir=-1, lag=3,
         unit="% y/y (broker-dealer margin loans)", line=40),
    dict(key="curve_inverted", theme="Rates", stated=8,
         idea="An inverted yield curve (10-year below 3-month) comes before a recession",
         needs=("t10y3m", "usrec"), measure=lambda d: d["t10y3m"], op="<", x=0, target="rec18", dir=+1, lag=0,
         unit="pts", line=0),
    dict(key="curve_inverted_stocks", theme="Rates", stated=5,
         idea="Stocks keep rising for a while after the curve first inverts",
         needs=("t10y3m",), measure=lambda d: d["t10y3m"], op="<", x=0, target="spx_12m", dir=+1, lag=0,
         unit="pts", line=0, window=6),
    dict(key="resteepen", theme="Rates", stated=4,
         idea="The curve turning positive again after an inversion means the recession is close",
         needs=("t10y3m", "usrec"), measure=m_resteepen, op=">", x=0.5, target="rec12", dir=+1, lag=0, unit="on/off",
         window=6),
    dict(key="first_cut", theme="Rates", stated=6,
         idea="The Fed's first cut after a hiking cycle is a bad time to own stocks",
         needs=("dff", "spx"), measure=m_first_cut, op=">", x=0.5, target="spx_dd12", dir=-1, lag=0, unit="on/off",
         window=3),
    dict(key="fed_hiking_em", theme="Rates", stated=13,
         idea="Fed hikes of more than 1.5 points in a year drain dollar liquidity and hit emerging markets",
         needs=("dff", "eem"), measure=lambda d: chg(d["dff"], 12), op=">", x=1.5, target="eem_12m", dir=-1, lag=0,
         unit="pts, 12m change", line=1.5),
    dict(key="yields_plunge", theme="Rates", stated=5,
         idea="A sharp fall in Treasury yields (10-year down more than 1 point in three months) marks a crisis",
         needs=("dgs10", "usrec"), measure=lambda d: chg(d["dgs10"], 3), op="<", x=-1.0, target="rec12", dir=+1, lag=0,
         unit="pts, 3m change", line=-1.0),
    dict(key="yield_spike", theme="Rates", stated=9,
         idea="A fast jump in the 10-year yield (up more than 0.75 point in three months) forces selling across markets",
         needs=("dgs10",), measure=lambda d: chg(d["dgs10"], 3), op=">", x=0.75, target="spx_3m", dir=-1, lag=0,
         unit="pts, 3m change", line=0.75),
    dict(key="btp_bund", theme="Rates", stated=4,
         idea="Italian yields widening over German yields by more than 0.5 point in three months weigh on the euro",
         needs=("btp", "bund", "eur"), measure=lambda d: chg(comb(d["btp"], d["bund"], lambda a, b: a - b), 3),
         op=">", x=0.5, target="eur_3m", dir=-1, lag=1, unit="pts, 3m change", line=0.5),
    dict(key="sahm", theme="Jobs", stated=10,
         idea="A jump in unemployment (half a point above its low of the past year) warns of a violent market fall",
         needs=("unrate", "spx"), measure=m_sahm, op=">=", x=0.5, target="spx_dd12", dir=-1, lag=1,
         unit="pts above the 12m low", line=0.5),
    dict(key="orders_to_jobs", theme="Jobs", stated=8,
         idea="Falling factory orders come first, then layoffs and higher unemployment",
         needs=("neworder", "unrate"), measure=lambda d: pct(d["neworder"], 12), op="<", x=0, target="unrate_12m",
         dir=+1, lag=2, unit="% y/y (core capital goods orders)", line=0),
    dict(key="breadth_narrow", theme="Breadth", stated=5,
         idea="Big stocks pulling away from the equal-weight index (more than 4% in six months) is a late-cycle warning",
         needs=("spy", "rsp"), measure=lambda d: pct(ratio(d["spy"], d["rsp"]), 6), op=">", x=4, target="spx_12m",
         dir=-1, lag=0, unit="% 6m change, SPY/RSP", line=4),
    dict(key="utilities_lead", theme="Breadth", stated=4,
         idea="Utilities beating the S&P 500 by more than 8% in six months is a bearish sign",
         needs=("xlu", "spy"), measure=lambda d: pct(ratio(d["xlu"], d["spy"]), 6), op=">", x=8, target="spx_12m",
         dir=-1, lag=0, unit="% 6m change, XLU/SPY", line=8),
    dict(key="banks_lag", theme="Breadth", stated=5,
         idea="Regional banks lagging the S&P 500 by more than 8% in three months come before broader weakness",
         needs=("kre", "spy"), measure=lambda d: pct(ratio(d["kre"], d["spy"]), 3), op="<", x=-8, target="spx_6m",
         dir=-1, lag=0, unit="% 3m change, KRE/SPY", line=-8),
    dict(key="hang_seng", theme="Global", stated=4,
         idea="A Hang Seng more than 20% below a year earlier signals tight dollar liquidity for everyone",
         needs=("hsi",), measure=lambda d: pct(d["hsi"], 12), op="<", x=-20, target="spx_6m", dir=-1, lag=0,
         unit="% y/y", line=-20),
    dict(key="vix_high", theme="Volatility", stated=8,
         idea="VIX above 30 is a warning sign for stocks",
         needs=("vix",), measure=lambda d: d["vix"], op=">", x=30, target="spx_dd12", dir=-1, lag=0, unit="level", line=30),
    dict(key="gold_spike", theme="Commodities", stated=5,
         idea="Gold up 50% or more in a year signals trouble ahead",
         needs=("gold",), measure=lambda d: pct(d["gold"], 12), op=">=", x=50, target="spx_12m", dir=-1,
         lag=0, unit="% y/y", line=50),
    dict(key="oil_spike", theme="Commodities", stated=6,
         idea="Oil up more than 50% in a year comes before recessions",
         needs=("oil", "usrec"), measure=lambda d: pct(d["oil"], 12), op=">", x=50, target="rec12", dir=+1, lag=0,
         unit="% y/y", line=50),
    dict(key="oil_spike_stocks", theme="Commodities", stated=6,
         idea="Oil up more than 50% in a year hurts stocks",
         needs=("oil",), measure=lambda d: pct(d["oil"], 12), op=">", x=50, target="spx_12m", dir=-1, lag=0,
         unit="% y/y", line=50),
    dict(key="oil_sweet_spot", theme="Commodities", stated=3,
         idea="Oil between $40 and $70 is the sweet spot for stocks",
         needs=("oil",), measure=m_oil_band, op=">", x=0.5, target="spx_12m", dir=+1, lag=0, unit="on/off"),
    dict(key="halving", theme="Crypto", stated=5,
         idea="Bitcoin rises in the year after each halving",
         needs=("btc",), measure=m_halving, op=">", x=0.5, target="btc_12m", dir=+1, lag=0, unit="on/off", gap=1),
]


def make_fire(op, x):
    return {">": lambda v: v > x, "<": lambda v: v < x, ">=": lambda v: v >= x, "<=": lambda v: v <= x}[op]


def fired_months(measure, fire, lag=0, window=0, gap=GAP):
    """Months when the rule is on (shifted by the publication lag), and the onset months."""
    on = {}
    for m, v in measure.items():
        if is_num(v):
            on[add_months(m, lag)] = bool(fire(v))
    ks = sorted(on)
    onsets = []
    for m in ks:
        if not on[m]:
            continue
        back = [on.get(add_months(m, -j)) for j in range(1, gap + 1)]
        if not any(back):
            onsets.append(m)
    if window:
        win = {m: False for m in ks}
        for o in onsets:
            for j in range(window):
                if add_months(o, j) in win:
                    win[add_months(o, j)] = True
        on = win
    return on, onsets


def _mean(xs):
    return sum(xs) / len(xs) if xs else None


def stats_for(on, onsets, target, a, b):
    fire = [target[m] for m in target if a <= m <= b and on.get(m) is True]
    rest = [target[m] for m in target if a <= m <= b and on.get(m) is False]
    ev = [target[m] for m in onsets if a <= m <= b and m in target]
    out = {"months": len(fire), "events": len(ev), "base_months": len(rest)}
    if fire and rest:
        out.update(fire_mean=_mean(fire), base_mean=_mean(rest), event_mean=_mean(ev),
                   fire_up=100.0 * sum(1 for x in fire if x > 0) / len(fire),
                   base_up=100.0 * sum(1 for x in rest if x > 0) / len(rest))
        out["diff"] = out["fire_mean"] - out["base_mean"]
    return out


def judge(st, d, thr):
    if st.get("diff") is None or st["months"] < 3:
        return "n/a"
    e = st["diff"] * d
    return "agrees" if e >= thr else "weak" if e > 0 else "against"


def verdict_of(on, onsets, tgt, rule, last_month):
    thr = TARGETS[rule["target"]]["thr"]
    full_end = min(last_month, HALVES[1][1])
    halves = []
    for a, b in HALVES:
        st = stats_for(on, onsets, tgt, a, b)
        st.update(span=[a, b], call=judge(st, rule["dir"], thr) if st["events"] >= 2 else "thin")
        halves.append(st)
    full = stats_for(on, onsets, tgt, START, full_end)
    full["call"] = judge(full, rule["dir"], thr)
    ev_total = full["events"]
    calls = [h["call"] for h in halves]
    if ev_total < 4:
        verdict = "too_few"
    elif calls == ["agrees", "agrees"]:
        verdict = "held" if min(h["events"] for h in halves) >= 3 else "held_thin"
    elif "thin" in calls or "n/a" in calls:
        verdict = "held_thin" if full["call"] == "agrees" else "partly" if full["call"] == "weak" else "failed"
    elif "agrees" in calls:
        verdict = "partly"
    else:
        verdict = "failed"
    return verdict, halves, full


def evaluate(rule, d, targets, last_month):
    if not _need(d, *rule["needs"]):
        return {"verdict": "no_data"}
    tgt = targets.get(rule["target"])
    if not tgt:
        return {"verdict": "no_data"}
    meas = rule["measure"](d)
    meas = {m: v for m, v in meas.items() if is_num(v)}
    if not meas:
        return {"verdict": "no_data"}
    lag, win, gap = rule.get("lag", 0), rule.get("window", 0), rule.get("gap", GAP)
    on, onsets = fired_months(meas, make_fire(rule["op"], rule["x"]), lag, win, gap)
    verdict, halves, full = verdict_of(on, onsets, tgt, rule, last_month)
    # the same test with the trigger a quarter looser and a quarter tighter (numeric triggers away from zero only)
    robust = None
    if rule.get("unit") != "on/off" and rule["x"] != 0:
        checks = []
        for k in (0.75, 1.25):
            o2, s2 = fired_months(meas, make_fire(rule["op"], rule["x"] * k), lag, win, gap)
            checks.append({"x": round(rule["x"] * k, 4), "verdict": verdict_of(o2, s2, tgt, rule, last_month)[0]})
        robust = {"checks": checks, "same": all(c["verdict"] in ("held", "held_thin") for c in checks)
                  if verdict in ("held", "held_thin") else None}
    ks = sorted(meas)
    now_m = max(on) if on else None
    return {"verdict": verdict, "halves": halves, "full": full, "first": ks[0], "robust": robust,
            "measure_month": ks[-1], "measure_now": meas[ks[-1]], "on_now": bool(on.get(now_m)) if now_m else None,
            "on_month": now_m, "onsets": onsets[-12:], "events_total": full["events"],
            "chart": [[m, meas[m], 1 if on.get(add_months(m, lag)) else 0] for m in ks if m >= START]}


VERDICT_ORDER = {"held": 0, "held_thin": 1, "partly": 2, "failed": 3, "too_few": 4, "no_data": 5}


def strength(res, rule):
    f = res.get("full") or {}
    if f.get("diff") is None:
        return 0.0
    return f["diff"] * rule["dir"] / TARGETS[rule["target"]]["thr"]


def corr(xs, ys):
    n = len(xs)
    if n < 8:
        return None
    mx, my = sum(xs) / n, sum(ys) / n
    sx = math.sqrt(sum((x - mx) ** 2 for x in xs))
    sy = math.sqrt(sum((y - my) ** 2 for y in ys))
    if not sx or not sy:
        return None
    return sum((x - mx) * (y - my) for x, y in zip(xs, ys)) / (sx * sy)


def median(xs):
    return statistics.median(xs) if xs else None
