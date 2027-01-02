"""rv_build -- one market regime decision from every engine (pure Python, no I/O).

Khalid, 2026-12-19 17:48 UTC: "consolidate all my engines to be able to come up with one unified decision that takes all the
info from various engines and process them and analyze them to come up with one single decision for ex: risk on , risk off,
inflation, deflation etc".

Seven axes, each a forecast of where something goes next, each with its own outcome so it can be scored:
  risk       on / off        S&P 500 beats 3-month bills over the next 3 months
  growth     up / down       industrial production and payrolls growth (12-month) higher in 6 months of data
  inflation  up / down       CPI inflation (12-month) higher in 6 months of data ("inflation" / "disinflation")
  liquidity  looser / tighter  Chicago Fed financial conditions index lower (looser) in 3 months
  credit     easing / stress   ICE BofA high yield spread narrower in 3 months
  rates      up / down       10-year Treasury yield higher in 3 months
  dollar     up / down       dollar index higher in 3 months

Each axis reads legs: readings from the system's engines (quant tools, combined score, beta vs leaders, earnings growth, the
regime engine, the regime board, US cycle) and from FRED. Every leg is a month-end value known at that month's end (monthly
releases lagged a month or two), turned into a z-score against its own past only, clipped to +-2.5 and scaled to +-1, signed so
plus means the axis goes up. A leg's weight is its tested edge on 1996-2010 only: the t-stat of its correlation with the axis
outcome (overlapping windows counted once per horizon), 0 below 1, capped at 3. Weights are then frozen and 2011 onward is
judged with them, never seen while setting them. The axis score is the weighted average of its legs, the call is up when the
score is above +0.10, down below -0.10, mixed between; the odds come from a logistic fit of the outcome on the score, also on
1996-2010 only. The headline is the risk call plus the growth x inflation quadrant.
"""
import math

from rv_math import (mi, ym, shift, month_range, last_in_month, monthly_known, ffill, pct_chg, diff, mean_back, vs_mean,
                     ratio_to_mean, neg, combine, expanding_z, pearson, ic_t, logistic_fit, logistic_p, curve_stats)

VERSION = "1.3.2"
TRAIN = ("1996-01", "2010-12")
TEST_FROM = "2011-01"
START = "1985-01"
T_MIN, W_CAP, CALL_BAND = 1.0, 3.0, 0.10
SIDE = 0.11              # the least a risk score says while the risk on, risk off engine holds its call; just outside CALL_BAND

AXES = [
    {"id": "risk", "name": "Risk", "up": "Risk on", "down": "Risk off", "mixed": "Mixed", "h": 3,
     "outcome": "S&P 500 return minus 3-month bills over the next 3 months"},
    {"id": "growth", "name": "Growth", "up": "Growth picking up", "down": "Growth slowing", "mixed": "Growth steady", "h": 6,
     "outcome": "Industrial production and payrolls growth (12-month) six months of data later"},
    {"id": "inflation", "name": "Inflation", "up": "Inflation rising", "down": "Disinflation", "mixed": "Inflation steady", "h": 6,
     "outcome": "CPI inflation (12-month) six months of data later"},
    {"id": "liquidity", "name": "Liquidity", "up": "Liquidity loosening", "down": "Liquidity tightening", "mixed": "Liquidity steady", "h": 3,
     "outcome": "Chicago Fed financial conditions index three months later (lower = looser)"},
    {"id": "credit", "name": "Credit", "up": "Credit easing", "down": "Credit stress rising", "mixed": "Credit steady", "h": 3,
     "outcome": "ICE BofA US high yield spread three months later (narrower = easing)"},
    {"id": "rates", "name": "Rates", "up": "Yields rising", "down": "Yields falling", "mixed": "Yields steady", "h": 3,
     "outcome": "10-year Treasury yield three months later"},
    {"id": "dollar", "name": "Dollar", "up": "Dollar rising", "down": "Dollar falling", "mixed": "Dollar steady", "h": 3,
     "outcome": "Dollar index three months later"},
]
AXIS = {a["id"]: a for a in AXES}

# monthly FRED series and the months between the reference month and the end of the month it is known in
FRED_MONTHLY_LAG = {"CPIAUCSL": 1, "CPILFESL": 1, "PCEPILFE": 2, "PPIACO": 1, "MICH": 1, "PCOPPUSDM": 1, "AHETPI": 1,
                    "CUSR0000SAH1": 1, "INDPRO": 1, "PAYEMS": 1, "UNRATE": 1, "PERMIT": 1, "HOUST": 1, "CFNAI": 1, "RSAFS": 1,
                    "UMCSENT": 1, "NEWORDER": 2, "SAHMREALTIME": 1, "IPMAN": 1, "TCU": 1, "TB3MS": 1, "M2SL": 2,
                    "TOTRESNS": 2, "BOGMBASE": 2, "DRTSCILM": 2, "HQMCB10YRP": 1}
FRED_DAILY = ["DCOILWTICO", "T10YIE", "T5YIFR", "GASREGW", "ICSA", "T10Y3M", "T10Y2Y", "DGS10", "DGS2", "DGS3MO", "DFF", "NFCI",
              "ANFCI", "STLFSI4", "WALCL", "WTREGEN", "RRPONTSYD", "BAA10Y", "AAA10Y", "DTWEXBGS", "DTWEXB", "VIXCLS", "VXVCLS"]


def _num(v):
    return v if isinstance(v, (int, float)) and not (isinstance(v, float) and math.isnan(v)) else None


def _monthly_from_arrays(dates, vals):
    return last_in_month([(d, _num(v)) for d, v in zip(dates or [], vals or []) if _num(v) is not None])


def _month_list(months, vals):
    return {m: _num(v) for m, v in zip(months or [], vals or []) if _num(v) is not None}


def build_panel(inp, end):
    """every raw monthly series the legs read, keyed by name, each {ym: value known at the end of ym}."""
    months = month_range(START, end)
    P = {}
    fred = inp.get("fred") or {}
    for sid, lag in FRED_MONTHLY_LAG.items():
        if fred.get(sid):
            P[sid] = monthly_known(fred[sid], lag)
    for sid in FRED_DAILY:
        if fred.get(sid):
            P[sid] = last_in_month(fred[sid])
    if "DRTSCILM" in P:
        P["DRTSCILM"] = ffill(P["DRTSCILM"], months, 4)
    wh = inp.get("wh") or {}
    for sid in ("BAMLH0A0HYM2", "BAMLH0A3HYC", "BAMLC0A0CM"):
        if wh.get(sid):
            P[sid] = last_in_month(wh[sid])
    spx = inp.get("spx") or []
    if spx:
        P["SPX"] = last_in_month(spx)
    # Fed net liquidity: balance sheet minus Treasury account minus reverse repos ($bn)
    if "WALCL" in P and "WTREGEN" in P:
        rrp = P.get("RRPONTSYD") or {}
        P["NETLIQ"] = {m: P["WALCL"][m] / 1000.0 - P["WTREGEN"][m] / 1000.0 - rrp.get(m, 0.0)
                       for m in P["WALCL"] if m in P["WTREGEN"]}
    # dollar index: the earnings growth engine's ICE-formula index from the Fed's H.10 rates (1990 on), broad dollar after
    eg = inp.get("eg_hist") or {}
    if eg.get("months"):
        f = eg.get("fields") or {}
        P["DXY"] = _month_list(eg["months"], f.get("dxy"))
        for k in ("net", "beat", "eps_yoy_known", "rev_net", "med_acc", "erp"):
            P["EG_" + k] = _month_list(eg["months"], f.get(k))
    if not P.get("DXY") and "DTWEXBGS" in P:
        P["DXY"] = dict(P["DTWEXBGS"])
    qm = inp.get("qt_market") or {}
    if qm.get("d"):
        P["QT_VRP"] = _monthly_from_arrays(qm["d"], [(_num(v) - _num(g)) if _num(v) is not None and _num(g) is not None else None
                                                     for v, g in zip(qm.get("vix") or [], qm.get("garch21") or [])])
        P["QT_GARCH"] = _monthly_from_arrays(qm["d"], qm.get("garch21"))
        P["QT_TURB"] = _monthly_from_arrays(qm["d"], qm.get("turb_pct"))
        P["QT_AR_SHIFT"] = _monthly_from_arrays(qm["d"], qm.get("ar_shift"))
    qt = inp.get("qt_timing") or {}
    if qt.get("d"):
        P["QT_VTS"] = _monthly_from_arrays(qt["d"], qt.get("vts"))
        P["QT_RAI"] = _monthly_from_arrays(qt["d"], qt.get("rai"))
        P["QT_SKEW"] = _monthly_from_arrays(qt["d"], qt.get("skew"))
        P["QT_LIQCH"] = _monthly_from_arrays(qt["d"], qt.get("liq_ch"))
    if qt.get("m"):
        P["QT_CAPE"] = _month_list(qt["m"], qt.get("cape"))
        P["QT_ECY"] = _month_list(qt["m"], qt.get("ecy"))
    cs = (inp.get("cs_hist") or {}).get("assets") or {}
    for code, name in (("SPY", "CS_SPY"), ("TLT", "CS_TLT"), ("IEF", "CS_IEF"), ("GLD", "CS_GLD"), ("GCUSD", "CS_GOLD"),
                       ("DX-Y.NYB", "CS_DXY"), ("HYG", "CS_HYG"), ("CLUSD", "CS_OIL")):
        if cs.get(code):
            P[name] = {r[0]: _num(r[1]) for r in cs[code] if isinstance(r, (list, tuple)) and len(r) >= 2 and _num(r[1]) is not None}
    bl = inp.get("bl_series") or {}
    if bl.get("d"):
        P["BL_RUN"] = _monthly_from_arrays(bl["d"], bl.get("run"))
    rb = inp.get("rb_hist") or {}
    for p, rows in sorted(((rb.get("pillars") or {}).items())):
        for k, v in (rows or {}).items():
            if _num(v) is not None:
                P.setdefault("RB_" + k, {})[p] = v
    rg = inp.get("regime") or {}
    if rg.get("regime_strip"):
        code = {"GOLDILOCKS": (1, -1), "REFLATION": (1, 1), "STAGFLATION": (-1, 1), "DEFLATION-BUST": (-1, -1)}
        # the regime engine classifies the month it names from data released after it: known a month later
        P["RG_GROWTH"] = {shift(m, 1): float(code[q][0]) for m, q in rg["regime_strip"] if q in code}
        P["RG_INFL"] = {shift(m, 1): float(code[q][1]) for m, q in rg["regime_strip"] if q in code}
    uc = (inp.get("us_cycle") or {}).get("charts") or {}
    if (uc.get("claims") or {}).get("points"):
        P["UC_CLAIMS"] = last_in_month(uc["claims"]["points"])
    return months, P


def _yoy_forecast_change(level, horizon=6, years=5):
    """the turn forecast (the chart's Fcst): known drop-out months plus the series' own long-run growth.
    change in 12-month growth `horizon` months ahead = forecast YoY(t+h) - YoY(t)."""
    out = {}
    for m, v in level.items():
        past = level.get(shift(m, -12 * years))
        base_now = level.get(shift(m, -12))
        base_fut = level.get(shift(m, horizon - 12))
        if not past or not base_now or not base_fut or past <= 0 or v <= 0:
            continue
        g = (v / past) ** (1.0 / years)
        fut = v * g ** (horizon / 12.0)
        out[m] = (fut / base_fut - 1) * 100 - (v / base_now - 1) * 100
    return out


def legs(P):
    """[(id, axis, name, source, series)] -- series signed so plus = axis goes up."""
    L = []

    def add(axis, lid, name, source, s):
        if s:
            L.append({"id": lid, "axis": axis, "name": name, "source": source, "s": s})

    spx = P.get("SPX") or {}
    hy = P.get("BAMLH0A0HYM2") or {}
    ccc = P.get("BAMLH0A3HYC") or {}
    baa = P.get("BAA10Y") or {}
    cpi = P.get("CPIAUCSL") or {}
    ip = P.get("INDPRO") or {}
    pay = P.get("PAYEMS") or {}
    nfci = P.get("NFCI") or {}
    dgs10 = P.get("DGS10") or {}
    dxy = P.get("DXY") or {}
    oil = P.get("DCOILWTICO") or {}
    # --- risk
    add("risk", "trend10", "S&P 500 above its 10-month average", "quant tools (trend)", ratio_to_mean(spx, 10))
    add("risk", "mom12", "S&P 500 12-1 momentum", "quant tools (momentum)", combine(pct_chg(spx, 12), pct_chg(spx, 1), lambda a, b: a - b))
    add("risk", "ccc_trend", "CCC spread vs its 1-year average (narrower = on)", "quant tools (credit trend)", neg(vs_mean(ccc, 12)))
    add("risk", "vrp", "VIX above GARCH forecast (fear premium)", "quant tools (VRP)", P.get("QT_VRP"))
    add("risk", "vts", "VIX below 3-month VIX (calm term structure)", "quant tools (VIX curve)", neg(P.get("QT_VTS") or {}))
    add("risk", "netliq", "Fed net liquidity, 3-month change", "quant tools (Fed net liquidity)", diff(P.get("NETLIQ") or {}, 3))
    add("risk", "rai", "Risk appetite index", "quant tools (risk appetite)", P.get("QT_RAI"))
    add("risk", "blead", "High beta running vs S&P 500 (21 days)", "beta vs leaders", P.get("BL_RUN"))
    add("risk", "cscore", "Combined score, S&P 500", "combined score", P.get("CS_SPY"))
    add("risk", "beat", "Earnings beat rate vs a year ago", "earnings growth", diff(P.get("EG_beat") or {}, 12))
    add("risk", "breadth", "Earnings breadth (growing minus falling)", "earnings growth", P.get("EG_net"))
    add("risk", "dxy_fall", "Dollar index falling over 12 months", "earnings growth (DXY)", neg(pct_chg(dxy, 12)))
    add("risk", "nfci", "Financial conditions loose (Chicago Fed)", "FRED NFCI", neg(nfci))
    add("risk", "rb_risk", "Regime board risk pillar", "regime board", P.get("RB_risk"))
    add("risk", "cape", "Valuation: CAPE (cheaper = on)", "quant tools (CAPE)", neg(P.get("QT_CAPE") or {}))
    add("risk", "turb", "Turbulence across markets (lower = on)", "quant tools (fragility)", neg(P.get("QT_TURB") or {}))
    # --- growth
    add("growth", "curve", "Yield curve, 10-year minus 3-month", "FRED / regime board", P.get("T10Y3M"))
    add("growth", "claims", "Jobless claims vs a year ago (falling = up)", "FRED / US cycle", neg(pct_chg(P.get("ICSA") or {}, 12)))
    add("growth", "permits", "Building permits, 12-month change", "FRED", pct_chg(P.get("PERMIT") or {}, 12))
    add("growth", "spx6", "S&P 500, 6-month return", "quant tools (S&P closes)", pct_chg(spx, 6))
    add("growth", "spread6", "Baa spread, 6-month change (narrowing = up)", "FRED", neg(diff(baa, 6)))
    add("growth", "cfnai", "Chicago Fed activity index, 3-month average", "FRED", mean_back(P.get("CFNAI") or {}, 3))
    add("growth", "sent", "Consumer sentiment vs a year ago", "FRED", diff(P.get("UMCSENT") or {}, 12))
    add("growth", "orders", "Core capital goods orders, 12-month change", "FRED", pct_chg(P.get("NEWORDER") or {}, 12))
    add("growth", "copper", "Copper price, 12-month change", "FRED", pct_chg(P.get("PCOPPUSDM") or {}, 12))
    add("growth", "eg_net", "Earnings breadth (growing minus falling)", "earnings growth", P.get("EG_net"))
    add("growth", "base_ip", "Base effects: industrial production turn forecast", "turns (YoY forecast)", _yoy_forecast_change(ip))
    add("growth", "base_pay", "Base effects: payrolls turn forecast", "turns (YoY forecast)", _yoy_forecast_change(pay))
    add("growth", "rg_growth", "Regime engine growth momentum", "regime engine", P.get("RG_GROWTH"))
    add("growth", "rb_growth", "Regime board growth pillar", "regime board", P.get("RB_growth"))
    add("growth", "sahm", "Sahm rule (lower = up)", "FRED / US cycle", neg(P.get("SAHMREALTIME") or {}))
    add("growth", "nfci_g", "Financial conditions loose (Chicago Fed)", "FRED NFCI", neg(nfci))
    # --- inflation
    add("inflation", "base_cpi", "Base effects: CPI turn forecast", "turns (YoY forecast)", _yoy_forecast_change(cpi))
    add("inflation", "oil12", "Oil price, 12-month change", "FRED", pct_chg(oil, 12))
    add("inflation", "oil3", "Oil price, 3-month change", "FRED", pct_chg(oil, 3))
    add("inflation", "cpi_mom", "CPI 3-month pace minus 12-month", "FRED", combine(pct_chg(cpi, 3), pct_chg(cpi, 12), lambda a, b: a * 4 - b))
    add("inflation", "ppi_mom", "Producer prices 3-month pace minus 12-month", "FRED",
        combine(pct_chg(P.get("PPIACO") or {}, 3), pct_chg(P.get("PPIACO") or {}, 12), lambda a, b: a * 4 - b))
    add("inflation", "bei", "10-year breakeven, 3-month change", "FRED", diff(P.get("T10YIE") or {}, 3))
    add("inflation", "dxy_infl", "Dollar index falling over 12 months", "earnings growth (DXY)", neg(pct_chg(dxy, 12)))
    add("inflation", "gas", "Gasoline price, 3-month change", "FRED", pct_chg(P.get("GASREGW") or {}, 3))
    add("inflation", "mich", "Consumers' 1-year inflation expectation minus CPI", "FRED",
        combine(P.get("MICH") or {}, pct_chg(cpi, 12), lambda a, b: a - b))
    add("inflation", "copper_i", "Copper price, 12-month change", "FRED", pct_chg(P.get("PCOPPUSDM") or {}, 12))
    add("inflation", "shelter", "Shelter CPI 6-month pace minus 12-month", "FRED",
        combine(pct_chg(P.get("CUSR0000SAH1") or {}, 6), pct_chg(P.get("CUSR0000SAH1") or {}, 12), lambda a, b: a * 2 - b))
    add("inflation", "rg_infl", "Regime engine inflation momentum", "regime engine", P.get("RG_INFL"))
    add("inflation", "rb_infl", "Regime board inflation pillar", "regime board", P.get("RB_inflation"))
    add("inflation", "m2", "Money supply M2, 12-month growth", "FRED", pct_chg(P.get("M2SL") or {}, 12))
    # --- liquidity (plus = looser ahead)
    add("liquidity", "netliq_l", "Fed net liquidity, 3-month change", "quant tools (Fed net liquidity)", diff(P.get("NETLIQ") or {}, 3))
    add("liquidity", "m2_l", "Money supply M2, 12-month growth", "FRED", pct_chg(P.get("M2SL") or {}, 12))
    add("liquidity", "ff6", "Fed funds rate, 6-month change (cuts = looser)", "FRED / regime board", neg(diff(P.get("DFF") or {}, 6)))
    add("liquidity", "nfci_mom", "Financial conditions, 3-month change (loosening)", "FRED NFCI", neg(diff(nfci, 3)))
    add("liquidity", "nfci_lvl", "Financial conditions tight (mean reversion)", "FRED NFCI", nfci)
    add("liquidity", "stlfsi", "St. Louis Fed stress index (high = loosening ahead)", "FRED", P.get("STLFSI4"))
    add("liquidity", "curve_l", "Yield curve, 10-year minus 3-month", "FRED", P.get("T10Y3M"))
    add("liquidity", "dxy_l", "Dollar index falling over 12 months", "earnings growth (DXY)", neg(pct_chg(dxy, 12)))
    add("liquidity", "rb_liq", "Regime board liquidity pillar", "regime board", P.get("RB_liquidity"))
    add("liquidity", "spx_l", "S&P 500, 3-month return", "quant tools (S&P closes)", pct_chg(spx, 3))
    add("liquidity", "hqm_turn", "Top-quality corporate yields upside down, Coppock, 2-month change (your turn line)", "FRED HQMCB10YRP", turn_line(P.get("HQMCB10YRP")))
    # --- credit (plus = spreads narrower ahead)
    add("credit", "hy_trend", "High yield spread vs its 1-year average (narrowing = easing)", "quant tools (credit trend)", neg(vs_mean(hy, 12)))
    add("credit", "hy_lvl", "High yield spread level (wide = mean reversion)", "FRED / warehouse", hy)
    add("credit", "spx3_c", "S&P 500, 3-month return", "quant tools (S&P closes)", pct_chg(spx, 3))
    add("credit", "vix_c", "VIX, 3-month change (falling = easing)", "FRED", neg(diff(P.get("VIXCLS") or {}, 3)))
    add("credit", "sloos", "Banks tightening loan standards (lower = easing)", "FRED / US cycle", neg(P.get("DRTSCILM") or {}))
    add("credit", "eg_net_c", "Earnings breadth (growing minus falling)", "earnings growth", P.get("EG_net"))
    add("credit", "claims_c", "Jobless claims vs a year ago (falling = easing)", "FRED / US cycle", neg(pct_chg(P.get("ICSA") or {}, 12)))
    add("credit", "nfci_c", "Financial conditions, 3-month change (loosening)", "FRED NFCI", neg(diff(nfci, 3)))
    add("credit", "vrp_c", "VIX above GARCH forecast (fear premium)", "quant tools (VRP)", P.get("QT_VRP"))
    add("credit", "netliq_c", "Fed net liquidity, 3-month change", "quant tools (Fed net liquidity)", diff(P.get("NETLIQ") or {}, 3))
    # --- rates (plus = 10-year higher ahead)
    add("rates", "y_mom", "10-year yield, 3-month change (trend)", "FRED", diff(dgs10, 3))
    add("rates", "y_cpi", "CPI 3-month pace minus 12-month", "FRED", combine(pct_chg(cpi, 3), pct_chg(cpi, 12), lambda a, b: a * 4 - b))
    add("rates", "y_claims", "Jobless claims vs a year ago (falling = higher yields)", "FRED", neg(pct_chg(P.get("ICSA") or {}, 12)))
    add("rates", "y_oil", "Oil price, 3-month change", "FRED", pct_chg(oil, 3))
    add("rates", "y_spx", "S&P 500, 3-month return", "quant tools (S&P closes)", pct_chg(spx, 3))
    add("rates", "y_real", "10-year yield minus Fed funds (steep = falling ahead)", "FRED / regime board",
        neg(combine(dgs10, P.get("DFF") or {}, lambda a, b: a - b)))
    add("rates", "y_bei", "10-year breakeven, 3-month change", "FRED", diff(P.get("T10YIE") or {}, 3))
    add("rates", "y_rb", "Regime board rates pillar", "regime board", P.get("RB_rates"))
    add("rates", "y_cs_tlt", "Combined score, long Treasuries (low = yields up)", "combined score", neg(P.get("CS_TLT") or {}))
    # --- dollar (plus = dollar higher ahead)
    add("dollar", "d_mom", "Dollar index 12-1 momentum", "earnings growth (DXY)", combine(pct_chg(dxy, 12), pct_chg(dxy, 1), lambda a, b: a - b))
    add("dollar", "d_mom3", "Dollar index, 3-month change", "earnings growth (DXY)", pct_chg(dxy, 3))
    add("dollar", "d_vix", "VIX, 3-month change (fear lifts the dollar)", "FRED", diff(P.get("VIXCLS") or {}, 3))
    add("dollar", "d_spx", "S&P 500, 3-month return (risk-on weighs on the dollar)", "quant tools (S&P closes)", neg(pct_chg(spx, 3)))
    add("dollar", "d_copper", "Copper price, 12-month change (inverse)", "FRED", neg(pct_chg(P.get("PCOPPUSDM") or {}, 12)))
    add("dollar", "d_2y", "2-year yield, 3-month change", "FRED", diff(P.get("DGS2") or {}, 3))
    add("dollar", "d_cs", "Combined score, dollar index", "combined score", P.get("CS_DXY"))
    add("dollar", "d_carry", "Regime board carry pillar (carry trades on = dollar falling)", "regime board", neg(P.get("RB_carry") or {}))
    return L


def turn_line(y):
    """Khalid's liquidity turn line (2027-01-02), 1/FRED:HQMCB10YRP monthly in Coppock as his chart draws it: its change over two months.
    Its full record against US liquidity is data/liquidity-turn.json (justhodl-liquidity-history)."""
    x = {m: 1 / v for m, v in (y or {}).items() if v}
    s = {m: (x[m] / x[shift(m, -14)] - 1) * 100 + (x[m] / x[shift(m, -11)] - 1) * 100 for m in x if shift(m, -14) in x and shift(m, -11) in x}
    c = {m: sum((10 - j) * s[shift(m, -j)] for j in range(10)) / 55 for m in s if all(shift(m, -j) in s for j in range(10))}
    return diff(c, 2)


def outcomes(P, months):
    """{axis: {ym: forward change}} with the horizon of each axis; growth/inflation use data released by ym+h."""
    out = {}
    spx = P.get("SPX") or {}
    tb = P.get("TB3MS") or {}
    r = {}
    for m in months:
        a, b = spx.get(m), spx.get(shift(m, 3))
        if a and b:
            bill = (tb.get(shift(m, 1)) or 0.0) / 4.0
            r[m] = (b / a - 1) * 100 - bill
    out["risk"] = r

    def yoy_change(level, h):
        y = pct_chg(level, 12)
        return {m: y[shift(m, h)] - y[m] for m in y if shift(m, h) in y}
    ipc = yoy_change(P.get("INDPRO") or {}, 6)
    payc = yoy_change(P.get("PAYEMS") or {}, 6)
    tr = [m for m in months if TRAIN[0] <= m <= TRAIN[1]]

    def sd(s):
        xs = [s[m] for m in tr if m in s]
        if len(xs) < 12:
            return 1.0
        mu = sum(xs) / len(xs)
        return math.sqrt(sum((x - mu) ** 2 for x in xs) / len(xs)) or 1.0
    si, sp = sd(ipc), sd(payc)
    out["growth"] = {m: (ipc[m] / si + payc[m] / sp) / 2 for m in ipc if m in payc}
    out["inflation"] = yoy_change(P.get("CPIAUCSL") or {}, 6)
    nf = P.get("NFCI") or {}
    out["liquidity"] = {m: -(nf[shift(m, 3)] - nf[m]) for m in nf if shift(m, 3) in nf}
    hy = P.get("BAMLH0A0HYM2") or {}
    out["credit"] = {m: -(hy[shift(m, 3)] - hy[m]) for m in hy if shift(m, 3) in hy}
    y = P.get("DGS10") or {}
    out["rates"] = {m: y[shift(m, 3)] - y[m] for m in y if shift(m, 3) in y}
    d = P.get("DXY") or {}
    out["dollar"] = {m: (d[shift(m, 3)] / d[m] - 1) * 100 for m in d if shift(m, 3) in d and d[m]}
    return out


def _within(m, a, b):
    return a <= m <= b


def switched(doc, as_of, months):
    """the risk call of the risk on, risk off engine as this page's own risk score, or None when it is missing or more than four days
    behind the S&P 500 (this page's own readings then make the call, as they did until 2026-12-31).

    The score is the balance of the metrics' votes. That engine keeps its call until the other side is clear, so the balance can sit on
    the wrong side of zero for a while: there the score stops at SIDE. Whoever reads the score alone still reads the same call."""
    from datetime import date
    c, m = (doc or {}).get("call") or {}, (doc or {}).get("months") or {}
    try:
        if c.get("state") not in ("on", "off") or abs((date.fromisoformat(as_of) - date.fromisoformat(doc["as_of"])).days) > 4:
            return None
        out = {k: (max(s, SIDE) if on else min(s, -SIDE)) for k, s, on in zip(m["m"], m["score"], m["on"]) if s is not None and on is not None and k in months}
    except (KeyError, TypeError, ValueError):
        return None
    return out if doc["as_of"][:7] in out and len(out) > 300 else None


def switch_legs(doc):
    """the metrics behind that call in the shape of this page's readings: one vote each, no weight for the ones that only stand beside it"""
    of, out = float(doc["call"]["of"]), []
    for g in doc.get("metrics") or []:
        r, v = g.get("record") or {}, g.get("vote") or 0
        falls = {k: [(r.get(k) or {}).get(x) for x in ("fall_on", "fall_off", "luck")] for k in ("early", "late")}
        out.append({"id": g["id"], "name": g["name"], "source": g["group"].lower(), "w": 1.0 if g.get("votes") else 0.0, "z": None, "raw": g.get("value"), "lean": "up" if v > 0 else ("down" if v < 0 else "flat"),
                    "pull": round(v / of, 3) if g.get("votes") else 0.0, "train": None, "test": None, "tested": bool(g.get("votes")), "falls": falls, "moves": g.get("moves")})
    return out


def fit_and_score(L, months, Y, end, given=None):
    """standardize legs, set weights on 1996-2010, score every month, call, odds and the tested record of every axis.
    given: {axis: score by month} of an axis whose call another engine makes; it is judged like the others."""
    for g in L:
        g["z"] = {m: v / 2.5 for m, v in expanding_z(g["s"], months).items()}
    res = {}
    for a in AXES:
        ax, h = a["id"], a["h"]
        y = Y.get(ax) or {}
        mine = [g for g in L if g["axis"] == ax]
        for g in mine:
            def stat(lo, hi):
                pairs = [(g["z"][m], y[m]) for m in months if _within(m, lo, hi) and m in g["z"] and m in y]
                if len(pairs) < 24:
                    return None
                ic = pearson([p[0] for p in pairs], [p[1] for p in pairs])
                hit = sum(1 for p in pairs if (p[0] > 0) == (p[1] > 0) and p[0] != 0) / float(len(pairs)) * 100
                return {"n": len(pairs), "ic": round(ic, 3) if ic is not None else None,
                        "t": round(ic_t(ic, len(pairs), h), 2) if ic is not None else None, "hit": round(hit, 1)}
            g["train"] = stat(*TRAIN)
            g["test"] = stat(TEST_FROM, end)
            t = (g["train"] or {}).get("t")
            g["w"] = round(min(W_CAP, t), 2) if (t is not None and t >= T_MIN and (g["train"] or {}).get("n", 0) >= 48) else 0.0
        score = {}
        for m in months:
            num = den = 0.0
            for g in mine:
                if g["w"] > 0 and m in g["z"]:
                    num += g["w"] * g["z"][m]
                    den += g["w"]
            if den > 0:
                score[m] = num / den
        own = score
        score = (given or {}).get(ax) or score
        trp = [(score[m], 1 if y[m] > 0 else 0) for m in months if _within(m, *TRAIN) and m in score and m in y]
        la, lb = logistic_fit([p[0] for p in trp], [p[1] for p in trp]) if len(trp) >= 24 else (0.0, 0.0)

        def call(s):
            return "up" if s > CALL_BAND else ("down" if s < -CALL_BAND else "mixed")

        def judge(lo, hi):
            rows = [(score[m], y[m]) for m in months if _within(m, lo, hi) and m in score and m in y]
            if len(rows) < 12:
                return None
            called = [(s, v) for s, v in rows if call(s) != "mixed"]
            hits = sum(1 for s, v in called if (s > 0) == (v > 0))
            ups = sum(1 for _, v in rows if v > 0)
            ic = pearson([s for s, _ in rows], [v for _, v in rows])
            up_rows = [v for s, v in rows if call(s) == "up"]
            dn_rows = [v for s, v in rows if call(s) == "down"]
            return {"n": len(rows), "called": len(called), "hit": round(hits / float(len(called)) * 100, 1) if called else None,
                    "base_up": round(ups / float(len(rows)) * 100, 1),
                    "best_guess": round(max(ups, len(rows) - ups) / float(len(rows)) * 100, 1),
                    "ic": round(ic, 3) if ic is not None else None, "t": round(ic_t(ic, len(rows), h), 2) if ic is not None else None,
                    "avg_when_up": round(sum(up_rows) / len(up_rows), 2) if up_rows else None,
                    "avg_when_down": round(sum(dn_rows) / len(dn_rows), 2) if dn_rows else None,
                    "avg_all": round(sum(v for _, v in rows) / len(rows), 2),
                    "up_after": {c: {"n": len(x), "pct": round(100.0 * sum(1 for v in x if v > 0) / len(x), 1)} for c, x in (
                        ("up", up_rows), ("mixed", [v for s, v in rows if call(s) == "mixed"]), ("down", dn_rows)) if x},
                    "n_up": len(up_rows), "n_down": len(dn_rows)}
        rec_train, rec_test = judge(*TRAIN), judge(TEST_FROM, end)
        res[ax] = {"score": score, "logit": (la, lb), "train": rec_train, "test": rec_test, "legs": mine, "call": call, "own": own}
    return res


def judge_own(res, Y, months, end):
    """the link of the older risk reading with what followed since 2011, kept beside the new one"""
    own, y = res["risk"]["own"], Y.get("risk") or {}
    rows = [(own[m], y[m]) for m in months if _within(m, TEST_FROM, end) and m in own and m in y]
    ic = pearson([a for a, _ in rows], [b for _, b in rows]) if len(rows) >= 24 else None
    return {"n": len(rows), "ic": round(ic, 3), "t": round(ic_t(ic, len(rows), 3), 2)} if ic is not None else None


def verdict_of(rt):
    """plain verdict from the out-of-sample record: edge / weak / none."""
    if not rt or rt.get("hit") is None:
        return "not enough history"
    if (rt.get("ic") or 0) <= 0:                                   # it pointed the wrong way
        return "no edge"
    beat = rt["hit"] - rt["best_guess"]
    if (rt.get("t") or 0) >= 2 and beat >= 3:
        return "edge"
    if (rt.get("t") or 0) >= 1 and rt["hit"] > rt["base_up"] - 1 and (rt.get("ic") or 0) > 0:
        return "weak edge"
    return "no edge"


def cuts_risk(rt, tm):
    """a hold-less rule is worth its missed return only when it beats the plain way of holding less: the same average share of the
    market every month. That share has the market's own Sharpe, so the rule needs a clearly better one (0.10) and a smaller
    worst fall than that steady share, and the market has to do worse after its down calls than in an average month."""
    tm = tm or {}
    r, h, e = tm.get("sharpe_rule"), tm.get("sharpe_hold"), (tm.get("even") or {}).get("worst")
    w = (tm.get("rule") or {}).get("worst")
    dn, al = (rt or {}).get("avg_when_down"), (rt or {}).get("avg_all")
    return None not in (r, h, e, w, dn, al) and r >= h + 0.10 and w > e and dn < al


def risk_timing(res, P, months, end):
    """hold the S&P 500 when risk is on, half when mixed, bills when off; monthly, the call at a month's end sets the next month."""
    spx, tb = P.get("SPX") or {}, P.get("TB3MS") or {}
    sc = res["risk"]["score"]
    out = {}
    for name, lo, hi in (("train", TRAIN[0], TRAIN[1]), ("test", TEST_FROM, end)):
        strat, hold, cash, ws = [], [], [], []
        for m in months:
            if not _within(m, lo, hi):
                continue
            n = shift(m, 1)
            if m not in sc or not spx.get(m) or not spx.get(n) or n > end:
                continue
            r = (spx[n] / spx[m] - 1) * 100
            bill = (tb.get(n) or tb.get(m) or 0.0) / 12.0
            c = res["risk"]["call"](sc[m])
            w = 1.0 if c == "up" else (0.5 if c == "mixed" else 0.0)
            ws.append(w)
            strat.append(w * r + (1 - w) * bill)
            hold.append(r)
            cash.append(bill)
        def sharpe(xs):
            if len(xs) < 12:
                return None
            ex = [x - c for x, c in zip(xs, cash)]
            mu = sum(ex) / len(ex)
            sd = math.sqrt(sum((e - mu) ** 2 for e in ex) / max(len(ex) - 1, 1))
            return round(mu / sd * math.sqrt(12), 2) if sd else None
        out[name] = {"rule": curve_stats(strat), "hold": curve_stats(hold), "sharpe_rule": sharpe(strat), "sharpe_hold": sharpe(hold)}
        if ws:                                                     # the same average share of the market, held every month
            a = sum(ws) / len(ws)
            out[name]["even"] = dict(curve_stats([a * r + (1 - a) * c for r, c in zip(hold, cash)]) or {}, share=round(a, 2))
    return out


QUADRANTS = {("up", "up"): ("Reflation", "growth picking up and inflation rising"),
             ("up", "down"): ("Goldilocks", "growth picking up while inflation falls"),
             ("down", "up"): ("Stagflation", "growth slowing while inflation rises"),
             ("down", "down"): ("Deflation", "growth slowing and inflation falling")}


def _r(x, k=2):
    return None if x is None else round(x, k)


def crash_odds(res, inp, months, end, fall=-7.0):
    """share of months with an S&P 500 fall of 7% or more (close to lowest close) within the next 3 months, by risk call."""
    import bisect
    spx = [(str(d)[:10], c) for d, c in (inp.get("spx") or []) if c]
    ds, cs = [x[0] for x in spx], [x[1] for x in spx]
    worst = {}
    for m in months:
        i = bisect.bisect_right(ds, m + "-31") - 1
        j = bisect.bisect_right(ds, shift(m, 3) + "-31")
        if i < 0 or j >= len(ds) or j <= i:
            continue
        worst[m] = (min(cs[i:j]) / cs[i] - 1) * 100
    sc, call = res["risk"]["score"], res["risk"]["call"]
    out = {}
    for name, lo, hi in (("train", TRAIN[0], TRAIN[1]), ("test", TEST_FROM, end)):
        row = {}
        for c in ("up", "mixed", "down"):
            xs = [worst[m] for m in months if lo <= m <= hi and m in sc and m in worst and call(sc[m]) == c]
            if xs:
                row[c] = {"n": len(xs), "fall_pct": round(100.0 * sum(1 for x in xs if x <= fall) / len(xs), 1),
                          "avg_worst": round(sum(xs) / len(xs), 1)}
        out[name] = row
    return out


def _state(P, end):
    """what is happening now (descriptive, not the call): each axis's own measure against 3 or 6 months ago."""
    def at(s, m):
        return (s or {}).get(m)
    spx, cpi, ip, pay = P.get("SPX") or {}, P.get("CPIAUCSL") or {}, P.get("INDPRO") or {}, P.get("PAYEMS") or {}
    out = {}
    r3 = pct_chg(spx, 3).get(end)
    a10 = ratio_to_mean(spx, 10).get(end)
    out["risk"] = {"text": "S&P 500 %s%.1f%% in 3 months, %s its 10-month average" % ("+" if (r3 or 0) >= 0 else "", r3 or 0, "above" if (a10 or 0) >= 0 else "below") if r3 is not None and a10 is not None else None,
                   "now": _r(r3, 1), "unit": "% 3m"}
    cy = pct_chg(cpi, 12)
    if end in cy and shift(end, -6) in cy:
        out["inflation"] = {"text": "CPI inflation %.1f%%, %s from %.1f%% six months earlier" % (cy[end], "up" if cy[end] > cy[shift(end, -6)] else "down", cy[shift(end, -6)]),
                            "now": _r(cy[end], 2), "unit": "% y/y"}
    iy, py = pct_chg(ip, 12), pct_chg(pay, 12)
    if end in iy and end in py and shift(end, -6) in iy:
        out["growth"] = {"text": "Industrial production %+.1f%% and payrolls %+.1f%% over 12 months (production %s from %+.1f%% six months earlier)" % (
            iy[end], py[end], "up" if iy[end] > iy[shift(end, -6)] else "down", iy[shift(end, -6)]), "now": _r(iy[end], 2), "unit": "% y/y"}
    for ax, sid, lab, unit, k in (("liquidity", "NFCI", "Chicago Fed financial conditions index", "", 3),
                                  ("credit", "BAMLH0A0HYM2", "High yield spread", "%", 3),
                                  ("rates", "DGS10", "10-year Treasury yield", "%", 3), ("dollar", "DXY", "Dollar index", "", 3)):
        s = P.get(sid) or {}
        a, b = at(s, end), at(s, shift(end, -k))
        if a is not None and b is not None:
            out[ax] = {"text": "%s %.2f%s, %s from %.2f%s three months earlier" % (lab, a, unit, "up" if a > b else "down", b, unit), "now": _r(a, 2), "unit": unit}
    return out


def build(inp, end, context=None, generated_at=None):
    """the whole regime verdict: today's call, every axis and leg, the tested record and the monthly history since 1996."""
    months, P = build_panel(inp, end)
    L = legs(P)
    Y = outcomes(P, months)
    last_full = shift(end, -1)
    sw = inp.get("switch")
    by = switched(sw, str(inp["spx"][-1][0])[:10] if inp.get("spx") else "", set(months))
    res = fit_and_score(L, months, Y, last_full, {"risk": by} if by else None)
    axes, scores_now = [], {}
    for a in AXES:
        ax = a["id"]
        r = res[ax]
        sc = r["score"]
        now_m = end if end in sc else (last_full if last_full in sc else None)
        s = sc.get(now_m) if now_m else None
        c = r["call"](s) if s is not None else "none"
        # odds = what followed this same call since 2011 (24 months or more), not the fit on 1996-2010 the call was built on
        ua = ((r["test"] or {}).get("up_after") or {}).get(c) or {}
        p_up = ua["pct"] / 100.0 if ua.get("n", 0) >= 24 else None
        conf = None if p_up is None else (p_up if c == "up" else (1 - p_up if c == "down" else max(p_up, 1 - p_up)))
        weighted = [g for g in r["legs"] if g["w"] > 0]
        agree = None
        if sum(1 for g in weighted if now_m in g["z"]) >= 3 and s is not None and c != "mixed":
            wt = sum(g["w"] for g in weighted if now_m in g["z"])
            same = sum(g["w"] for g in weighted if now_m in g["z"] and (g["z"][now_m] > 0) == (s > 0) and g["z"][now_m] != 0)
            agree = round(100.0 * same / wt, 0) if wt else None
        show_m = now_m or next((m for m in (end, last_full) if any(m in g["z"] for g in r["legs"])), None)
        legs_out = []
        for g in sorted(r["legs"], key=lambda g: (-g["w"], g["id"])):
            z = g["z"].get(show_m) if show_m else None
            raw = g["s"].get(show_m) if show_m else None
            legs_out.append({"id": g["id"], "name": g["name"], "source": g["source"], "w": g["w"], "z": _r(z, 2),
                             "raw": _r(raw, 3), "lean": None if z is None else ("up" if z > 0.04 else ("down" if z < -0.04 else "flat")),
                             "pull": _r(g["w"] * z, 3) if z is not None and g["w"] > 0 else 0.0,
                             "train": g["train"], "test": g["test"], "tested": g["w"] > 0})
        drivers = sorted([x for x in legs_out if x["tested"] and x["z"] is not None], key=lambda x: -abs(x["pull"]))[:4]
        verdict = verdict_of(r["test"]) if weighted else "no tested reading"
        scores_now[ax] = s
        prev = sc.get(shift(now_m, -12)) if now_m else None
        axes.append({"id": ax, "name": a["name"], "h": a["h"], "outcome": a["outcome"], "month": now_m,
                     "score": _r(s, 3), "call": c, "label": a.get(c, "No tested reading") if c in ("up", "down", "mixed") else "No tested reading",
                     "p_up": _r(p_up * 100, 1) if p_up is not None else None, "p_n": ua.get("n"), "p_any": (r["test"] or {}).get("base_up"), "confidence": _r(conf * 100, 0) if conf is not None else None,
                     "agreement": agree, "year_ago": _r(prev, 3), "year_change": _r(s - prev, 3) if (s is not None and prev is not None) else None,
                     "verdict": verdict, "train": r["train"], "test": r["test"], "n_legs": len(legs_out), "n_tested": len(weighted),
                     "drivers": [{"id": d["id"], "name": d["name"], "source": d["source"], "lean": d["lean"], "pull": d["pull"]} for d in drivers],
                     "legs": legs_out})
    A = {x["id"]: x for x in axes}
    if by:
        a, r, c, legs_ = A["risk"], res["risk"], sw["call"], switch_legs(sw)
        o = r["own"].get(a["month"])
        side = 1 if c["state"] == "on" else -1
        a["before"] = {"score": _r(o, 3), "call": r["call"](o) if o is not None else None, "n_tested": a["n_tested"], "n_legs": a["n_legs"], "legs": a["legs"], "test": judge_own(res, Y, months, last_full)}
        a["by"] = {"engine": "justhodl-risk-on-off", "page": "/risk-on-off.html", "as_of": sw["as_of"], "state": c["state"], "since": c["since"], "on": c["on"], "off": c["off"], "of": c["of"], "more": c["more"],
                   "balance": c["score"], "strength": c.get("strength"), "against": sw.get("against")}
        near = sorted((g for g in legs_ if g["tested"] and g["lean"] == ("up" if side > 0 else "down")), key=lambda g: -(g["moves"] or 0))[:4]
        a.update({"legs": legs_, "n_legs": len(legs_), "n_tested": c["of"], "agreement": round(100.0 * (c["on"] if side > 0 else c["off"]) / c["of"]),
                  "drivers": [{"id": d["id"], "name": d["name"], "source": d["source"], "lean": d["lean"], "pull": d["pull"]} for d in near]})
    timing = risk_timing(res, P, months, last_full)
    crash = crash_odds(res, inp, months, last_full)
    gc, ic = A["growth"]["call"], A["inflation"]["call"]
    gs, iss = scores_now.get("growth") or 0.0, scores_now.get("inflation") or 0.0
    key = ("up" if gs >= 0 else "down", "up" if iss >= 0 else "down")
    qname, qtext = QUADRANTS[key]
    firm = gc in ("up", "down") and ic in ("up", "down")
    risk = A["risk"]
    if risk["verdict"] in ("no edge", "weak edge") and cuts_risk(risk["test"], timing.get("test")):
        risk["verdict"] = "cuts risk"
    if firm:
        qline = "%s: %s" % (qname, qtext)
    else:
        parts = [A["inflation"]["label"] if ic in ("up", "down") else None, A["growth"]["label"] if gc in ("up", "down") else None]
        lead = [x for x in parts if x]
        rest = [A[k]["label"].lower() for k, c in (("growth", gc), ("inflation", ic)) if c not in ("up", "down")]
        qline = (", ".join(lead) + (" with " + " and ".join(rest) if rest else "")) if lead else "Growth and inflation steady"
        qline = qline[:1].upper() + qline[1:]
    head = {"risk": risk["label"], "risk_call": risk["call"], "risk_score": risk["score"], "risk_confidence": risk["confidence"],
            "quadrant": qname, "quadrant_text": qtext, "quadrant_firm": firm,
            "macro": qline, "nearest_quadrant": qname,
            "text": "%s. %s." % (risk["label"], qline),
            "others": [{"id": x["id"], "label": x["label"], "verdict": x["verdict"]} for x in axes if x["id"] not in ("risk",)]}
    if by:
        head["by"] = A["risk"]["by"]
    tested_n = sum(x["n_tested"] for x in axes)
    hist = {"months": [m for m in months if m >= TRAIN[0]], "axes": {}, "truth": {}}
    for x in axes:
        sc = res[x["id"]]["score"]
        hist["axes"][x["id"]] = [_r(sc.get(m), 3) for m in hist["months"]]
    truth = {"spx": P.get("SPX") or {}, "cpi_yoy": pct_chg(P.get("CPIAUCSL") or {}, 12), "ip_yoy": pct_chg(P.get("INDPRO") or {}, 12),
             "pay_yoy": pct_chg(P.get("PAYEMS") or {}, 12), "nfci": P.get("NFCI") or {}, "hy": P.get("BAMLH0A0HYM2") or {},
             "y10": P.get("DGS10") or {}, "dxy": P.get("DXY") or {}}
    for k, s in truth.items():
        hist["truth"][k] = [_r(s.get(m), 3) for m in hist["months"]]
    hist["truth_names"] = {"spx": "S&P 500 (month end)", "cpi_yoy": "CPI inflation, 12 months (month known)",
                           "ip_yoy": "Industrial production, 12 months (month known)", "pay_yoy": "Payrolls, 12 months (month known)",
                           "nfci": "Chicago Fed financial conditions index", "hy": "ICE BofA US high yield spread, %", "y10": "10-year Treasury yield, %", "dxy": "Dollar index"}
    hist["band"] = CALL_BAND
    if by:                                                          # what this page's own readings said until the risk call moved
        hist["risk_before"] = [_r(res["risk"]["own"].get(m), 3) for m in hist["months"]]
    doc = {"engine": "justhodl-regime-verdict", "version": VERSION, "generated_at": generated_at, "month": end, "last_full_month": last_full,
           "headline": head, "axes": axes, "state": _state(P, end if end in (P.get("SPX") or {}) else last_full),
           "record": {"risk_timing": timing, "crash_odds": crash, "train": list(TRAIN), "test_from": TEST_FROM},
           "rule": {"train": list(TRAIN), "test_from": TEST_FROM, "t_min": T_MIN, "w_cap": W_CAP, "band": CALL_BAND,
                    "text": ("Each reading is a month-end value known at that month's end, scored against its own past only. Its weight is its "
                             "tested edge on 1996-2010 (t-stat of its link with the axis outcome, 0 below %.0f, capped at %.0f), frozen; "
                             "2011 onward is judged with those weights. Score above +%.2f calls up, below -%.2f calls down.") % (T_MIN, W_CAP, CALL_BAND, CALL_BAND)},
           "counts": {"axes": len(axes), "readings": sum(x["n_legs"] for x in axes), "tested": tested_n},
           "engines": context or [],
           "notes": ["Monthly growth and inflation figures use today's revised data, so the test flatters those two axes a little; the release lag (one or two months) is respected.",
                     "Weights were set on 1996-2010 and frozen; the 2011-2026 record was never seen while setting them.",
                     "Engines without history before 2011 are listed with today's reading and carry no weight."] + (["The risk call comes from Risk on, risk off since 2026-12-31: before 2011 and since, its score put more months in the right order ahead of a fall of 7%. This page's own 16 risk readings are kept beside it."] if by else [])}
    return doc, hist, {"axes": {x["id"]: {"call": x["call"], "score": x["score"]} for x in axes}, "month": end}
