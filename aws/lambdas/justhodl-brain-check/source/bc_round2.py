"""Brain check round 2 (2026-12-21): the whole brain and the TradingView notes, tested the same way as round 1.

Khalid, 2026-12-21: "if you read notes in my brain and analyze it and understand it. You can add all kind of info to my
different engines ... Notes about risks how to predict future etc." and "My brain has thousands and thousands of
wisdom. Gathered from famous invetors. Its a lot more than 36. You have to read the context and understand where to
apply it".

Every note was read in context. Its ideas were merged into distinct ideas and placed where they fit (REVIEW2 counts).
Ideas with a market-level condition carry a test in the bc_expr language (bc_rules2.RULES2). Each test runs with the
round-1 method (bc_core: 1996-2009 and 2010-2025 judged separately, the notes' own thresholds, publication lags), plus
two checks against luck, because 446 ideas are tested at once and some would pass by chance:
  - shift test: the firing months are moved around the calendar 200 times (circular shifts of at least two years);
    p_shift is the share of those shifted versions that do at least as well. A real effect needs a small share.
  - robustness: every threshold a quarter looser and a quarter tighter must still hold.
Final verdicts for round 2: held (both halves, >=3 events each, p_shift <= 0.10, robust), held_thin (right on the whole
sample, p_shift <= 0.15, robust), chance (looked right but failed a luck check), partly, failed, too_few, no_data.
No note text is used or stored here.
"""
from __future__ import annotations

import ast
import random

import bc_core as C
import bc_expr as X

# key: (source id, monthly how, publication lag in months, plain name)
VOCAB = {
    "spx": ("YF:^GSPC", "last", 0, "S&P 500"), "spy": ("YF:SPY", "last", 0, "SPY"), "rsp": ("YF:RSP", "last", 0, "Equal-weight S&P 500"),
    "eem": ("YF:EEM", "last", 0, "Emerging market stocks"), "btc": ("YF:BTC-USD", "last", 0, "Bitcoin"),
    "xlu": ("YF:XLU", "last", 0, "Utilities"), "kre": ("YF:KRE", "last", 0, "Regional banks"), "hsi": ("YF:^HSI", "last", 0, "Hang Seng"),
    "gold": ("YF:GC=F", "last", 0, "Gold"), "usrec": ("FRED:USREC", "avg", 0, "US recession"),
    "unrate": ("FRED:UNRATE", "avg", 1, "Unemployment rate"), "broad": ("FRED:DTWEXBGS", "avg", 0, "Broad dollar"),
    "broad_old": ("FRED:DTWEXB", "avg", 0, "Broad dollar (old)"), "hy": ("FRED:BAMLH0A0HYM2", "avg", 0, "High-yield spread"),
    "baa": ("FRED:BAA10Y", "avg", 0, "Baa spread"), "tb3": ("FRED:TB3MS", "avg", 0, "3-month bill"), "dff": ("FRED:DFF", "avg", 0, "Fed funds"),
    "sofr_max": ("FRED:SOFR", "max", 0, "SOFR (monthly high)"), "effr": ("FRED:EFFR", "avg", 0, "Effective fed funds"),
    "jpy": ("FRED:DEXJPUS", "last", 0, "Yen per dollar"), "t10y3m": ("FRED:T10Y3M", "avg", 0, "10y minus 3m"),
    "dgs10": ("FRED:DGS10", "avg", 0, "10-year yield"), "walcl": ("FRED:WALCL", "avg", 0, "Fed balance sheet"),
    "tga": ("FRED:WTREGEN", "avg", 0, "Treasury account"), "rrp": ("FRED:RRPONTSYD", "avg", 0, "Reverse repo"),
    "reserves": ("FRED:TOTRESNS", "avg", 1, "Bank reserves"), "margin": ("FRED:BOGZ1FL663067003Q", "quarter", 3, "Margin debt"),
    "oil": ("FRED:WTISPLC", "avg", 0, "Oil (WTI)"), "neworder": ("FRED:NEWORDER", "avg", 1, "Core capital goods orders"),
    "btp": ("FRED:IRLTLT01ITM156N", "avg", 1, "Italy 10y"), "bund": ("FRED:IRLTLT01DEM156N", "avg", 1, "Germany 10y"),
    "eur": ("FRED:DEXUSEU", "last", 0, "Euro"), "vix": ("FRED:VIXCLS", "avg", 0, "VIX"), "ea3m": ("FRED:IR3TIB01EZM156N", "avg", 1, "Euro area 3m rate"),
    "ndx": ("YF:^NDX", "last", 0, "Nasdaq 100"), "rut": ("YF:^RUT", "last", 0, "Russell 2000"), "dji": ("YF:^DJI", "last", 0, "Dow"),
    "efa": ("YF:EFA", "last", 0, "Developed ex-US stocks"), "tlt": ("YF:TLT", "last", 0, "Long Treasuries (TLT)"),
    "ief": ("YF:IEF", "last", 0, "7-10y Treasuries"), "lqd": ("YF:LQD", "last", 0, "IG corporate bonds"), "hyg": ("YF:HYG", "last", 0, "High-yield bonds"),
    "silver": ("YF:SI=F", "last", 0, "Silver"), "copper": ("YF:HG=F", "last", 0, "Copper"), "natgas": ("YF:NG=F", "last", 0, "Natural gas"),
    "xle": ("YF:XLE", "last", 0, "Energy stocks"), "xlf": ("YF:XLF", "last", 0, "Financials"), "xlk": ("YF:XLK", "last", 0, "Tech"),
    "xly": ("YF:XLY", "last", 0, "Consumer discretionary"), "xlp": ("YF:XLP", "last", 0, "Consumer staples"), "xlv": ("YF:XLV", "last", 0, "Health care"),
    "xli": ("YF:XLI", "last", 0, "Industrials"), "xlb": ("YF:XLB", "last", 0, "Materials"), "sox": ("YF:^SOX", "last", 0, "Semiconductors"),
    "iwm": ("YF:IWM", "last", 0, "Small caps"), "eth": ("YF:ETH-USD", "last", 0, "Ether"), "nikkei": ("YF:^N225", "last", 0, "Nikkei 225"),
    "dax": ("YF:^GDAXI", "last", 0, "DAX"), "ftse": ("YF:^FTSE", "last", 0, "FTSE 100"), "sse": ("YF:000001.SS", "last", 0, "Shanghai"),
    "kospi": ("YF:^KS11", "last", 0, "KOSPI"), "bvsp": ("YF:^BVSP", "last", 0, "Bovespa"), "dxy": ("YF:DX-Y.NYB", "last", 0, "DXY"),
    "xhb": ("YF:XHB", "last", 0, "Homebuilders"), "xrt": ("YF:XRT", "last", 0, "Retail stocks"), "gdx": ("YF:GDX", "last", 0, "Gold miners"),
    "smh": ("YF:SMH", "last", 0, "Semis fund"), "fxi": ("YF:FXI", "last", 0, "China large caps"), "ewj": ("YF:EWJ", "last", 0, "Japan stocks"),
    "ewz": ("YF:EWZ", "last", 0, "Brazil stocks"), "uup": ("YF:UUP", "last", 0, "Dollar fund"),
    "dgs2": ("FRED:DGS2", "avg", 0, "2-year yield"), "dgs30": ("FRED:DGS30", "avg", 0, "30-year yield"), "dgs3mo": ("FRED:DGS3MO", "avg", 0, "3-month yield"),
    "t10y2y": ("FRED:T10Y2Y", "avg", 0, "10y minus 2y"), "bei10": ("FRED:T10YIE", "avg", 0, "10y breakeven inflation"),
    "real10": ("FRED:DFII10", "avg", 0, "10y real yield"), "ig": ("FRED:BAMLC0A0CM", "avg", 0, "IG spread"), "aaa": ("FRED:AAA10Y", "avg", 0, "Aaa spread"),
    "ccc": ("FRED:BAMLH0A3HYC", "avg", 0, "CCC spread"), "bb": ("FRED:BAMLH0A1HYBB", "avg", 0, "BB spread"),
    "em_oas": ("FRED:BAMLEMCBPIOAS", "avg", 0, "EM corporate spread"), "mort30": ("FRED:MORTGAGE30US", "avg", 0, "30y mortgage rate"),
    "jgb10": ("FRED:IRLTLT01JPM156N", "avg", 1, "Japan 10y"), "gilt10": ("FRED:IRLTLT01GBM156N", "avg", 1, "UK 10y"),
    "spain10": ("FRED:IRLTLT01ESM156N", "avg", 1, "Spain 10y"), "jp3m": ("FRED:IR3TIB01JPM156N", "avg", 1, "Japan 3m rate"),
    "nfci": ("FRED:NFCI", "avg", 0, "Financial conditions (NFCI)"), "stlfsi": ("FRED:STLFSI4", "avg", 0, "Financial stress (St. Louis)"),
    "ted": ("FRED:TEDRATE", "avg", 0, "TED spread"), "move": ("YF:^MOVE", "last", 0, "MOVE"), "ovx": ("FRED:OVXCLS", "avg", 0, "Oil volatility"),
    "gvz": ("FRED:GVZCLS", "avg", 0, "Gold volatility"), "vxn": ("FRED:VXNCLS", "avg", 0, "Nasdaq volatility"),
    "cpi": ("FRED:CPIAUCSL", "avg", 1, "CPI"), "core_cpi": ("FRED:CPILFESL", "avg", 1, "Core CPI"), "core_pce": ("FRED:PCEPILFE", "avg", 1, "Core PCE"),
    "ppi": ("FRED:PPIACO", "avg", 1, "PPI"), "indpro": ("FRED:INDPRO", "avg", 1, "Industrial production"), "payems": ("FRED:PAYEMS", "avg", 1, "Payrolls"),
    "claims": ("FRED:ICSA", "avg", 0, "Jobless claims"), "cclaims": ("FRED:CCSA", "avg", 0, "Continuing claims"),
    "umcsent": ("FRED:UMCSENT", "avg", 1, "Consumer sentiment"), "houst": ("FRED:HOUST", "avg", 1, "Housing starts"),
    "permit": ("FRED:PERMIT", "avg", 1, "Building permits"), "caseshiller": ("FRED:CSUSHPINSA", "avg", 2, "Home prices"),
    "m2": ("FRED:M2SL", "avg", 1, "M2"), "mbase": ("FRED:BOGMBASE", "avg", 1, "Monetary base"), "loans": ("FRED:TOTLL", "avg", 0, "Bank loans"),
    "ci_loans": ("FRED:BUSLOANS", "avg", 1, "Business loans"), "sloos": ("FRED:DRTSCILM", "quarter", 1, "Banks tightening loan standards"),
    "retail": ("FRED:RSXFS", "avg", 1, "Retail sales"), "tcu": ("FRED:TCU", "avg", 1, "Capacity use"), "cfnai": ("FRED:CFNAI", "avg", 1, "Chicago Fed activity"),
    "gdp": ("FRED:GDPC1", "quarter", 2, "Real GDP"), "profits": ("FRED:CP", "quarter", 3, "Corporate profits"),
    "jolts": ("FRED:JTSJOL", "avg", 2, "Job openings"), "quits": ("FRED:JTSQUR", "avg", 2, "Quits rate"), "u6": ("FRED:U6RATE", "avg", 1, "U-6 rate"),
    "black_ur": ("FRED:LNS14000006", "avg", 1, "Black unemployment"), "ca_ur": ("FRED:CAUR", "avg", 1, "California unemployment"),
    "nv_ur": ("FRED:NVUR", "avg", 1, "Nevada unemployment"), "psave": ("FRED:PSAVERT", "avg", 1, "Saving rate"),
    "cons_credit": ("FRED:TOTALSL", "avg", 2, "Consumer credit"), "card_delinq": ("FRED:DRCCLACBS", "quarter", 2, "Card delinquency"),
    "trade": ("FRED:BOPGSTB", "avg", 2, "Trade balance"), "debt_gdp": ("FRED:GFDEGDQ188S", "quarter", 3, "Federal debt to GDP"),
    "temp_help": ("FRED:TEMPHELPS", "avg", 1, "Temp help jobs"), "hours": ("FRED:AWHMAN", "avg", 1, "Factory hours"),
    "copper_px": ("FRED:PCOPPUSDM", "avg", 1, "Copper (IMF)"), "brent": ("FRED:DCOILBRENTEU", "avg", 0, "Brent"),
    "cny": ("FRED:DEXCHUS", "last", 0, "Yuan per dollar"), "krw": ("FRED:DEXKOUS", "last", 0, "Won per dollar"),
    "brl": ("FRED:DEXBZUS", "last", 0, "Real per dollar"), "mxn": ("FRED:DEXMXUS", "last", 0, "Peso per dollar"),
    "chf": ("FRED:DEXSZUS", "last", 0, "Franc per dollar"), "aud": ("FRED:DEXUSAL", "last", 0, "Aussie dollar"),
    "gbp": ("FRED:DEXUSUK", "last", 0, "Pound"), "cad": ("FRED:DEXCAUS", "last", 0, "CAD per dollar"),
}

NEW_TARGETS = {
    "ndx_12m": {"name": "Nasdaq 100, next 12 months", "unit": "%", "thr": 4.0},
    "efa_12m": {"name": "Developed ex-US stocks (EFA), next 12 months", "unit": "%", "thr": 3.0},
    "gold_6m": {"name": "Gold, next 6 months", "unit": "%", "thr": 2.0},
    "gold_12m": {"name": "Gold, next 12 months", "unit": "%", "thr": 3.0},
    "oil_12m": {"name": "Oil, next 12 months", "unit": "%", "thr": 6.0},
    "copper_12m": {"name": "Copper, next 12 months", "unit": "%", "thr": 5.0},
    "tlt_12m": {"name": "Long Treasuries (TLT), next 12 months", "unit": "%", "thr": 2.0},
    "spx_dd6": {"name": "S&P 500, worst fall within the next 6 months", "unit": "%", "thr": 1.5},
    "btc_dd12": {"name": "Bitcoin, worst fall within the next 12 months", "unit": "%", "thr": 5.0},
    "hy_chg6": {"name": "High-yield spread, change over the next 6 months", "unit": "pts", "thr": 0.3},
    "dgs10_chg6": {"name": "10-year yield, change over the next 6 months", "unit": "pts", "thr": 0.2},
}
C.TARGETS.update(NEW_TARGETS)

# which Final decisions topic a target speaks to
TOPIC_OF_TARGET = {
    "spx": "US stocks", "ndx": "Nasdaq 100", "efa": "Developed ex-US stocks", "eem": "Emerging market stocks",
    "tlt": "Long Treasuries", "gold": "Gold", "oil": "Oil", "copper": "Copper", "btc": "Bitcoin", "rec12": "Growth",
    "rec18": "Growth", "unrate": "Growth", "hy": "Credit", "dgs10": "Rates", "dollar": "Dollar", "eur": "Dollar",
}

VERDICT_ORDER2 = {"held": 0, "held_thin": 1, "chance": 2, "partly": 3, "failed": 4, "too_few": 5, "no_data": 6, "error": 7}
SHIFTS = 200
P_HELD, P_THIN = 0.10, 0.15


def topic_of(target):
    head = target.split("_")[0]
    if target.startswith("spx_vs_eem"):
        return "Emerging market stocks"
    return TOPIC_OF_TARGET.get(head, TOPIC_OF_TARGET.get(target, "Other"))


def series_list():
    return {k: (v[0], v[1]) for k, v in VOCAB.items()}


def build_targets2(d):
    t = C.build_targets(d)
    fp, fc, fd = C.fwd_pct, C.fwd_chg, C.fwd_drawdown
    if d.get("ndx"):
        t["ndx_12m"] = fp(d["ndx"], 12)
    if d.get("efa"):
        t["efa_12m"] = fp(d["efa"], 12)
    if d.get("gold"):
        t["gold_6m"], t["gold_12m"] = fp(d["gold"], 6), fp(d["gold"], 12)
    if d.get("oil"):
        t["oil_12m"] = fp(d["oil"], 12)
    cu = d.get("copper") or d.get("copper_px")
    if cu:
        t["copper_12m"] = fp(cu, 12)
    if d.get("tlt"):
        t["tlt_12m"] = fp(d["tlt"], 12)
    if d.get("spx"):
        t["spx_dd6"] = fd(d["spx"], 6)
    if d.get("btc"):
        t["btc_dd12"] = fd(d["btc"], 12)
    if d.get("hy"):
        t["hy_chg6"] = fc(d["hy"], 6)
    if d.get("dgs10"):
        t["dgs10_chg6"] = fc(d["dgs10"], 6)
    return t


def lag_of(used):
    return max([VOCAB[k][2] for k in used if k in VOCAB] or [0])


def perturb(expr, k):
    """The same rule with every threshold k times as large (comparison constants and cross levels; windows untouched)."""
    tree = ast.parse(expr, mode="eval")

    def scale(c):
        if isinstance(c, ast.Constant) and c.value not in (0, 0.5):
            return ast.Constant(c.value * k)
        if isinstance(c, ast.UnaryOp) and isinstance(c.op, ast.USub) and isinstance(c.operand, ast.Constant) and c.operand.value:
            return ast.UnaryOp(ast.USub(), ast.Constant(c.operand.value * k))
        return c

    class T(ast.NodeTransformer):
        def visit_Compare(self, n):
            self.generic_visit(n)
            for i, c in enumerate(n.comparators):
                n.comparators[i] = scale(c)
            return n

        def visit_Call(self, n):
            self.generic_visit(n)
            if isinstance(n.func, ast.Name) and n.func.id in ("cross_up", "cross_dn") and len(n.args) == 2:
                n.args[1] = scale(n.args[1])
            return n
    return ast.unparse(T().visit(tree))


def _fire(rule, d):
    used = X.names_in(rule["expr"])
    miss = sorted(k for k in used if not d.get(k))
    if miss:
        return None, None, None, miss
    s = X.evaluate(rule["expr"], d)
    meas = {m: v for m, v in s.d.items() if C.is_num(v)}
    if not meas:
        return None, None, None, []
    lag = lag_of(used)
    on, onsets = C.fired_months(meas, lambda v: v >= 0.5, lag, int(rule.get("window") or 0), C.GAP)
    return meas, on, onsets, lag


def shift_p(on, tgt, direction, obs, n=SHIFTS, seed=7):
    ks = [m for m in sorted(on) if C.START <= m <= C.HALVES[1][1] and m in tgt]
    if len(ks) < 60:
        return None
    flags = [on[m] for m in ks]
    vals = [tgt[m] for m in ks]
    rng = random.Random(seed)
    better = 0
    for _ in range(n):
        sh = rng.randint(24, len(ks) - 24)
        f2 = flags[sh:] + flags[:sh]
        a = [v for v, f in zip(vals, f2) if f]
        b = [v for v, f in zip(vals, f2) if not f]
        if a and b and (sum(a) / len(a) - sum(b) / len(b)) * direction >= obs:
            better += 1
    return round(better / n, 3)


def evaluate2(rule, d, targets, last_month, checks=True):
    try:
        meas, on, onsets, lag = _fire(rule, d)
    except Exception as e:  # noqa: BLE001
        return {"verdict": "error", "error": str(e)[:100]}
    if meas is None:
        return {"verdict": "no_data", "missing": lag or []}
    tgt = targets.get(rule["target"])
    if not tgt:
        return {"verdict": "no_data", "missing": ["target"]}
    r1 = {"target": rule["target"], "dir": int(rule["dir"]), "op": ">", "x": 0.5}
    verdict, halves, full = C.verdict_of(on, onsets, tgt, r1, last_month)
    p, robust = None, None
    if checks and verdict in ("held", "held_thin", "partly"):
        obs = (full.get("diff") or 0) * int(rule["dir"])
        p = shift_p(on, tgt, int(rule["dir"]), obs)
        robust = []
        for k in (0.75, 1.25):
            e2 = perturb(rule["expr"], k)
            if e2 == rule["expr"]:
                continue
            r2 = evaluate2(dict(rule, expr=e2), d, targets, last_month, checks=False)
            robust.append({"x": k, "verdict": r2["verdict"]})
    raw = verdict
    if checks and verdict in ("held", "held_thin"):
        rob_ok = all(x["verdict"] in ("held", "held_thin") for x in (robust or []))
        if verdict == "held" and p is not None and p <= P_HELD and rob_ok:
            verdict = "held"
        elif p is not None and p <= P_THIN and rob_ok:
            verdict = "held_thin"
        else:
            verdict = "chance"
    ks = sorted(meas)
    now_m = max(on) if on else None
    return {"verdict": verdict, "raw_verdict": raw, "p_shift": p, "robust": robust, "halves": halves, "full": full,
            "lag": lag, "first": ks[0], "measure_month": ks[-1], "measure_now": meas[ks[-1]],
            "on_now": bool(on.get(now_m)) if now_m else None, "on_month": now_m, "onsets": onsets[-12:],
            "events_total": full["events"],
            "chart": [[m, meas[m], 1 if on.get(C.add_months(m, lag)) else 0] for m in ks if m >= C.START]}


def strength2(res, rule):
    f = res.get("full") or {}
    if f.get("diff") is None:
        return 0.0
    return f["diff"] * int(rule["dir"]) / C.TARGETS[rule["target"]]["thr"]
