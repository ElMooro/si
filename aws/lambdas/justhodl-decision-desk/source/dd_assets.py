"""dd_assets -- the asset topics of the decision desk: one favor / neutral / avoid call per market from every engine reading
that has a monthly history, each reading weighted by its tested edge (pure Python, no I/O).

Khalid, 2026-12-21 14:45 UTC: "unifiying different data from different engines and pages to come with with one unified decision
... Analyze them all , rank them based on their importance and grade them all and finally come up with one final conclusion".

Each asset topic forecasts one thing that can be checked: the market's return over 3-month bills in the next 3 months. Its
readings come from the system's engines: the combined score for that market (justhodl-combined-score), its own momentum and
trend (the quant tools' rules), the seven calls of the market regime verdict (justhodl-regime-verdict), valuation, volatility,
risk appetite and liquidity readings (justhodl-quant-tools), beta vs leaders, earnings breadth (justhodl-earnings-growth) and
FRED. Every reading is a month-end value known at that month's end, scored against its own past only, signed so that plus is
the direction theory expects to help the market. Its weight is the t-stat of its link with the outcome on the training years
only (1996-2010 where the market has them), 0 below 1 or when the link runs against theory, capped at 3; weights are then frozen
and the years after are judged with them, never seen while setting them.
"""
import math

from dd_math import (shift, month_range, last_in_month, monthly_known, pct_chg, diff, vs_mean, ratio_to_mean, neg, combine,
                     expanding_z, pearson, ic_t, logistic_fit, logistic_p, curve_stats, mi)

T_MIN, W_CAP, BAND, MIN_TRAIN = 1.0, 3.0, 0.10, 36
H = 3

# axis signs: +1 when the regime verdict's call going "up" should help the market over the next months, -1 when it should hurt
ASSETS = [
    {"id": "spy", "name": "US stocks (S&P 500)", "short": "S&P 500", "cls": "Stocks", "cs": "SPY", "px": ["risk:SPY", "ap:^GSPC"],
     "axes": {"risk": 1, "growth": 1, "inflation": -1, "liquidity": 1, "credit": 1, "rates": -1, "dollar": -1},
     "extra": ["cape", "ecy", "vrp", "vts", "rai", "blead", "eg_net", "liq", "hy_trend", "rb_risk"], "page": "/combined-score.html#s-today"},
    {"id": "qqq", "name": "US tech (Nasdaq 100)", "short": "Nasdaq 100", "cls": "Stocks", "cs": "QQQ", "px": ["risk:QQQ", "ap:^NDX"],
     "axes": {"risk": 1, "growth": 1, "inflation": -1, "liquidity": 1, "credit": 1, "rates": -1, "dollar": -1},
     "extra": ["cape", "vrp", "vts", "rai", "blead", "liq", "hy_trend"], "page": "/combined-score.html#s-today"},
    {"id": "efa", "name": "Stocks outside the US (developed)", "short": "World ex-US", "cls": "Stocks", "cs": "EFA", "px": ["risk:EFA"],
     "axes": {"risk": 1, "growth": 1, "liquidity": 1, "credit": 1, "dollar": -1},
     "extra": ["dxy12", "rai", "hy_trend"], "page": "/global-markets.html"},
    {"id": "eem", "name": "Emerging market stocks", "short": "Emerging", "cls": "Stocks", "cs": "EEM", "px": ["risk:EEM"],
     "axes": {"risk": 1, "growth": 1, "liquidity": 1, "credit": 1, "dollar": -1},
     "extra": ["dxy12", "copper12", "rai", "hy_trend"], "page": "/global-markets.html"},
    {"id": "bonds", "name": "Long Treasuries", "short": "Long bonds", "cls": "Bonds", "cs": "UST30Y", "px": ["ust:30", "risk:TLT"],
     "axes": {"risk": -1, "growth": -1, "inflation": -1, "rates": -1, "credit": -1},
     "extra": ["curve", "real10", "bei3"], "page": "/bonds.html"},
    {"id": "gold", "name": "Gold", "short": "Gold", "cls": "Commodities", "cs": "GCUSD", "px": ["ap:GCUSD", "risk:GLD"],
     "axes": {"risk": -1, "inflation": 1, "liquidity": 1, "rates": -1, "dollar": -1},
     "extra": ["real3", "dxy12"], "page": "/dollar-indexes.html"},
    {"id": "oil", "name": "Crude oil", "short": "Oil", "cls": "Commodities", "cs": "CLUSD", "px": ["ap:CLUSD"],
     "axes": {"risk": 1, "growth": 1, "inflation": 1, "dollar": -1},
     "extra": ["copper12", "dxy12"], "page": "/commodity-monitor.html"},
    {"id": "copper", "name": "Copper and industrial metals", "short": "Copper", "cls": "Commodities", "cs": "HGUSD", "px": ["ap:HGUSD"],
     "axes": {"risk": 1, "growth": 1, "inflation": 1, "dollar": -1},
     "extra": ["dxy12", "rai"], "page": "/commodity-monitor.html"},
    {"id": "btc", "name": "Bitcoin", "short": "Bitcoin", "cls": "Crypto", "cs": "BTCUSD", "px": ["risk:BTCUSD", "ap:BTCUSD"],
     "axes": {"risk": 1, "liquidity": 1, "credit": 1, "dollar": -1},
     "extra": ["liq", "dxy3", "rai"], "page": "/crypto/index.html", "train": ("2012-01", "2018-12"), "test_from": "2019-01"},
]
ASSET = {a["id"]: a for a in ASSETS}
TRAIN, TEST_FROM = ("1996-01", "2010-12"), "2011-01"

AXIS_NAMES = {"risk": "Market regime verdict: risk on / off", "growth": "Market regime verdict: growth call",
              "inflation": "Market regime verdict: inflation call", "liquidity": "Market regime verdict: liquidity call",
              "credit": "Market regime verdict: credit call", "rates": "Market regime verdict: rates call (yields up)",
              "dollar": "Market regime verdict: dollar call"}

EXTRA = {
    "cape": ("Valuation: CAPE (cheaper is better)", "quant tools (CAPE)", "/quant-tools.html#s-timing"),
    "ecy": ("Excess CAPE yield (earnings yield over real bond yield)", "quant tools (CAPE)", "/quant-tools.html#s-timing"),
    "vrp": ("Fear premium: VIX above its GARCH forecast", "quant tools (VRP)", "/quant-tools.html"),
    "vts": ("VIX curve calm (VIX under 3-month VIX)", "quant tools (VIX curve)", "/quant-tools.html#s-timing"),
    "rai": ("Risk appetite index", "quant tools (risk appetite)", "/quant-tools.html#s-timing"),
    "blead": ("High beta running vs the S&P 500", "beta vs leaders", "/quant-tools.html"),
    "eg_net": ("Earnings breadth: growing minus falling companies", "earnings growth", "/earnings-growth.html"),
    "liq": ("Fed net liquidity, 4-week change", "quant tools (Fed net liquidity)", "/liquidity.html"),
    "hy_trend": ("High yield spread under its 1-year average", "quant tools (credit trend)", "/credit-stress.html"),
    "rb_risk": ("Regime board risk pillar", "regime board", "/regime-board.html"),
    "dxy12": ("Dollar index falling over 12 months", "earnings growth (DXY)", "/dollar-indexes.html"),
    "dxy3": ("Dollar index falling over 3 months", "earnings growth (DXY)", "/dollar-indexes.html"),
    "copper12": ("Copper price, 12-month change", "FRED", "/commodity-monitor.html"),
    "curve": ("Yield curve steep (10-year minus 3-month, bond carry)", "FRED / regime board", "/bonds.html"),
    "real10": ("Real 10-year yield high (value)", "quant tools (CAPE data) / FRED", "/bonds.html"),
    "bei3": ("10-year breakeven inflation falling (3 months)", "FRED", "/bonds.html"),
    "real3": ("Real 10-year yield falling (3 months)", "FRED", "/dollar-indexes.html"),
}


def _num(v):
    return v if isinstance(v, (int, float)) and not isinstance(v, bool) and math.isfinite(v) else None


def _closes(inp, a):
    """{ym: close} for the asset: the first listed source, extended back by the next ones, each scaled to join where they meet."""
    out = {}
    for src in a["px"]:
        m = {k: float(v) for k, v in ((inp.get("closes") or {}).get(src) or {}).items() if _num(v)}
        if not m:
            continue
        if not out:
            out = dict(m)
            continue
        first = min(out)
        if first not in m or not m[first]:
            continue
        k = out[first] / m[first]
        for ym_, v in m.items():
            if ym_ < first:
                out[ym_] = v * k
    return out


def bond_levels(yields, dur=17.5):
    """constant-maturity Treasury total-return level from month-end yields (%), as the combined score builds it."""
    ks = sorted(yields)
    lv, out = 1.0, {}
    for a, b in zip(ks, ks[1:]):
        if mi(b) != mi(a) + 1:
            lv = None if lv is None else lv
            continue
        y0, y1 = yields[a], yields[b]
        dy = (y1 - y0) / 100.0
        r = y0 / 1200.0 - dur * dy + 0.5 * dur * dur * dy * dy
        out.setdefault(a, lv)
        lv = lv * (1 + r)
        out[b] = lv
    return out


def shared_panel(inp):
    """series every asset topic can read, {name: {ym: value known at the end of ym}}."""
    P = {}
    fred = inp.get("fred") or {}
    for sid in ("DGS10", "DGS30", "T10Y3M", "T10YIE", "DFII10", "BAMLH0A0HYM2", "DTWEXBGS"):
        if fred.get(sid):
            P[sid] = last_in_month(fred[sid])
    if fred.get("TB3MS"):
        P["TB3MS"] = monthly_known(fred["TB3MS"], 1)
    if fred.get("PCOPPUSDM"):
        P["COPPER"] = monthly_known(fred["PCOPPUSDM"], 1)
    rvh = inp.get("rv_hist") or {}
    for ax, vals in (rvh.get("axes") or {}).items():
        P["RV_" + ax] = {m: v for m, v in zip(rvh.get("months") or [], vals or []) if _num(v) is not None}
    qt = inp.get("qt_timing") or {}
    if qt.get("d"):
        for k in ("vts", "rai", "liq_ch"):
            P["QT_" + k] = last_in_month([(d, _num(v)) for d, v in zip(qt["d"], qt.get(k) or []) if _num(v) is not None])
    if qt.get("m"):
        for k in ("cape", "ecy", "real10"):
            P["QT_" + k] = {m: _num(v) for m, v in zip(qt["m"], qt.get(k) or []) if _num(v) is not None}
    qm = inp.get("qt_market") or {}
    if qm.get("d"):
        P["QT_vrp"] = last_in_month([(d, _num(v) - _num(g)) for d, v, g in zip(qm["d"], qm.get("vix") or [], qm.get("garch21") or [])
                                     if _num(v) is not None and _num(g) is not None])
    bl = inp.get("bl_series") or {}
    if bl.get("d"):
        P["BL_run"] = last_in_month([(d, _num(v)) for d, v in zip(bl["d"], bl.get("run") or []) if _num(v) is not None])
    eg = inp.get("eg_hist") or {}
    if eg.get("months"):
        f = eg.get("fields") or {}
        P["EG_net"] = {m: _num(v) for m, v in zip(eg["months"], f.get("net") or []) if _num(v) is not None}
        P["DXY"] = {m: _num(v) for m, v in zip(eg["months"], f.get("dxy") or []) if _num(v) is not None}
    if not P.get("DXY") and P.get("DTWEXBGS"):
        P["DXY"] = dict(P["DTWEXBGS"])
    rb = inp.get("rb_hist") or {}
    rows = (rb.get("pillars") or {}).get("risk") if isinstance(rb.get("pillars"), dict) else None
    if isinstance(rows, dict):
        P["RB_risk"] = {m: _num(v) for m, v in rows.items() if _num(v) is not None}
    else:
        for p, rws in sorted((rb.get("pillars") or {}).items()) if isinstance(rb.get("pillars"), dict) else []:
            for k, v in (rws or {}).items():
                if k == "risk" and _num(v) is not None:
                    P.setdefault("RB_risk", {})[p] = v
    return P


def _extra_series(key, P):
    dxy = P.get("DXY") or {}
    hy = P.get("BAMLH0A0HYM2") or {}
    return {
        "cape": lambda: neg(P.get("QT_cape") or {}),
        "ecy": lambda: P.get("QT_ecy") or {},
        "vrp": lambda: P.get("QT_vrp") or {},
        "vts": lambda: neg(P.get("QT_vts") or {}),
        "rai": lambda: P.get("QT_rai") or {},
        "blead": lambda: P.get("BL_run") or {},
        "eg_net": lambda: P.get("EG_net") or {},
        "liq": lambda: P.get("QT_liq_ch") or {},
        "hy_trend": lambda: neg(vs_mean(hy, 12)),
        "rb_risk": lambda: P.get("RB_risk") or {},
        "dxy12": lambda: neg(pct_chg(dxy, 12)),
        "dxy3": lambda: neg(pct_chg(dxy, 3)),
        "copper12": lambda: pct_chg(P.get("COPPER") or {}, 12),
        "curve": lambda: P.get("T10Y3M") or {},
        "real10": lambda: P.get("DFII10") or P.get("QT_real10") or {},
        "bei3": lambda: neg(diff(P.get("T10YIE") or {}, 3)),
        "real3": lambda: neg(diff(P.get("DFII10") or {}, 3)),
    }[key]()


def asset_legs(a, px, cs, P):
    """[{id, name, source, page, kind, s}] -- every reading of the asset topic, signed so plus should help the market."""
    L = []

    def add(lid, name, source, page, kind, s):
        if s:
            L.append({"id": lid, "name": name, "source": source, "page": page, "kind": kind, "s": s})

    add("cs", "Combined score for %s" % a["short"], "combined score", "/combined-score.html#s-today", "engine",
        {m: max(-2.5, min(2.5, (v - 50.0) / 20.0)) for m, v in (cs or {}).items()})
    add("mom12", "%s 12-1 month momentum" % a["short"], "quant tools (momentum)", "/quant-tools.html", "engine",
        combine(pct_chg(px, 12), pct_chg(px, 1), lambda x, y: x - y))
    add("trend10", "%s above its 10-month average" % a["short"], "quant tools (trend)", "/quant-tools.html", "engine", ratio_to_mean(px, 10))
    add("mom3", "%s 3-month move" % a["short"], "regime board (3-month momentum)", "/regime-board.html", "engine", pct_chg(px, 3))
    for ax, sign in a["axes"].items():
        s = P.get("RV_" + ax) or {}
        add("rv_" + ax, AXIS_NAMES[ax] + (" (inverse)" if sign < 0 else ""), "market regime verdict", "/regime-verdict.html#s-axes", "engine",
            s if sign > 0 else neg(s))
    for k in a.get("extra") or []:
        name, source, page = EXTRA[k]
        add(k, name, source, page, "engine" if not source.startswith("FRED") else "data", _extra_series(k, P))
    return L


def outcome(px, P):
    """{ym: return over 3-month bills in the next 3 months, %}."""
    tb = P.get("TB3MS") or {}
    out = {}
    for m, v in px.items():
        f = px.get(shift(m, H))
        if v and f:
            out[m] = (f / v - 1) * 100 - (tb.get(m) or 0.0) / 4.0
    return out


def _stat(z, y, months, lo, hi, h):
    pairs = [(z[m], y[m]) for m in months if lo <= m <= hi and m in z and m in y]
    if len(pairs) < 24:
        return None
    ic = pearson([p[0] for p in pairs], [p[1] for p in pairs])
    hit = sum(1 for p in pairs if (p[0] > 0) == (p[1] > 0) and p[0] != 0) / float(len(pairs)) * 100
    return {"n": len(pairs), "ic": round(ic, 3) if ic is not None else None,
            "t": round(ic_t(ic, len(pairs), h), 2) if ic is not None else None, "hit": round(hit, 1)}


def call_of(s):
    return "up" if s > BAND else ("down" if s < -BAND else "mixed")


def score_topic(L, y, months, train, test_from, end, h=H):
    """standardize legs, weights from the training years, monthly score, odds and the tested record."""
    for g in L:
        g["z"] = {m: v / 2.5 for m, v in expanding_z(g["s"], months, min_n=24).items()}
        g["train"] = _stat(g["z"], y, months, train[0], train[1], h)
        g["test"] = _stat(g["z"], y, months, test_from, end, h)
        t = (g["train"] or {}).get("t")
        g["w"] = round(min(W_CAP, t), 2) if (t is not None and t >= T_MIN and (g["train"] or {}).get("n", 0) >= MIN_TRAIN) else 0.0
    score = {}
    for m in months:
        num = den = 0.0
        for g in L:
            if g["w"] > 0 and m in g["z"]:
                num += g["w"] * g["z"][m]
                den += g["w"]
        if den > 0:
            score[m] = num / den
    trp = [(score[m], 1 if y[m] > 0 else 0) for m in months if train[0] <= m <= train[1] and m in score and m in y]
    la, lb = logistic_fit([p[0] for p in trp], [p[1] for p in trp]) if len(trp) >= 24 else (0.0, 0.0)

    def judge(lo, hi):
        rows = [(score[m], y[m]) for m in months if lo <= m <= hi and m in score and m in y]
        if len(rows) < 12:
            return None
        called = [(s, v) for s, v in rows if call_of(s) != "mixed"]
        hits = sum(1 for s, v in called if (s > 0) == (v > 0))
        ups = sum(1 for _, v in rows if v > 0)
        ic = pearson([s for s, _ in rows], [v for _, v in rows])
        up_rows = [v for s, v in rows if call_of(s) == "up"]
        dn_rows = [v for s, v in rows if call_of(s) == "down"]
        mx_rows = [v for s, v in rows if call_of(s) == "mixed"]
        return {"n": len(rows), "called": len(called), "hit": round(hits / float(len(called)) * 100, 1) if called else None,
                "base_up": round(ups / float(len(rows)) * 100, 1),
                "best_guess": round(max(ups, len(rows) - ups) / float(len(rows)) * 100, 1),
                "ic": round(ic, 3) if ic is not None else None, "t": round(ic_t(ic, len(rows), h), 2) if ic is not None else None,
                "avg_when_up": round(sum(up_rows) / len(up_rows), 2) if up_rows else None,
                "avg_when_down": round(sum(dn_rows) / len(dn_rows), 2) if dn_rows else None,
                "avg_when_mixed": round(sum(mx_rows) / len(mx_rows), 2) if mx_rows else None,
                "avg_all": round(sum(v for _, v in rows) / len(rows), 2),
                "up_after": {c: {"n": len(x), "pct": round(100.0 * sum(1 for v in x if v > 0) / len(x), 1)}
                             for c, x in (("up", up_rows), ("mixed", mx_rows), ("down", dn_rows)) if x},
                "n_up": len(up_rows), "n_down": len(dn_rows)}
    return {"score": score, "logit": (la, lb), "train": judge(*train), "test": judge(test_from, end)}


def timing(score, px, P, months, lo, hi, end):
    """hold the market when favored, half when neutral, bills when avoided; each month-end call sets the next month."""
    tb = P.get("TB3MS") or {}
    strat, hold, cash, ws = [], [], [], []
    for m in months:
        n = shift(m, 1)
        if not (lo <= m <= hi) or m not in score or not px.get(m) or not px.get(n) or n > end:
            continue
        r = (px[n] / px[m] - 1) * 100
        bill = (tb.get(n) or tb.get(m) or 0.0) / 12.0
        c = call_of(score[m])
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
    a = sum(ws) / len(ws) if ws else 0.0
    # even = the same average share of the market held every month: the plain way to hold less
    return {"rule": curve_stats(strat), "hold": curve_stats(hold), "sharpe_rule": sharpe(strat), "sharpe_hold": sharpe(hold),
            "even": dict(curve_stats([a * r + (1 - a) * c for r, c in zip(hold, cash)]) or {}, share=round(a, 2))}


def cuts_risk(rt, tm):
    """a hold-less rule is worth its missed return only when it beats holding the same average share every month. That share has
    the market's own Sharpe, so the rule needs a clearly better one (0.10) and a smaller worst fall than that share, and the
    market has to do worse after its down calls than in an average month."""
    tm = tm or {}
    r, h, e, w = tm.get("sharpe_rule"), tm.get("sharpe_hold"), (tm.get("even") or {}).get("worst"), (tm.get("rule") or {}).get("worst")
    dn, al = (rt or {}).get("avg_when_down"), (rt or {}).get("avg_all")
    return None not in (r, h, e, w, dn, al) and r >= h + 0.10 and w > e and dn < al


def verdict(rt, tm):
    """plain verdict from the out-of-sample record: edge / cuts risk / weak edge / no edge."""
    if not rt or rt.get("hit") is None:
        return "not enough history"
    if (rt.get("ic") or 0) <= 0:                                   # after 2010 it pointed the wrong way
        return "no edge"
    beat = rt["hit"] - rt["best_guess"]
    if (rt.get("t") or 0) >= 2 and beat >= 3:
        return "edge"
    if cuts_risk(rt, tm):
        return "cuts risk"
    if (rt.get("t") or 0) >= 1 and (rt.get("ic") or 0) > 0:
        return "weak edge"
    return "no edge"


def build_asset(a, inp, P, end):
    """one asset topic: today's call, every reading with its weight, the record and the monthly history."""
    train = a.get("train") or TRAIN
    test_from = a.get("test_from") or TEST_FROM
    if a["px"][0].startswith("ust:"):
        px = bond_levels(P.get("DGS30") or {})
        etf = (inp.get("closes") or {}).get(a["px"][1]) or {}
    else:
        px = _closes(inp, a)
        etf = {}
    cs = {}
    for r in ((inp.get("cs_hist") or {}).get("assets") or {}).get(a["cs"]) or []:
        if isinstance(r, (list, tuple)) and len(r) >= 2 and _num(r[1]) is not None:
            cs[r[0]] = float(r[1])
    if not px:
        return None
    start = min(px)
    months = month_range(start, end)
    L = asset_legs(a, px, cs, P)
    y = outcome(px, P)
    last_full = shift(end, -H)
    res = score_topic(L, y, months, train, test_from, last_full)
    sc = res["score"]
    now_m = end if end in sc else (shift(end, -1) if shift(end, -1) in sc else None)
    s = sc.get(now_m) if now_m else None
    # odds = what followed this same call since the test began (24 months or more), not the fit the call was built on
    ua = ((res["test"] or {}).get("up_after") or {}).get(call_of(s)) if s is not None else None
    p_up = ua["pct"] / 100.0 if ua and ua["n"] >= 24 else None
    tm_test = timing(sc, px, P, months, test_from, shift(end, -1), shift(end, -1))
    tm_train = timing(sc, px, P, months, train[0], train[1], shift(end, -1))
    v = verdict(res["test"], tm_test) if any(g["w"] > 0 for g in L) else "no tested reading"
    vol3 = None
    ys = [y[m] for m in months if m in y and m >= shift(end, -12 * 10)]
    if len(ys) > 24:
        mu = sum(ys) / len(ys)
        vol3 = math.sqrt(sum((x - mu) ** 2 for x in ys) / (len(ys) - 1))
    return {"asset": a, "px": px, "etf": etf, "cs": cs, "legs": L, "y": y, "res": res, "months": months, "now_m": now_m,
            "score": s, "p_up": p_up, "verdict": v, "timing": {"train": tm_train, "test": tm_test}, "train": train,
            "test_from": test_from, "vol3": vol3}


SECTORS = [("XLK", "Technology"), ("XLF", "Financials"), ("XLV", "Health care"), ("XLY", "Consumer discretionary"),
           ("XLP", "Consumer staples"), ("XLI", "Industrials"), ("XLE", "Energy"), ("XLU", "Utilities"), ("XLB", "Materials"),
           ("SMH", "Semiconductors"), ("VNQ", "Real estate")]


def build_sectors(inp, end, top=3):
    """US sectors: rank by the combined score each month, the top 3 against all of them over the next month."""
    csh = (inp.get("cs_hist") or {}).get("assets") or {}
    closes = inp.get("closes") or {}
    sc, px = {}, {}
    for sym, _ in SECTORS:
        sc[sym] = {r[0]: float(r[1]) for r in csh.get(sym) or [] if isinstance(r, (list, tuple)) and len(r) >= 2 and _num(r[1]) is not None}
        px[sym] = {k: float(v) for k, v in (closes.get("risk:" + sym) or {}).items() if _num(v)}
    months = month_range("2001-01", end)
    lead, rows = {}, []
    for m in months:
        n = shift(m, 1)
        have = [s for s, _ in SECTORS if m in sc[s] and px[s].get(m) and px[s].get(n)]
        if len(have) < 7:
            continue
        rets = {s: px[s][n] / px[s][m] - 1 for s in have}
        ranked = sorted(have, key=lambda s: -sc[s][m])
        tp = sum(rets[s] for s in ranked[:top]) / top
        bt = sum(rets[s] for s in ranked[-top:]) / top
        al = sum(rets.values()) / len(rets)
        lead[m] = (tp - al) * 100
        rows.append((m, tp, al, bt))

    def rec(lo, hi):
        xs = [(m, tp, al, bt) for m, tp, al, bt in rows if lo <= m <= hi]
        if len(xs) < 24:
            return None
        diffs = [(tp - al) * 100 for _, tp, al, _ in xs]
        mu = sum(diffs) / len(diffs)
        sd = math.sqrt(sum((d - mu) ** 2 for d in diffs) / (len(diffs) - 1)) or 1
        t = mu / sd * math.sqrt(len(diffs))
        top_c = curve_stats([tp * 100 for _, tp, _, _ in xs])
        all_c = curve_stats([al * 100 for _, _, al, _ in xs])
        bot_c = curve_stats([bt * 100 for _, _, _, bt in xs])
        return {"months": len(xs), "lead_per_month": round(mu, 3), "t": round(t, 2),
                "beat_pct": round(100.0 * sum(1 for d in diffs if d > 0) / len(diffs), 1),
                "top": top_c, "all": all_c, "bottom": bot_c}
    train, test = rec("2001-01", "2010-12"), rec("2011-01", shift(end, -1))
    vt = "no edge"
    if test and test["t"] >= 2:
        vt = "edge"
    elif test and test["t"] >= 1 and (test["top"] or {}).get("cagr", 0) > (test["all"] or {}).get("cagr", 0):
        vt = "weak edge"
    now = []
    for sym, nm in SECTORS:
        s = sc[sym]
        m = end if end in s else (shift(end, -1) if shift(end, -1) in s else None)
        if m is None:
            continue
        prev = s.get(shift(m, -12))
        p = px[sym]
        r3 = (p[m] / p[shift(m, -3)] - 1) * 100 if p.get(m) and p.get(shift(m, -3)) else None
        now.append({"sym": sym, "name": nm, "score": round(s[m], 1), "month": m, "year_ago": round(prev, 1) if prev is not None else None,
                    "year_change": round(s[m] - prev, 1) if prev is not None else None, "r3m": round(r3, 1) if r3 is not None else None})
    now.sort(key=lambda r: -r["score"])
    for i, r in enumerate(now):
        r["rank"] = i + 1
        r["call"] = "up" if i < top else ("down" if i >= len(now) - top else "mixed")
    return {"now": now, "record": {"train": train, "test": test}, "verdict": vt, "lead": lead, "top": top}
