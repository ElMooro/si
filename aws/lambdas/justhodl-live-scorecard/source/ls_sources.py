"""justhodl-live-scorecard: what each engine is calling today, read from the document it already publishes. Pure Python, no I/O.

collect(docs, written, now) returns, for every source in SOURCES, {"status", "doc", "generated_at", "written", "as_of", "hist", and
one of "calls" (buy or sell lists), "expo" (how much of the S&P 500 a timing signal holds, 0 to 1), "weights" (a fund mix) or
"axes" (the macro calls)}. Nothing here decides anything: a name is on a list because its engine put it there.

A call row: k the instrument it is graded on, o the engine's own code when it differs, s "buy" or "sell", r rank, v the engine's
score, n name, px / pd the price and its day as the engine showed it, st / tg stop and target, h days the engine gave it.
"""
from __future__ import annotations

from datetime import datetime, timezone

STALE_HOURS = 60.0      # a source not written for this long is not logged (its open calls are left as they are)

# the engines' codes -> something a person can buy and a free source prices every day
MAP = {
    "^GSPC": "SPY", "SPX": "SPY", "^NDX": "QQQ", "UST10Y": "IEF", "UST30Y": "TLT", "CLUSD": "USO", "BZUSD": "BNO", "NGUSD": "UNG",
    "RBUSD": "UGA", "GCUSD": "GLD", "SIUSD": "SLV", "HGUSD": "CPER", "PLUSD": "PPLT", "PAUSD": "PALL", "ZCUSX": "CORN",
    "KEUSX": "WEAT", "ZWUSX": "WEAT", "ZSUSX": "SOYB", "SBUSX": "CANE", "HOUSD": "HO=F", "CTUSX": "CT=F", "KCUSX": "KC=F",
    "LEUSX": "LE=F", "CCUSD": "CC=F", "DX-Y.NYB": "UUP", "BTCUSD": "BTC-USD", "ETHUSD": "ETH-USD", "SOLUSD": "SOL-USD",
    "FX:EUR": "FXE", "FX:JPY": "FXY", "FX:GBP": "FXB", "FX:CHF": "FXF", "FX:AUD": "FXA", "FX:CAD": "FXC", "FX:MXN": "MXNUSD=X",
    "FX:KRW": "KRWUSD=X", "FX:CNY": "CNYUSD=X", "FX:INR": "INRUSD=X", "FX:SGD": "SGDUSD=X", "FX:NOK": "NOKUSD=X",
    "FX:SEK": "SEKUSD=X", "FX:NZD": "NZDUSD=X", "FX:BRL": "BRLUSD=X", "FX:ZAR": "ZARUSD=X", "FX:TRY": "TRYUSD=X",
    "^GDAXI": "EWG", "^N225": "EWJ", "^FTSE": "EWU", "^GSPTSE": "EWC", "^FCHI": "EWQ", "^KS11": "EWY", "^AXJO": "EWA",
    "^BVSP": "EWZ", "^HSI": "EWH", "^SSMI": "EWL", "^TWII": "EWT", "^NSEI": "INDA", "^MXX": "EWW", "^IBEX": "EWP",
    "FTSEMIB.MI": "EWI", "000001.SS": "ASHR", "^STOXX50E": "FEZ", "^STOXX": "VGK", "^STI": "EWS", "^JKSE": "EIDO", "^KLSE": "EWM",
    "^RUT": "IWM", "^DJI": "DIA", "^TASI.SR": "KSA", "^TA125.TA": "EIS",
}
# a pair is graded as the pair: a sell of USDJPY is a sell of the dollar against the yen. "FX:JPY" is the yen's value in dollars
FX_BY_PAIR = {"EURUSD": "EUR", "GBPUSD": "GBP", "AUDUSD": "AUD", "NZDUSD": "NZD", "USDJPY": "JPY", "USDCHF": "CHF", "USDCAD": "CAD",
              "USDMXN": "MXN", "USDKRW": "KRW", "USDCNY": "CNY", "USDCNH": "CNY", "USDINR": "INR", "USDSGD": "SGD", "USDNOK": "NOK",
              "USDSEK": "SEK", "USDBRL": "BRL", "USDZAR": "ZAR", "USDTRY": "TRY"}
CUR = set(FX_BY_PAIR.values())
FUTURES = {"CL=F": "USO", "BZ=F": "BNO", "NG=F": "UNG", "RB=F": "UGA", "GC=F": "GLD", "SI=F": "SLV", "HG=F": "CPER", "PL=F": "PPLT", "PA=F": "PALL",
           "ZC=F": "CORN", "ZW=F": "WEAT", "KE=F": "WEAT", "ZS=F": "SOYB", "SB=F": "CANE", "ES=F": "SPY", "NQ=F": "QQQ"}
COINS = {"BTC", "ETH", "SOL", "XRP", "BNB", "ADA", "DOGE", "LTC", "BCH", "LINK", "AVAX", "DOT", "TRX", "XLM"}

DEC = "data/decision-desk.json"
SCR = "data/buy-check/screener.json"
BUY = "data/buy-check.json"
CS = "data/combined-score.json"
PM = "data/pick-models.json"
PMS = "data/pick-models/stocks.json"
OF = "data/opportunity-finder/signals.json"
TH = "data/theme-heat.json"
SS = "data/sell-signals.json"
AI = "data/asset-picker/ideas.json"
RBP = "data/regime-board/picks.json"
PB = "data/portfolio-builder.json"
RV = "data/regime-verdict.json"
BT = "data/best-trades.json"
TV = "data/tool-verdicts.json"
PE = "data/portfolio-engine.json"
WI = "data/ways-in.json"
DOCS = [DEC, SCR, BUY, CS, PM, PMS, OF, TH, SS, AI, RBP, PB, RV, BT, TV, PE, WI]

# id, name, family, kind, page, document. kind: buy / sell = a list; timing = share of the S&P 500 held; book = a fund mix;
# wide = a wide net (hundreds of names: judged as one basket, names logged but not listed one by one)
SOURCES = [
    ("best_trades", "Best trades: the short list", "Best trades", "buy", "/best-trades.html", BT),
    ("best_rule", "Best trades: what its tested rule holds", "Best trades", "book", "/best-trades.html", BT),
    ("dec_buy", "Final decisions: favor", "Final decisions", "buy", "/decisions.html", DEC),
    ("dec_sell", "Final decisions: reduce", "Final decisions", "sell", "/decisions.html", DEC),
    ("sec_buy", "Final decision: 3 favored sectors", "Final decisions", "buy", "/decisions.html", DEC),
    ("sec_sell", "Final decision: 3 weakest sectors", "Final decisions", "sell", "/decisions.html", DEC),
    ("dec_spy", "Final decision on the S&P 500", "Market timing", "timing", "/decisions.html", DEC),
    ("rv_risk", "Regime verdict: risk on or off", "Market timing", "timing", "/regime-verdict.html", RV),
    ("gate", "Buy checklist: strict market gate", "Market timing", "timing", "/buy-check.html", BUY),
    ("lean_mkt", "Buy checklist: lean market score", "Market timing", "timing", "/buy-check.html", BUY),
    ("score_spx", "Combined score for the S&P 500", "Market timing", "timing", "/combined-score.html", CS),
    ("vrp", "VIX against the GARCH forecast", "Market timing", "timing", "/quant-tools.html", CS),
    ("liq", "Fed net liquidity (4 weeks)", "Market timing", "timing", "/quant-tools.html", CS),
    ("blead", "High beta running, leaders flat", "Market timing", "timing", "/combined-score.html", CS),
    ("cusum", "CUSUM trend break", "Market timing", "timing", "/quant-tools.html", CS),
    ("credit", "Credit spread trend", "Market timing", "timing", "/quant-tools.html", CS),
    ("vts", "VIX term structure", "Market timing", "timing", "/quant-tools.html", CS),
    ("hmm", "Hidden Markov regime", "Market timing", "timing", "/quant-tools.html", CS),
    ("trend_spx", "S&P 500 against its 10-month average", "Market timing", "timing", "/combined-score.html", CS),
    ("strict_now", "Buy checklist: strict buy", "Buy checklist", "buy", "/buy-screener.html", SCR),
    ("strict_fit", "Buy checklist: passes every stock rule", "Buy checklist", "buy", "/buy-screener.html", SCR),
    ("lean_buy", "Buy checklist: lean buy", "Buy checklist", "wide_buy", "/buy-screener.html", SCR),
    ("cs_buy", "Combined score: buy", "Combined score", "buy", "/combined-score.html", CS),
    ("cs_sell", "Combined score: sell", "Combined score", "sell", "/combined-score.html", CS),
    ("pm_vmq", "Value + momentum + quality", "Pick models", "buy", "/pick-models.html", PMS),
    ("pm_high52", "52-week high", "Pick models", "buy", "/pick-models.html", PMS),
    ("pm_lowbeta", "Betting against beta", "Pick models", "buy", "/pick-models.html", PMS),
    ("pm_def", "Defensive blend", "Pick models", "buy", "/pick-models.html", PMS),
    ("pm_resmom", "Residual momentum", "Pick models", "buy", "/pick-models.html", PMS),
    ("pm_indmom", "Industry momentum", "Pick models", "buy", "/pick-models.html", PMS),
    ("pm_nsi", "Buybacks", "Pick models", "buy", "/pick-models.html", PMS),
    ("pm_agr", "Asset growth", "Pick models", "buy", "/pick-models.html", PMS),
    ("pm_magic", "Magic formula", "Pick models", "buy", "/pick-models.html", PMS),
    ("pm_qmj", "Quality minus junk", "Pick models", "buy", "/pick-models.html", PMS),
    ("pm_com_val", "Commodity value", "Pick models", "buy", "/pick-models.html", PM),
    ("pm_com_mom", "Commodity momentum", "Pick models", "buy", "/pick-models.html", PM),
    ("pm_country", "Country value + momentum", "Pick models", "buy", "/pick-models.html", PM),
    ("pm_sector", "Sector rotation", "Pick models", "buy", "/pick-models.html", PM),
    ("pm_gem", "Dual momentum", "Pick models", "buy", "/pick-models.html", PM),
    ("opp", "Opportunity finder", "Opportunity finder", "buy", "/opportunity-finder.html", OF),
    ("wi_steadyup", "Ways to invest: rising steadily", "Ways to invest", "buy", "/ways-in.html#s-scan", WI),
    ("wi_turning", "Ways to invest: cheap and turning up", "Ways to invest", "buy", "/ways-in.html#s-scan", WI),
    ("wi_dip", "Ways to invest: pulled back inside a rise", "Ways to invest", "buy", "/ways-in.html#s-scan", WI),
    ("theme_hot", "Theme heat: 5 hottest themes", "Theme heat", "buy", "/theme-heat.html", TH),
    ("theme_etf", "Theme heat: top 25 ETFs", "Theme heat", "buy", "/theme-heat.html", TH),
    ("theme_stk", "Theme heat: top 40 stocks", "Theme heat", "buy", "/theme-heat.html", TH),
    ("ap_stk", "Asset picker: 40 stocks", "Asset picker", "buy", "/asset-picker.html", AI),
    ("ap_ast", "Asset picker: markets held", "Asset picker", "buy", "/asset-picker.html", AI),
    ("rb_assets", "Regime board: top 5 assets", "Regime board", "buy", "/regime-board.html", RBP),
    ("rb_sectors", "Regime board: top 5 sectors", "Regime board", "buy", "/regime-board.html", RBP),
    ("rb_etfs", "Regime board: top 5 ETFs", "Regime board", "buy", "/regime-board.html", RBP),
    ("rb_stocks", "Regime board: top 5 stocks", "Regime board", "buy", "/regime-board.html", RBP),
    ("sell_now", "Sell signals: sell", "Sell signals", "sell", "/sell.html", SS),
    ("sell_watch", "Sell signals: watch", "Sell signals", "wide_sell", "/sell.html", SS),
    ("pb_bl_balanced", "Portfolio builder: balanced", "Portfolio builder", "book", "/portfolio-builder.html", PB),
    ("pb_bl_growth", "Portfolio builder: growth", "Portfolio builder", "book", "/portfolio-builder.html", PB),
    ("pb_bl_cautious", "Portfolio builder: cautious", "Portfolio builder", "book", "/portfolio-builder.html", PB),
    ("pb_bl_score", "Portfolio builder: combined score views", "Portfolio builder", "book", "/portfolio-builder.html", PB),
    ("pb_erc", "Portfolio builder: risk parity", "Portfolio builder", "book", "/portfolio-builder.html", PB),
    ("pb_hrp", "Portfolio builder: hierarchical risk parity", "Portfolio builder", "book", "/portfolio-builder.html", PB),
    ("pe_balanced", "Portfolio: suggested mix, balanced", "Portfolio", "book", "/portfolio-engine.html#s-sug", PE),
    ("pe_cautious", "Portfolio: suggested mix, cautious", "Portfolio", "book", "/portfolio-engine.html#s-sug", PE),
    ("pe_aggressive", "Portfolio: suggested mix, aggressive", "Portfolio", "book", "/portfolio-engine.html#s-sug", PE),
    ("pe_hedged", "Portfolio: balanced with hedges", "Portfolio", "book", "/portfolio-engine.html#s-sug", PE),
    ("macro", "Macro calls", "Macro calls", "macro", "/regime-verdict.html", RV),
]
META = {s[0]: {"id": s[0], "name": s[1], "family": s[2], "kind": s[3], "page": s[4], "doc": s[5]} for s in SOURCES}
STOCK_MODELS = ["vmq", "high52", "lowbeta", "def", "resmom", "indmom", "nsi", "agr", "magic", "qmj"]
TOP_FIFTH = 80.0
NOT_COVERED = [
    "Pick models' government bond picks (countries' 10-year bonds): no free daily price for a single country's bond",
    "Regime board's industry picks: they are research industry groups, not something you can buy",
    "Dollar call: the regime verdict has no tested reading for it, so there is no call to grade",
]


def num(v):
    try:
        x = float(v)
        return x if x == x and abs(x) != float("inf") else None
    except (TypeError, ValueError):
        return None


def instrument(code, listed=False):
    """the engine's code -> the symbol it is graded on, or None when no free daily price exists. listed=True: the engine publishes
    tickers, so INR is Infinity Natural Resources and NOK is Nokia, not two currencies."""
    c = str(code or "").strip().upper()
    if not c or c.startswith("FF:") or c.startswith("GOV:"):
        return None
    if listed and c in CUR:
        return c
    if c in MAP:
        return MAP[c]
    if c in FUTURES:
        return FUTURES[c]
    if c.endswith("USD") and c[:-3] in COINS:
        return c[:-3] + "-USD"
    if c in FX_BY_PAIR:
        return c + "=X" if c.startswith("USD") else MAP.get("FX:" + FX_BY_PAIR[c])
    if c in CUR:
        return MAP.get("FX:" + c)
    if c.startswith("^") or c.startswith("FX:") or ":" in c or " " in c:
        return None
    return c


def row(code, side, rank=None, score=None, name=None, px=None, day=None, stop=None, target=None, days=None, listed=False):
    k = instrument(code, listed)
    r = {"k": k, "s": side}
    if k != str(code):
        r["o"] = str(code)
    for key, v in (("r", rank), ("v", num(score)), ("n", (str(name)[:60] if name else None)), ("px", num(px)), ("pd", str(day)[:10] if day else None),
                   ("st", num(stop)), ("tg", num(target)), ("h", days)):
        if v is not None:
            r[key] = v
    return r


def dedupe(rows):
    """one call per instrument and list (two codes can share a fund: the first, better ranked one is kept)."""
    seen, out, blank = set(), [], []
    for r in rows:
        if r["k"] is None:
            blank.append(r)
        elif r["k"] not in seen:
            seen.add(r["k"])
            out.append(r)
    return out, blank


def _dicts(x):
    return [r for r in x or [] if isinstance(r, dict)]


# ------------------------------------------------------------------ one reader per document
DEC_SYM = {"spy": "SPY", "qqq": "QQQ", "efa": "EFA", "eem": "EEM", "bonds": "TLT", "gold": "GLD", "oil": "USO", "copper": "CPER", "btc": "BTC-USD"}


def read_decisions(d):
    tops = {t.get("id"): t for t in _dicts(d.get("topics"))}
    if not tops:
        raise ValueError("no topics")
    buys, sells = [], []
    for tid, sym in DEC_SYM.items():
        t = tops.get(tid) or {}
        c = t.get("call")
        if c in ("up", "down") and t.get("counted") is not False:        # a lean with no tested edge is not a decision
            r = row(sym, "buy" if c == "up" else "sell", None, t.get("score"), t.get("name"), days=91)
            r["g"] = t.get("grade")
            (buys if c == "up" else sells).append(r)
    for lst in (buys, sells):
        lst.sort(key=lambda r: -abs(r.get("v") or 0))
        for i, r in enumerate(lst):
            r["r"] = i + 1
    sb, sl = [], []
    for b in _dicts((tops.get("sectors") or {}).get("board")):
        if b.get("call") == "up":
            sb.append(row(b.get("sym"), "buy", b.get("rank"), b.get("score"), b.get("name"), days=30))
        elif b.get("call") == "down":
            sl.append(row(b.get("sym"), "sell", b.get("rank"), b.get("score"), b.get("name"), days=30))
    out = {"dec_buy": {"calls": buys, "hist": None}, "dec_sell": {"calls": sells, "hist": None},
           "sec_buy": {"calls": sb, "hist": (tops.get("sectors") or {}).get("verdict")},
           "sec_sell": {"calls": sl, "hist": (tops.get("sectors") or {}).get("verdict")}}
    s = tops.get("spy") or {}
    e = {"up": 1.0, "down": 0.0, "mixed": 0.5}.get(s.get("call"))
    if s.get("counted") is False:
        e = 1.0                                              # no tested call: hold the usual weight
    out["dec_spy"] = {"expo": e, "text": s.get("label"), "hist": s.get("verdict")}
    out["_conclusion"] = {k: (d.get("conclusion") or {}).get(k) for k in ("stance", "stance_text", "text")}
    return out


def read_regime(d):
    axes = {a.get("id"): a for a in _dicts(d.get("axes"))}
    if not axes:
        raise ValueError("no axes")
    r = axes.get("risk") or {}
    rows = []
    for a in axes.values():
        rows.append({"id": a.get("id"), "name": a.get("name"), "call": a.get("call"), "label": a.get("label"), "h": a.get("h"),
                     "score": num(a.get("score")), "p_up": num(a.get("p_up")), "hist": a.get("verdict"), "outcome": a.get("outcome")})
    return {"rv_risk": {"expo": {"up": 1.0, "down": 0.0, "mixed": 0.5}.get(r.get("call")), "text": r.get("label"), "hist": r.get("verdict")},
            "macro": {"axes": rows, "hist": None}}


def read_buy(d):
    m = d.get("macro") or {}
    g, lean = m.get("gate"), m.get("lean")
    if not isinstance(g, dict) or not isinstance(g.get("open"), bool):
        raise ValueError("no market gate")
    npass, ntot = g.get("passed") or g.get("pass") or g.get("ok"), g.get("total") or g.get("of") or g.get("n")
    out = {"gate": {"expo": 1.0 if g["open"] else 0.0, "hist": None,
                    "text": ("Open" if g["open"] else "Closed") + (": %s of %s market rules pass" % (npass, ntot) if npass is not None and ntot else "")}}
    if isinstance(lean, dict) and isinstance(lean.get("on"), bool):
        out["lean_mkt"] = {"expo": 1.0 if lean["on"] else 0.0, "hist": None,
                           "text": "%s: score %s, on from %s" % ("On" if lean["on"] else "Off", lean.get("score"), lean.get("threshold"))}
    return out


def read_screener(d):
    rows = _dicts(d.get("rows"))
    head = d.get("head") or {}
    if not rows or "gate_open" not in head:
        raise ValueError("no screener rows")
    fits = [row(r.get("sym"), "buy", i + 1, r.get("pass"), r.get("name"), r.get("px"), r.get("date"), listed=True) for i, r in enumerate(x for x in rows if x.get("fits"))]
    lean = [row(r.get("sym"), "buy", None, None, r.get("name"), r.get("px"), r.get("date"), listed=True) for r in rows if r.get("lean") == "lean buy"]
    return {"strict_now": {"calls": [dict(r) for r in fits] if head.get("gate_open") else [], "hist": None,
                           "text": None if head.get("gate_open") else "no strict buys while the market gate is closed"},
            "strict_fit": {"calls": fits, "hist": None}, "lean_buy": {"calls": lean, "hist": None}}


CS_EXPO = {
    "score_spx": {"buy": 1.0, "hold": 0.5, "sell": 0.0}, "vrp": {"true": 1.0, "false": 0.0}, "liq": {"true": 1.0, "false": 0.0},
    "blead": {"ON": 1.0, "OFF": None}, "cusum": {"1": 1.0, "0": 1.0, "-1": 0.5}, "credit": {"true": 0.5, "false": 1.0},
    "vts": {"true": 0.0, "false": 1.0}, "regime": {"calm": 1.0, "stressed": 0.5, "crisis": 0.25}, "trend_spx": {"true": 1.0, "false": 0.0},
}


def read_combined(d):
    board = _dicts(d.get("board"))
    if not board:
        raise ValueError("no board")
    buys, sells = [], []
    for b in board:
        if b.get("read") in ("buy", "sell") and b.get("live", True):
            side = b["read"]
            (buys if side == "buy" else sells).append(row(b.get("id"), side, None, b.get("score"), b.get("n"), day=None, days=91))
    buys.sort(key=lambda r: -(r.get("v") or 0))
    sells.sort(key=lambda r: (r.get("v") if r.get("v") is not None else 999))
    for lst in (buys, sells):
        for i, r in enumerate(lst):
            r["r"] = i + 1
    out = {"cs_buy": {"calls": buys, "hist": None}, "cs_sell": {"calls": sells, "hist": None}}
    for s in _dicts((d.get("alerts") or {}).get("states")):
        sid = "hmm" if s.get("id") == "regime" else s.get("id")
        if sid not in META or META[sid]["kind"] != "timing":
            continue
        st = s.get("state")
        key = str(st).lower() if isinstance(st, bool) else str(st)
        table = CS_EXPO.get(s.get("id")) or {}
        if st is None or key not in table:
            out[sid] = {"expo": None, "text": s.get("text"), "hist": s.get("verdict"), "missing": True}
        else:
            out[sid] = {"expo": table[key], "text": s.get("text"), "hist": s.get("verdict")}
    return out


def read_pick_stocks(d):
    rows = _dicts(d.get("rows"))
    if len(rows) < 100:
        raise ValueError("only %d stocks" % len(rows))
    out = {}
    for m in STOCK_MODELS:
        got = []
        for r in rows:
            v = num(r.get(m)) if m in ("vmq", "def") else num((r.get("p") or {}).get(m))
            if v is not None and v >= TOP_FIFTH:
                got.append((v, r))
        got.sort(key=lambda x: (-x[0], str(x[1].get("t"))))
        out["pm_" + m] = {"calls": [row(r.get("t"), "buy", i + 1, v, r.get("name"), days=30, listed=True) for i, (v, r) in enumerate(got)], "hist": None}
    return out


def _third(rows, value):
    got = [(value(r), r) for r in _dicts(rows) if value(r) is not None]
    got.sort(key=lambda x: -x[0])
    k = max(1, int(round(len(got) / 3.0)))
    return got[:k]


def read_pick_models(d):
    if not d.get("commodity") and not d.get("sector"):
        raise ValueError("no model lists")
    out = {}
    for sid, lst, f in (("pm_com_val", d.get("commodity"), lambda r: num((r.get("sig") or {}).get("rev"))),
                        ("pm_com_mom", d.get("commodity"), lambda r: num((r.get("sig") or {}).get("mom"))),
                        ("pm_country", d.get("country"), lambda r: num(r.get("score"))),
                        ("pm_sector", d.get("sector"), lambda r: num((r.get("sig") or {}).get("mom")))):
        out[sid] = {"calls": [row(r.get("k"), "buy", i + 1, v, r.get("name"), days=30) for i, (v, r) in enumerate(_third(lst, f))], "hist": None}
    h = (d.get("gem") or {}).get("hold")
    sym = {"us": ("SPY", "S&P 500"), "intl": ("EFA", "Stocks outside the US"), "bonds": ("AGG", "US bonds"), "bills": ("BIL", "Treasury bills")}.get(h)
    out["pm_gem"] = {"calls": [row(sym[0], "buy", 1, None, sym[1], days=30)] if sym else [], "hist": None}
    ver = {m.get("id"): m.get("verdict") for m in _dicts(d.get("models"))}
    out["_verdicts"] = {"pm_" + k: v for k, v in ver.items()}
    return out


def read_opportunity(d):
    rows = _dicts(d.get("rows"))
    if not rows:
        raise ValueError("no rows")
    got = [r for r in rows if r.get("methods")]
    got.sort(key=lambda r: (-len(r["methods"]), -(num(r.get("ml")) or 0)))
    return {"opp": {"calls": [row(r.get("s"), "buy", i + 1, len(r["methods"]), None, r.get("px"), d.get("as_of"), r.get("stop"), r.get("target"),
                                  d.get("horizon_days")) for i, r in enumerate(got)], "hist": "edge"}}


def read_ways(d):
    """the three short lists of markets, each graded on the fund the page names as the best way in"""
    s = d.get("scan") or {}
    by = {r.get("id"): r for r in _dicts(s.get("rows"))}
    if len(by) < 50:
        raise ValueError("no markets")
    rules = {r.get("id"): r for r in _dicts((s.get("record") or {}).get("rules"))}
    sp = next((r.get("late") or {} for r in _dicts((s.get("record") or {}).get("ref")) if r.get("id") == "sp500"), {})
    out = {}
    for li in _dicts(s.get("lists")):
        late = (rules.get(li.get("id")) or {}).get("late") or {}
        won = (num(late.get("cagr")) or 0) > (num(sp.get("cagr")) or 0) and (num(late.get("t_sp")) or 0) >= 2
        got = [by[i] for i in li.get("ids") or [] if i in by and by[i].get("b")]
        out["wi_" + str(li.get("id"))] = {"calls": [row(r["b"], "buy", n + 1, None, r.get("n"), days=30, listed=True) for n, r in enumerate(got)], "hist": "edge" if won else "none"}
    return out


def read_themes(d):
    th = _dicts(d.get("themes"))
    if len(th) < 10:
        raise ValueError("no themes")
    th = sorted(th, key=lambda t: t.get("rank") or 999)[:5]
    out = {"theme_hot": {"calls": [row(t.get("line"), "buy", i + 1, t.get("heat"), t.get("name"), days=30) for i, t in enumerate(th)], "hist": d.get("verdict")}}
    for sid, key, n in (("theme_etf", "top_etfs", 25), ("theme_stk", "top_stocks", 40)):
        out[sid] = {"calls": [row(r.get("t"), "buy", i + 1, r.get("heat"), r.get("name"), days=30, listed=True) for i, r in enumerate(_dicts(d.get(key))[:n])], "hist": None}
    return out


def read_sell(d):
    rows = _dicts(d.get("rows"))
    if len(rows) < 100:
        raise ValueError("only %d rows" % len(rows))
    out = {}
    for sid, v in (("sell_now", "Sell"), ("sell_watch", "Watch")):
        out[sid] = {"calls": [row(r.get("t"), "sell", None, len(r.get("fire") or []), r.get("n"), r.get("px"), r.get("d0"), listed=True) for r in rows if r.get("v") == v], "hist": None}
    return out


def read_asset_picker(d):
    st, assets, edge = _dicts(d.get("stocks")), _dicts(d.get("assets")), d.get("edge") or {}
    if not st and not assets:
        raise ValueError("no lists")
    def v(k):
        b = (edge.get(k) or {}).get("backed")
        return None if b is None else ("edge" if b else "none")
    held = [a for a in assets if a.get("held_now")]
    return {"ap_stk": {"calls": [row(r.get("sym"), "buy", i + 1, r.get("score"), r.get("name"), days=365, listed=True) for i, r in enumerate(st[:40])], "hist": v("stocks")},
            "ap_ast": {"calls": [row(r.get("sym"), "buy", i + 1, r.get("score"), r.get("name"), days=30) for i, r in enumerate(held)], "hist": v("assets")}}


def read_regime_board(d):
    rows = _dicts(d.get("rows"))
    if not rows:
        raise ValueError("no rows")
    out = {}
    for g in ("assets", "sectors", "etfs", "stocks"):
        got = [r for r in rows if r.get("g") == g and r.get("hold") and num(r.get("score")) is not None]
        got.sort(key=lambda r: -num(r["score"]))
        out["rb_" + g] = {"calls": [row(r.get("s"), "buy", i + 1, r.get("score"), r.get("n"), days=int(round(30.4 * r["hold"]))) for i, r in enumerate(got[:5])],
                          "hist": {"tested": "edge", "weak": "weak edge", "none": "none"}.get(next((r.get("edge") for r in got), None))}
    return out


def read_books(d):
    pf = (d.get("today") or {}).get("portfolios")
    if not isinstance(pf, dict):
        raise ValueError("no portfolios")
    out = {}
    for m in ("bl_balanced", "bl_growth", "bl_cautious", "bl_score", "erc", "hrp"):
        p = pf.get(m) or {}
        w = {}
        for s, x in (p.get("w") or {}).items():
            k = instrument(s)
            if k and num(x):
                w[k] = round(w.get(k, 0) + num(x), 4)
        if w:
            out["pb_" + m] = {"weights": w, "hist": None}
    return out


def read_best(d):
    """The best trades page: its short list whatever the market says, and what its tested rule holds this month (the names picked at
    the last month end, or bills while the market regime reads risk off)."""
    if not isinstance(d.get("picks"), list):
        raise ValueError("no picks")
    out = {"best_trades": {"calls": [row(r.get("t"), "buy", r.get("rank"), r.get("reward_risk"), r.get("name"), r.get("px"), r.get("px_date"), r.get("stop"), days=30, listed=True)
                                     for r in _dicts(d["picks"])], "hist": None}}
    held = d.get("held") or {}
    if held.get("position") == "cash":
        out["best_rule"] = {"weights": {}, "text": "in Treasury bills: the market regime reads risk off", "hist": None}
    elif held.get("position") == "long":
        ks = [instrument(n[0]) for n in held.get("names") or [] if n]
        ks = [k for k in dict.fromkeys(ks) if k]
        if ks:
            out["best_rule"] = {"weights": {k: round(1.0 / len(ks), 4) for k in ks}, "text": "holding " + ", ".join(ks[:12]), "hist": None}
    return out


def read_portfolio(d):
    """The Portfolio engine's suggested mixes. What is not in a named holding sits in Treasury bills."""
    goals = d.get("goals")
    if not isinstance(goals, dict):
        raise ValueError("no goals")
    out = {}
    for i, g, w in (("pe_balanced", "balanced", None), ("pe_cautious", "cautious", None), ("pe_aggressive", "aggressive", None), ("pe_hedged", "balanced", "wider")):
        x = goals.get(g) or {}
        x = x.get("wider") if w else (x.get("w") or {}).get("steady")
        ws = {}
        for s, v in (x or {}).items():
            k = None if s == "BILL" else {"BTC": "BTC-USD", "ETH": "ETH-USD"}.get(s) or instrument(s, listed=True)
            if k and num(v):
                ws[k] = round(ws.get(k, 0) + num(v), 4)
        if ws:
            out[i] = {"weights": ws, "hist": None}
    return out


# a source here -> its tool on the proven tools page, whose own test gives the history verdict
TOOL_OF = {"dec_spy": "decide", "sec_buy": "dd_sectors", "sec_sell": "dd_sectors", "rv_risk": "rv_risk", "gate": "bm_gate", "lean_mkt": "bc_market",
           "strict_now": "bc_asset", "strict_fit": "bc_asset", "lean_buy": "bc_asset", "cs_buy": "score", "cs_sell": "score", "score_spx": "score",
           "vrp": "vrp", "liq": "netliq", "blead": "betalead", "cusum": "cusum", "credit": "credit", "vts": "vts", "hmm": "hmm", "opp": "finder",
           "theme_hot": "theme", "ap_stk": "ap_stk", "ap_ast": "ap_ast", "rb_assets": "rb_assets", "rb_sectors": "rb_sec", "rb_etfs": "rb_etfs",
           "rb_stocks": "rb_stk", "sell_now": "sell", "sell_watch": "sell", "pm_vmq": "vmq"}
TOOL_OF.update({"pm_" + m: "pm_" + m for m in STOCK_MODELS + ["com_val", "com_mom", "country", "sector", "gem"] if m != "vmq"})
TOOL_OF.update({s[0]: "builder" for s in SOURCES if s[0].startswith("pb_")})
TOOL_OF.update({s[0]: "folio" for s in SOURCES if s[0].startswith("pe_")})
WORD = {"cuts risk": "risk", "no edge": "none", "weak edge": "weak", "no tested reading": "untested"}


READERS = [(DEC, read_decisions), (RV, read_regime), (BUY, read_buy), (SCR, read_screener), (CS, read_combined), (PMS, read_pick_stocks),
           (PM, read_pick_models), (OF, read_opportunity), (TH, read_themes), (SS, read_sell), (AI, read_asset_picker), (RBP, read_regime_board),
           (PB, read_books), (BT, read_best), (PE, read_portfolio), (WI, read_ways)]


def collect(docs, written, now=None):
    """{source id: reading} for every source; status: read / empty / missing / stale / unreadable."""
    now = now or datetime.now(timezone.utc)
    out, extra = {}, {}
    ids_of = {}
    for s in SOURCES:
        ids_of.setdefault(s[5], []).append(s[0])
    for key, fn in READERS:
        d, w = docs.get(key), written.get(key)
        ids = ids_of.get(key, [])
        base = {"doc": key, "written": w.isoformat() if hasattr(w, "isoformat") else w, "generated_at": (d or {}).get("generated_at"), "as_of": (d or {}).get("as_of")}
        if not isinstance(d, dict):
            for i in ids:
                out[i] = dict(base, status="missing")
            continue
        if hasattr(w, "timestamp") and (now - w).total_seconds() > STALE_HOURS * 3600:
            for i in ids:
                out[i] = dict(base, status="stale")
            continue
        try:
            got = fn(d)
        except Exception as e:  # noqa: BLE001 - one unreadable document never stops the others
            for i in ids:
                out[i] = dict(base, status="unreadable", error=str(e)[:120])
            continue
        for i in ids:
            r = got.get(i)
            if r is None or r.get("missing"):
                out[i] = dict(base, status="missing", text=(r or {}).get("text"))
                continue
            r = dict(base, **r)
            if "calls" in r:
                r["calls"], r["no_price"] = dedupe(r["calls"])
                r["status"] = "read" if r["calls"] else "empty"
            else:
                r["status"] = "read" if (r.get("weights") or r.get("axes") or r.get("expo") is not None) else "empty"
            out[i] = r
        for k, v in got.items():
            if k.startswith("_"):
                extra[k] = v
    for i, v in (extra.get("_verdicts") or {}).items():
        if i in out:
            out[i]["hist"] = v
    tools = {t.get("id"): t for t in _dicts((docs.get(TV) or {}).get("tools"))}
    for i, r in out.items():
        t = tools.get(TOOL_OF.get(i))
        if t and t.get("verdict"):
            r["hist"], r["hist_note"] = t["verdict"], t.get("record")
        elif r.get("hist"):
            r["hist"] = WORD.get(r["hist"], r["hist"])
    return out, extra.get("_conclusion")
