"""dd_context -- today's reading of every engine that speaks to a topic but keeps no monthly history the desk can test
(or abstains from calls by its own contract). Each row: the engine's own words, the way it leans on each topic, its page,
when it was written, whether it abstains by design and the engine's own published verdict where it has one. These rows are
graded and shown beside the tested readings and carry no weight in the call. Pure Python, no I/O."""
import math

# the documents read for context (the regime verdict's own context engines arrive inside its document)
KEYS = ["data/flow-dates.json", "data/quant-tools.json", "data/regime-map.json", "data/systematic-flows.json", "data/dollar-desk.json",
        "data/pick-models.json", "data/regime-board.json", "data/asset-picker.json", "data/risk-reward.json",
        "data/sell-signals.json", "data/crypto-etf-flows.json", "data/crypto-exchange-flows.json", "data/crypto-funding.json",
        "data/crypto-dvol.json", "data/crypto-options.json", "data/crypto-liquidity.json", "data/crypto-miners.json",
        "data/crypto-positioning.json", "data/crypto-pressure.json", "data/crypto-basis.json", "data/crypto-cycle-risk.json",
        "data/crypto-confluence.json", "data/alts-vs-btc.json", "data/crypto-venues.json", "data/commodity-curves.json", "data/vol-desk.json", "data/vol-radar.json",
        "data/vvix-vov-regime.json", "data/breadth-thrust.json", "data/breadth-divergence.json", "data/revision-breadth.json",
        "data/macro-surprise.json", "data/nowcast-desk.json", "data/fx-decomposition.json", "data/carry-trade.json",
        "data/stock-bond-corr.json", "data/equity-risk-premium.json", "data/leaders.json", "data/momentum-scanner.json",
        "data/industry-cycle.json", "data/sector-emergence.json", "data/global-markets.json", "data/buyback-yield-ranking.json", "data/credit-equity-divergence.json",
        "data/dxy-equity-divergence.json", "data/ndx-spx-spread.json", "data/cta-trend-exhaust.json", "data/cot-extremes.json",
        "data/fortress.json", "data/combined-score.json", "data/earnings-growth.json", "data/beta-leaders.json",
        "data/yield-curve.json", "data/fedwatch.json", "data/bond-vol.json", "data/global-recession.json",
        "data/credit-composite.json", "data/credit-stress.json", "data/global-liquidity.json", "data/liquidity-inflection.json",
        "data/liquidity-pulse.json", "data/dollar-radar.json", "data/gold-equity-rotation.json", "data/aaii-sentiment.json",
        "data/retail-sentiment.json", "data/macro-nowcast.json", "data/cycle-clock.json", "data/risk-regime.json",
        "data/sector-rotation.json", "data/sector-tilt.json", "data/polygon-fx-regime.json", "data/vol-surface.json",
        "data/crisis-composite.json", "data/bond-desk.json", "data/global-flow-desk.json", "data/eia-energy.json",
        "data/factor-regime.json", "data/brain-check.json", "data/watch-barometers.json"]

# his TradingView watchlists read as barometers (scripts/watch_barometers, 2026-12-26): only the lists whose record held in two separate
# periods speak here, each with that record; what they came before -> desk topic, and whether more of it is good for the topic
WATCH_TOPIC = {"spx": ("spy", 1), "fall": ("spy", -1), "world": ("efa", 1), "em": ("eem", 1), "btc": ("btc", 1), "gold": ("gold", 1), "oil": ("oil", 1),
               "copper": ("copper", 1), "dxy": ("dollar", 1), "eur": ("dollar", -1), "us10y": ("rates", 1), "us2y": ("rates", 1), "credit": ("credit", -1),
               "cpi": ("inflation", 1), "housing": ("growth", 1), "rec": ("growth", 1), "recession": ("growth", -1)}

# brain check (justhodl-brain-check 2.0.0): the topic names of its by_topic block -> desk topic. Khalid's own notes are never
# read here; only the derived fields the brain check publishes (idea in plain words, verdict, dir, target, on_now, strength,
# events, p_shift). Added 2026-12-21 on his ask that his brain notes feed his engines, Final decisions included.
BRAIN_TOPIC = {"US stocks": "spy", "Nasdaq 100": "qqq", "Developed ex-US stocks": "efa", "Emerging market stocks": "eem",
               "Long Treasuries": "bonds", "Gold": "gold", "Oil": "oil", "Copper": "copper", "Bitcoin": "btc", "Growth": "growth",
               "Credit": "credit", "Rates": "rates", "Dollar": "dollar"}
# a rule's dir is the way its target moves; these targets move against their topic (recession odds and unemployment against
# growth, high-yield spreads against easing credit, the euro against the dollar, S&P 500 minus EEM against emerging stocks)
BRAIN_INVERSE = ("rec12", "rec18", "unrate", "hy", "eur", "spx_vs_eem")


def brain_lean(target, d):
    """+1 / -1 / 0: which way a brain rule points for its desk topic."""
    try:
        d = int(d)
    except (TypeError, ValueError):
        return 0
    t = str(target or "")
    return -d if any(t == x or t.startswith(x + "_") for x in BRAIN_INVERSE) else d

# market symbol in other engines -> desk topic
SYM_TOPIC = {"SPY": "spy", "^GSPC": "spy", "SPX": "spy", "ES": "spy", "QQQ": "qqq", "^NDX": "qqq", "NDX": "qqq", "NQ": "qqq",
             "EFA": "efa", "VEA": "efa", "EEM": "eem", "VWO": "eem", "TLT": "bonds", "UST30Y": "bonds", "US": "bonds", "ZB": "bonds",
             "GLD": "gold", "GCUSD": "gold", "GC": "gold", "XAUUSD": "gold", "USO": "oil", "CLUSD": "oil", "CL": "oil", "WTI": "oil",
             "CPER": "copper", "HGUSD": "copper", "HG": "copper", "BTC": "btc", "BTCUSD": "btc", "IBIT": "btc", "BITO": "btc",
             "UUP": "dollar", "DX-Y.NYB": "dollar", "DX": "dollar", "DXY": "dollar", "HYG": "credit", "TY": "rates", "UST10Y": "rates"}

ABSTAIN = [("data/yield-curve.json", "Yield curve desk", "/yield-curve.html", "rates"),
           ("data/fedwatch.json", "FedWatch (rate path)", "/fedwatch.html", "rates"),
           ("data/bond-vol.json", "Bond volatility (MOVE)", "/bond-vol.html", "bonds"),
           ("data/bond-desk.json", "Bond desk", "/bonds.html", "bonds"),
           ("data/global-recession.json", "Global recession", "/global-recession.html", "growth"),
           ("data/macro-nowcast.json", "Macro nowcast", "/macro-nowcast.html", "growth"),
           ("data/cycle-clock.json", "Cycle clock", "/cycle-clock.html", "growth"),
           ("data/credit-composite.json", "Credit composite", "/credit-stress.html", "credit"),
           ("data/credit-stress.json", "Credit stress", "/credit-stress.html", "credit"),
           ("data/global-liquidity.json", "Global liquidity", "/global-liquidity.html", "liquidity"),
           ("data/liquidity-inflection.json", "Liquidity inflection", "/liquidity-inflection.html", "liquidity"),
           ("data/liquidity-pulse.json", "Liquidity pulse", "/liquidity.html", "liquidity"),
           ("data/dollar-radar.json", "Dollar radar", "/dollar-radar.html", "dollar"),
           ("data/polygon-fx-regime.json", "FX risk-on / risk-off", "/fx.html", "dollar"),
           ("data/gold-equity-rotation.json", "Gold vs stocks rotation", "/gold-equity-rotation.html", "gold"),
           ("data/crypto-cycle-risk.json", "Crypto cycle risk", "/crypto/index.html", "btc"),
           ("data/aaii-sentiment.json", "AAII investor survey", "/sentiment.html", "spy"),
           ("data/retail-sentiment.json", "Retail attention", "/sentiment.html", "spy"),
           ("data/risk-regime.json", "Risk regime", "/risk-regime.html", "risk"),
           ("data/crisis-composite.json", "Crisis composite (DEFCON)", "/crisis.html", "risk"),
           ("data/vol-surface.json", "Volatility surface", "/vol-surface.html", "risk"),
           ("data/sector-rotation.json", "Sector rotation", "/sector-rotation.html", "sectors"),
           ("data/sector-tilt.json", "Sector tilt", "/sector-rotation.html", "sectors"),
           ("data/global-flow-desk.json", "Money flow desk", "/global-flow-desk.html", "risk")]


def _g(d, *path):
    for p in path:
        if isinstance(d, dict):
            d = d.get(p)
        elif isinstance(d, list) and isinstance(p, int) and -len(d) <= p < len(d):
            d = d[p]
        else:
            return None
    return d


def _num(x):
    return x if isinstance(x, (int, float)) and not isinstance(x, bool) and math.isfinite(x) else None


def _f(x, k=1, pct=False):
    x = _num(x)
    if x is None:
        return "-"
    return ("%+." + str(k) + "f%%") % x if pct else ("%." + str(k) + "f") % x


def _lean_word(text, ups, downs):
    t = str(text or "").upper()
    if any(w in t for w in downs):
        return "down"
    if any(w in t for w in ups):
        return "up"
    return "flat"


def rows(docs):
    """[{engine, page, read, lean: {topic: up/down/flat}, as_of, doc, abstains, own}] for every engine that answered."""
    docs = {k: v for k, v in (docs or {}).items() if isinstance(v, dict)}
    out = []

    def add(doc, engine, page, read, lean, as_of=None, abstains=False, own=None):
        if not read or not lean:
            return
        d = docs.get(doc) or {}
        out.append({"engine": engine, "page": page, "read": str(read)[:200], "lean": lean, "doc": doc,
                    "as_of": str(as_of or d.get("as_of") or d.get("generated_at") or d.get("generated") or "")[:19],
                    "abstains": bool(abstains), "own": own})

    def safe(fn):
        try:
            fn()
        except Exception:  # noqa: BLE001
            pass

    # --- quant tools board: Kalman trend, momentum and CUSUM per market (the engine's own record: cuts risk)
    def qt():
        d = docs.get("data/quant-tools.json") or {}
        rec = d.get("record") or {}
        for r in d.get("board") or []:
            t = SYM_TOPIC.get(r.get("id"))
            if not t or r.get("id") in ("UST10Y",):
                continue
            k, mo, cu = r.get("kalman") or {}, r.get("momentum") or {}, r.get("cusum") or {}
            votes = (1 if k.get("up") else -1) + (1 if (mo.get("signal") or 0) > 0 else -1) + (-1 if (cu.get("state") or 0) < 0 else 0)
            lean = "up" if votes >= 2 else ("down" if votes <= -2 else "flat")
            read = "%s: Kalman trend %s for %s days, 12-1 momentum %s, GARCH volatility %s%% (%sth pct)%s" % (
                r.get("n"), "up" if k.get("up") else "down", k.get("days"), "on" if (mo.get("signal") or 0) > 0 else "off",
                _f((_g(r, "garch", "vol_21d") or 0) * 100, 0), _f(_g(r, "garch", "pct"), 0),
                ", CUSUM break down since %s" % cu.get("since") if (cu.get("state") or 0) < 0 else "")
            add("data/quant-tools.json", "Quant tools (%s)" % r.get("n"), "/quant-tools.html", read, {t: lean}, r.get("d") or d.get("as_of"),
                own={"verdict": "cuts risk", "text": "Kalman trend and 12-1 momentum cut risk in the quant tools' test (rules 1996-2010, checked 2011 on)"
                     if _g(rec, "kalman", "verdict") == "risk" else "quant tools record"})
    safe(qt)

    # --- his watchlists as barometers: one row per topic and list, the S&P 500 change before its fall odds
    def lists():
        d = docs.get("data/watch-barometers.json") or {}
        seen = set()
        for s in d.get("signals") or []:
            t, good = WATCH_TOPIC.get(s.get("on"), (None, 0))
            if not t or (s.get("id"), t) in seen:
                continue
            seen.add((s.get("id"), t))
            lean = {1: "up", -1: "down"}.get((s.get("lean") or 0) * good, "flat")
            what = {"fall": "10%+ falls within 26 weeks"}.get(s["on"], "the next %s weeks" % s.get("h"))
            pct = s["on"] == "fall"
            val = (lambda x: "-" if _num(x) is None else "%.0f%%" % (100 * x) if pct else "%+.2f points" % x if s["on"] in ("us10y", "us2y", "credit", "cpi") else "%+.1f%%" % (100 * (math.exp(x) - 1)))
            add("data/watch-barometers.json", "Watchlist: %s" % s.get("n"), s.get("page") or "/barometers.html",
                "Your list %s reads %s of 100. From there %s came to %s since %s, against %s usually" % (s.get("n"), _f(s.get("v"), 0), what, val(s.get("after")), s.get("since"), val(s.get("usual"))),
                {t: lean}, d.get("day"), own={"verdict": "edge", "text": "held in both test periods (t %s before %s, %s since), false hits held to one in ten" % (_f(_g(s, "t", 0)), s.get("since"), _f(_g(s, "t", 1)))})
    safe(lists)

    def rmap():
        d = docs.get("data/regime-map.json") or {}
        seen = set()
        for r in (d.get("ranked") or []) + (d.get("destroyed") or []) + (d.get("booming") or []):
            t = SYM_TOPIC.get(r.get("ticker"))
            if not t or t in seen:
                continue
            seen.add(t)
            ro = _num(r.get("risk_on"))
            lean = "up" if (ro or 0) >= 25 else ("down" if (ro or 0) <= -25 else "flat")
            add("data/regime-map.json", "Risk map (%s)" % r.get("name"), "/regime-map.html",
                "%s %s, risk-on score %s, %s over 3 months" % (r.get("name"), str(r.get("state") or "").lower(), _f(ro, 0), _f(r.get("r3m"), 1, True)),
                {t: lean}, r.get("as_of"))
    safe(rmap)

    def cta():
        d = docs.get("data/systematic-flows.json") or {}
        for r in _g(d, "cta", "markets") or []:
            t = SYM_TOPIC.get(r.get("id"))
            if not t:
                continue
            pos = _num(r.get("pos"))
            lean = "up" if (pos or 0) >= 20 else ("down" if (pos or 0) <= -20 else "flat")
            add("data/systematic-flows.json", "Trend funds' positioning (%s)" % r.get("name"), "/systematic-flows.html",
                "Model trend-fund position in %s %s%% of full (was %s%% a month ago), %s" % (r.get("name"), _f(pos, 0), _f(r.get("pos_1m"), 0), r.get("state")),
                {t: lean}, r.get("date"))
    safe(cta)

    def month_end():
        """funds that go back to their stock and bond mix: a lean only in a month's last five sessions, and only after a wide gap"""
        d = docs.get("data/flow-dates.json") or {}
        r = _g(d, "now", "reading") or {}
        left, day = _num(r.get("sessions_left")), str(r.get("date") or "")
        if not r.get("final") or not left or left > 5 or r.get("side") not in ("lagged", "middle", "led"):
            return
        up = {"lagged": "up", "middle": "flat", "led": "down"}[r["side"]]
        add("data/flow-dates.json", "Month-end trade back between stocks and bonds", "/flow-dates.html",
            "Stocks %+.1f points against Treasuries this month, read for %s: %s" % (_num(r.get("gap")) or 0, day, {"up": "funds likely buy stocks", "flat": "too little for a push", "down": "funds likely sell stocks"}[up]),
            {"spy": up, "bonds": {"up": "down", "down": "up"}.get(up, "flat")}, r.get("read_on"),
            own={"verdict": "edge", "text": "held after costs since 2011 in the quarter-end engine's own test; it is a matter of days, not months"})
    safe(month_end)

    def dollar():
        d = docs.get("data/dollar-desk.json") or {}
        dx = _g(d, "dollar", "dxy") or {}
        st = str(dx.get("state") or "")
        if st:
            add("data/dollar-desk.json", "Dollar desk (DXY)", "/dollar-indexes.html", "Dollar index %s, %s (%s over 3 months)" % (
                _f(dx.get("last"), 1), st.lower(), _f(_g(dx, "chg", "3M"), 1, True)),
                {"dollar": "up" if st in ("PUMPING", "RISING") else ("down" if st in ("DUMPING", "FALLING") else "flat")}, dx.get("date"))
        gd = _g(d, "gold", "spot") or {}
        st = str(gd.get("state") or "")
        if st:
            add("data/dollar-desk.json", "Dollar desk (gold)", "/dollar-indexes.html", "Gold $%s, %s (%s over 3 months, %s from its high)" % (
                _f(gd.get("last"), 0), st.lower(), _f(_g(gd, "chg", "3M"), 1, True), _f(gd.get("from_high"), 1, True)),
                {"gold": "up" if st in ("PUMPING", "RISING") else ("down" if st in ("DUMPING", "FALLING") else "flat")}, gd.get("date"))
    safe(dollar)

    def picks():
        d = docs.get("data/pick-models.json") or {}
        for r in d.get("bond") or []:
            if r.get("k") == "US":
                sc = _num(r.get("score"))
                add("data/pick-models.json", "Picking models (US bonds: carry, value, momentum)", "/pick-models.html",
                    "US 10-year bonds score %s/100 among 20 countries' bonds" % _f(sc, 0),
                    {"bonds": "up" if (sc or 50) >= 67 else ("down" if (sc or 50) <= 33 else "flat")}, r.get("as_of"),
                    own={"verdict": "edge", "text": "bond carry, value and momentum blend held up after 2010 in the picking models' test"})
        for r in d.get("country") or []:
            if r.get("k") == "^GSPC":
                sc = _num(r.get("score"))
                add("data/pick-models.json", "Picking models (US among countries)", "/pick-models.html",
                    "United States ranks %s/100 among stock markets on value and momentum" % _f(sc, 0),
                    {"spy": "up" if (sc or 50) >= 67 else ("down" if (sc or 50) <= 33 else "flat")}, d.get("as_of"),
                    own={"verdict": "no edge", "text": "country value and momentum had no tested edge"})
        for r in d.get("commodity") or []:
            t = SYM_TOPIC.get(r.get("k"))
            if t in ("oil", "gold", "copper"):
                mo = _num(_g(r, "sig", "mom"))
                add("data/pick-models.json", "Picking models (%s)" % r.get("name"), "/pick-models.html",
                    "%s 12-month return %s, momentum signal %s" % (r.get("name"), _f((_num(r.get("r12")) or 0) * 100, 1, True), _f(mo, 2)),
                    {t: "up" if (mo or 0) > 0.1 else ("down" if (mo or 0) < -0.1 else "flat")}, d.get("as_of"),
                    own={"verdict": "no edge", "text": "commodity momentum had no tested edge; commodity value cut risk"})
        gem = d.get("gem") or {}
        if gem.get("hold"):
            h = gem["hold"]
            lean = {"spy": "up" if h == "us" else "flat", "efa": "up" if h == "intl" else "flat"}
            if h == "bonds":
                lean = {"spy": "down", "bonds": "up"}
            add("data/pick-models.json", "Dual momentum (US / international / bonds)", "/pick-models.html",
                "Dual momentum holds %s (US %s, international %s, bills %s over 12 months)" % (
                    {"us": "US stocks", "intl": "international stocks", "bonds": "bonds"}.get(h, h), _f((_num(gem.get("us_12m")) or 0) * 100, 1, True),
                    _f((_num(gem.get("intl_12m")) or 0) * 100, 1, True), _f((_num(gem.get("bills_12m")) or 0) * 100, 1, True)), lean, d.get("as_of"),
                own={"verdict": "no edge", "text": "dual momentum had no tested edge in the picking models' test"})
    safe(picks)

    def rboard():
        d = docs.get("data/regime-board.json") or {}
        lvl = _g(d, "edge", "assets", "level")
        own = {"verdict": "edge" if lvl == "tested" else ("weak edge" if lvl == "weak" else "no edge"),
               "text": (_g(d, "edge", "assets", "words") or "")[:160]}
        for r in _g(d, "tables", "assets") or []:
            t = SYM_TOPIC.get(r.get("s"))
            if not t:
                continue
            sc = _num(r.get("score"))
            lean = "down" if r.get("avoid") else ("up" if (sc or 0) > 0.05 else ("down" if (sc or 0) < -0.05 else "flat"))
            add("data/regime-board.json", "Regime board (%s)" % r.get("n"), "/regime-board.html",
                "%s in today's regime: score %s%s" % (r.get("n"), _f(sc, 2), ", avoid" if r.get("avoid") else ""), {t: lean}, d.get("as_of"), own=own)
    safe(rboard)

    def picker():
        d = docs.get("data/asset-picker.json") or {}
        for r in _g(d, "assets", "board") or []:
            t = SYM_TOPIC.get(r.get("sym"))
            if not t:
                continue
            e = _num(r.get("exp_12m"))
            add("data/asset-picker.json", "Asset picker (%s)" % r.get("name"), "/asset-picker.html",
                "%s: expected %s over 12 months in this regime, trend %s, win rate %s%%" % (
                    r.get("name"), _f((e or 0) * 100, 1, True), "up" if r.get("trend_up") else "down", _f((_num(r.get("win")) or 0) * 100, 0)),
                {t: "up" if (e or 0) > 0.06 and r.get("trend_up") else ("down" if (e or 0) < 0 or not r.get("trend_up") else "flat")},
                d.get("as_of"), own={"verdict": "no edge", "text": "the asset picker's trend rule did not beat holding all asset classes after 2011"})
    safe(picker)

    def crypto():
        def lean_of(text, ups, downs, study=None):
            """study: the engine's own event study; a sign its own test found inverted (or unproven) is shown and leans no way."""
            return {"btc": "flat" if "INVERT" in str(study or "").upper() else _lean_word(text, ups, downs)}
        d = docs.get("data/crypto-etf-flows.json") or {}
        if d.get("interpretation"):
            add("data/crypto-etf-flows.json", "Bitcoin fund flows", "/crypto/index.html", d["interpretation"],
                lean_of(d["interpretation"], ("INFLOW",), ("OUTFLOW",)))
        d = docs.get("data/crypto-exchange-flows.json") or {}
        if d.get("interpretation"):
            add("data/crypto-exchange-flows.json", "Bitcoin exchange flows", "/crypto/index.html", d["interpretation"],
                lean_of(d.get("regime"), ("ACCUMULATION",), ("DISTRIBUTION",), _g(d, "btc", "event_study", "verdict")))
        d = docs.get("data/crypto-funding.json") or {}
        if d.get("composite_signal"):
            add("data/crypto-funding.json", "Crypto funding rates", "/crypto/index.html", d["composite_signal"],
                lean_of(d.get("composite_regime"), ("SHORT_SQUEEZE", "SHORTS_CROWDED"), ("LONGS_CROWDED", "OVERHEATED")))
        d = docs.get("data/crypto-dvol.json") or {}
        if d.get("interpretation"):
            add("data/crypto-dvol.json", "Crypto implied volatility", "/crypto/index.html", d["interpretation"],
                lean_of(d.get("crypto_vol_regime"), ("LOW", "CALM"), ("ELEVATED", "EXTREME", "HIGH")))
        d = docs.get("data/crypto-options.json") or {}
        if d.get("interpretation"):
            add("data/crypto-options.json", "Crypto options positioning", "/crypto/index.html", d["interpretation"],
                lean_of(d["interpretation"], ("CALLS BID",), ("PUTS BID", "BEARISH")))
        d = docs.get("data/crypto-liquidity.json") or {}
        if d.get("regime"):
            add("data/crypto-liquidity.json", "Crypto liquidity (stablecoins)", "/crypto/index.html",
                "%s, liquidity score %s" % (d["regime"], _f(d.get("liquidity_score"), 0)), {"btc": "flat"} if d.get("forecast_supported") is False
                else lean_of(d["regime"], ("DRY-POWDER", "LOADED"), ("DRAINED", "TIGHT")))
        d = docs.get("data/crypto-miners.json") or {}
        if d.get("interpretation"):
            add("data/crypto-miners.json", "Bitcoin miners (hash ribbons, Puell)", "/crypto/index.html", d["interpretation"],
                lean_of(d["interpretation"], ("UNDERVALUED", "RECOVERY", "BUY"), ("OVERVALUED",), _g(d, "event_study", "hash_ribbon", "verdict")))
        d = docs.get("data/crypto-positioning.json") or {}
        if d.get("interpretation"):
            add("data/crypto-positioning.json", "Crypto leverage", "/crypto/index.html", d["interpretation"],
                lean_of(d["interpretation"], ("SHORTS CROWDED",), ("LONGS CROWDED", "OVERLEVERED")))
        d = docs.get("data/crypto-pressure.json") or {}
        if d.get("read"):
            add("data/crypto-pressure.json", "Crypto buying and selling pressure", "/crypto/index.html", d["read"],
                {"btc": "down" if "Bitcoin: net sold" in d["read"] else ("up" if "Bitcoin: net bought" in d["read"] else "flat")}, d.get("as_of"))
        d = docs.get("data/crypto-basis.json") or {}
        if d.get("interpretation"):
            add("data/crypto-basis.json", "Bitcoin futures basis", "/crypto/index.html", d["interpretation"],
                lean_of(d.get("regime"), ("STEEP CONTANGO",), ("BACKWARDATION",)))
        d = docs.get("data/crypto-confluence.json") or {}
        c = d.get("counts") or {}
        if c:
            add("data/crypto-confluence.json", "Crypto confluence", "/crypto/index.html",
                "%s coins with any bullish signal, %s with several, %s bearish" % (c.get("bullish_any"), c.get("bullish_multi"), c.get("bearish_any")),
                {"btc": "up" if (c.get("bullish_multi") or 0) >= 3 else "flat"})
        d = docs.get("data/alts-vs-btc.json") or {}                 # 2026-12-22: shown, leans no way: its effect on bitcoin is not tested
        if d.get("read"):
            add("data/alts-vs-btc.json", "Altcoins against bitcoin (breadth)", "/alts-vs-btc.html", d["read"], {"btc": "flat"}, d.get("as_of"))
        d = docs.get("data/crypto-venues.json") or {}
        t = d.get("totals") or {}
        if t.get("oi"):
            add("data/crypto-venues.json", "Crypto futures across eleven exchanges", "/alts-vs-btc.html#s-venues",
                "$%s billion of futures open, funding %s a year" % (_f(t["oi"] / 1e9, 0), _f(t.get("fund"), 1, True)), {"btc": "flat"}, d.get("as_of"))
    safe(crypto)

    def macro():
        d = docs.get("data/commodity-curves.json") or {}
        if d.get("composite_regime"):
            cr = str(d["composite_regime"])
            lean = "down" if "COOLING" in cr or "DEFLAT" in cr else ("up" if "HEATING" in cr or "INFLATION" in cr else "flat")
            add("data/commodity-curves.json", "Commodity curves", "/commodity-monitor.html", d.get("composite_signal") or cr,
                {"inflation": lean, "oil": lean})
        d = docs.get("data/macro-surprise.json") or {}
        if d.get("regime"):
            rg = str(d["regime"])
            add("data/macro-surprise.json", "Economic surprises", "/macro-surprise.html", "%s (growth z %s, inflation z %s)" % (
                rg.replace("_", " ").lower(), _f(d.get("growth_z"), 2), _f(d.get("inflation_z"), 2)),
                {"growth": "up" if (_num(d.get("growth_z")) or 0) > 0.5 else ("down" if (_num(d.get("growth_z")) or 0) < -0.5 else "flat"),
                 "inflation": "up" if (_num(d.get("inflation_z")) or 0) > 0.5 else ("down" if (_num(d.get("inflation_z")) or 0) < -0.5 else "flat")})
        d = docs.get("data/revision-breadth.json") or {}
        if d.get("regime"):
            rg = str(d["regime"])
            lean = "down" if "CONTRACT" in rg else ("up" if "EXPAN" in rg else "flat")
            add("data/revision-breadth.json", "Estimate revision breadth", "/earnings-growth.html", "%s, %s%% of revisions positive" % (
                rg.lower(), _f(d.get("breadth_pct_positive"), 0)), {"growth": lean, "spy": lean})
        d = docs.get("data/nowcast-desk.json") or {}
        g = d.get("gdp_nowcast") or {}
        if _num(g.get("value")) is not None:
            add("data/nowcast-desk.json", "GDP nowcast (Atlanta Fed)", "/nowcast-desk.html", "Real GDP nowcast %s%% (annualised), %s from the last reading, %s" % (
                _f(g.get("value"), 2), _f(g.get("chg"), 2), str(g.get("signal") or "").lower()),
                {"growth": "up" if (_num(g.get("chg")) or 0) > 0.5 else ("down" if (_num(g.get("chg")) or 0) < -0.5 else "flat")}, g.get("asof"))
        sc = _g(d, "underlying_inflation", "sticky_cpi") or {}
        if _num(sc.get("value")) is not None:
            add("data/nowcast-desk.json", "Sticky-price CPI (Atlanta Fed)", "/nowcast-desk.html", "Sticky-price CPI %s%% annualised, %s on the month" % (
                _f(sc.get("value"), 2), _f(sc.get("chg"), 2)),
                {"inflation": "up" if (_num(sc.get("chg")) or 0) > 0.1 else ("down" if (_num(sc.get("chg")) or 0) < -0.1 else "flat")}, sc.get("asof"))
        d = docs.get("data/fx-decomposition.json") or {}
        if d.get("usd_state"):
            us = str(d["usd_state"])
            add("data/fx-decomposition.json", "Dollar decomposition", "/fx.html", "%s, %s" % (us.replace("_", " ").lower(), str(d.get("carry_environment") or "").replace("_", " ").lower()),
                {"dollar": "up" if "STRONG" in us or "STRENG" in us or "FIRM" in us or "BULL" in us else ("down" if "WEAK" in us or "SOFT" in us or "BEAR" in us else "flat")})
        d = docs.get("data/carry-trade.json") or {}
        now = d.get("now") or {}
        if now.get("level"):
            lv = str(now["level"])
            add("data/carry-trade.json", "Carry trade unwind gauge", "/carry-trade.html", "Unwind gauge %s (%s, warning at %s), carry liquidity %s" % (
                _f(now.get("gauge"), 0), lv.lower(), now.get("threshold"), str(now.get("liquidity_state") or "").lower()),
                {"risk": "down" if now.get("warning") else ("flat" if lv in ("ELEVATED", "HIGH") else "up"),
                 "liquidity": "down" if (_num(now.get("liquidity_1m")) or 0) < -10 else "flat"}, now.get("date"))
        d = docs.get("data/stock-bond-corr.json") or {}
        if d.get("regime"):
            add("data/stock-bond-corr.json", "Stock-bond correlation", "/bonds.html", "%s, 63-day correlation %s (bonds %s hedge stocks)" % (
                str(d["regime"]).lower(), _f(d.get("current_63d_corr"), 2), "do not" if (_num(d.get("current_63d_corr")) or 0) > 0.2 else "still"),
                {"bonds": "flat"})
        d = docs.get("data/equity-risk-premium.json") or {}
        us = d.get("us") or {}
        if _num(us.get("premium_pct")) is not None:
            p = us["premium_pct"]
            add("data/equity-risk-premium.json", "Equity risk premium (Damodaran)", "/cost-of-capital.html",
                "Implied equity risk premium %s%% over the 10-year bond (%s%%), expected return %s%%" % (_f(p, 2), _f(us.get("tbond_pct"), 2), _f(us.get("expected_return_pct"), 2)),
                {"spy": "up" if p >= 5.5 else ("down" if p <= 3.5 else "flat")}, us.get("as_of"))
        d = docs.get("data/factor-regime.json") or {}
        if d.get("risk_appetite_read"):
            rd = str(d["risk_appetite_read"])
            add("data/factor-regime.json", "Factor regime (style leadership)", "/factor-regime.html", "Risk appetite from styles: %s (%s)" % (rd.lower(), _f(d.get("risk_appetite_score"), 2)),
                {"risk": "up" if "ON" in rd or "STRONG" in rd else ("down" if "OFF" in rd or "WEAK" in rd else "flat")})
        d = docs.get("data/eia-energy.json") or {}
        om = d.get("oil_markets") or {}
        if isinstance(om, dict) and om:
            got = [(str(v.get("name") or k)[:40], v["data"]) for k, v in om.items() if isinstance(v, dict) and isinstance(v.get("data"), dict)]
            parts = ["%s %s, %s on a year (%s)" % (n, _f(x.get("value"), 2), _f(x.get("yoy"), 1, True), x.get("period")) for n, x in got
                     if _num(x.get("value")) is not None][:2]
            if parts:
                add("data/eia-energy.json", "EIA energy data", "/eia.html", "; ".join(parts), {"oil": "flat"})
    safe(macro)

    def vol():
        d = docs.get("data/vol-desk.json") or {}
        n = d.get("now") or {}
        if _num(n.get("vix")) is not None:
            vp = _num(n.get("vix_pct")) or 50
            add("data/vol-desk.json", "Volatility desk (VIX)", "/vol-desk.html", "VIX %s (%sth pct), curve %s, SKEW %s (%sth pct)" % (
                _f(n.get("vix"), 1), _f(vp, 0), str(n.get("term") or "").lower(), _f(n.get("skew"), 0), _f(n.get("skew_pct"), 0)),
                {"risk": "down" if vp >= 80 or n.get("term") == "BACKWARDATION" else ("up" if vp <= 35 else "flat"),
                 "spy": "down" if n.get("term") == "BACKWARDATION" else "flat"}, n.get("date"))
        d = docs.get("data/vol-radar.json") or {}
        if d.get("posture"):
            ps = str(d["posture"])
            add("data/vol-radar.json", "Volatility radar", "/vol-radar.html", d.get("headline") or ps,
                {"risk": "down" if ps in ("SPIKE_RISK", "STRESSED", "ALERT") else ("up" if ps in ("CALM",) else "flat")})
        d = docs.get("data/vvix-vov-regime.json") or {}
        if d.get("state"):
            st = str(d["state"])
            add("data/vvix-vov-regime.json", "Volatility of volatility (VVIX)", "/vol-desk.html", st.replace("_", " ").lower(),
                {"risk": "down" if "BUILDING" in st or "SPIKE" in st else "flat"})
    safe(vol)

    def equities():
        for key, name, page, topic, ups, downs in (
                ("data/breadth-thrust.json", "Breadth thrust", "/breadth.html", "spy", ("TRIGGERED", "THRUST"), ("BREAKDOWN",)),
                ("data/breadth-divergence.json", "Breadth divergence", "/breadth.html", "spy", ("BULLISH",), ("BEARISH", "DIVERGENCE_TOP")),
                ("data/cta-trend-exhaust.json", "Trend exhaustion (CTA)", "/systematic-flows.html", "spy", ("BULLISH",), ("EXHAUST", "BEARISH")),
                ("data/ndx-spx-spread.json", "Nasdaq vs S&P 500 spread", "/leaders.html", "qqq", ("BULLISH", "LEADING"), ("BEARISH", "LAGGING")),
                ("data/credit-equity-divergence.json", "Credit vs stocks divergence", "/credit-before-equity.html", "credit", ("BULLISH",), ("BEARISH", "WARNING")),
                ("data/dxy-equity-divergence.json", "Dollar vs stocks divergence", "/dollar-indexes.html", "dollar", ("BULLISH",), ("BEARISH",)),
                ("data/buyback-yield-ranking.json", "Buyback yield", "/share-flows-desk.html", "spy", ("RICH",), ("POOR", "THIN"))):
            d = docs.get(key) or {}
            st = d.get("state")
            if st:
                add(key, name, page, "%s, signal strength %s" % (str(st).replace("_", " ").lower(), _f(d.get("signal_strength"), 2)),
                    {topic: _lean_word(st, ups, downs)})
        d = docs.get("data/cot-extremes.json") or {}
        if d.get("state"):
            add("data/cot-extremes.json", "Futures positioning extremes (COT)", "/cot-extremes.html", "%s, %s extremes, %s divergences" % (
                str(d["state"]).replace("_", " ").lower(), d.get("n_extremes"), d.get("n_divergences")), {"risk": "flat"})
        d = docs.get("data/leaders.json") or {}
        s = d.get("summary") or {}
        if _num(s.get("pct_above_200")) is not None:
            p = s["pct_above_200"]
            add("data/leaders.json", "Leaders desk (breadth)", "/leaders.html", "%s%% of %s stocks above their 200-day average, %s%% beat the S&P 500 over a month; accumulation %s vs distribution %s" % (
                _f(p, 0), s.get("n"), _f(s.get("pct_beating_m"), 0), s.get("accumulation"), s.get("distribution")),
                {"spy": "up" if p >= 60 else ("down" if p <= 40 else "flat")})
        d = docs.get("data/fortress.json") or {}
        rd = _g(d, "regime", "read")
        if rd:
            add("data/fortress.json", "Fortress (dump-resilient screen)", "/fortress.html", rd,
                {"spy": "down" if (_num(_g(d, "regime", "n_dump_episodes_1y")) or 0) >= 3 and (_num(_g(d, "regime", "spy_vs_ema250_pct")) or 0) < 0 else "flat"})
        d = docs.get("data/global-markets.json") or {}
        if d.get("composite_regime"):
            cr = str(d["composite_regime"])
            add("data/global-markets.json", "Global markets desk", "/global-markets.html", d.get("composite_signal") or cr,
                {"efa": "up" if "BOOM" in cr or "RISK_ON" in cr else ("down" if "DUMP" in cr or "RISK_OFF" in cr else "flat")})
        d = docs.get("data/sell-signals.json") or {}
        b = d.get("breadth_sp500") or {}
        if b:
            n = sum(_num(v) or 0 for v in b.values()) or 1
            add("data/sell-signals.json", "Sell rules (S&P 500 members)", "/sell.html", "%s sell, %s watch, %s hold of %s members" % (
                b.get("Sell"), b.get("Watch"), b.get("Hold"), d.get("members")),
                {"spy": "down" if ((b.get("Sell") or 0) + 0.5 * (b.get("Watch") or 0)) / n > 0.5 else "flat"}, d.get("as_of"))
        d = docs.get("data/combined-score.json") or {}
        for r in d.get("board") or []:
            if r.get("id") in ("HYG",):
                sc = _num(r.get("score"))
                add("data/combined-score.json", "Combined score (high yield bonds)", "/combined-score.html#s-today",
                    "High yield bonds %s/100, %s" % (_f(sc, 0), r.get("read")),
                    {"credit": "up" if (sc or 50) >= 70 else ("down" if (sc or 50) <= 30 else "flat")}, r.get("as_of"),
                    own={"verdict": "edge", "text": "the combined score ranks markets with a tested edge since 2011"})
        d = docs.get("data/beta-leaders.json") or {}
        rd = d.get("reading") or {}
        if rd.get("text"):
            add("data/beta-leaders.json", "Beta vs leaders (Nasdaq)", "/quant-tools.html", rd["text"], {"qqq": "up" if rd.get("signal") == "ON" else "flat"}, rd.get("date"),
                own={"verdict": "edge", "text": d.get("verdict") or ""})
        d = docs.get("data/earnings-growth.json") or {}
        cn = d.get("counts") or {}
        if cn.get("n"):
            net = (cn.get("growing") or 0) - (cn.get("falling") or 0)
            add("data/earnings-growth.json", "Earnings growth (S&P 500 companies)", "/earnings-growth.html",
                "%s growing, %s flat, %s falling of %s companies" % (cn.get("growing"), cn.get("flat"), cn.get("falling"), cn.get("n")),
                {"spy": "up" if net > 100 else ("down" if net < 0 else "flat")}, d.get("as_of"),
                own={"verdict": "no edge", "text": "no earnings gauge beat holding after 2010; beat-rate trend cut risk"})
    safe(equities)

    def sectors():
        d = docs.get("data/momentum-scanner.json") or {}
        s = d.get("summary") or {}
        if s.get("best_sector"):
            add("data/momentum-scanner.json", "Momentum scanner", "/momentum-map.html", "Strongest sector %s, weakest %s" % (s["best_sector"], s.get("worst_sector")), {"sectors": "flat"})
        d = docs.get("data/industry-cycle.json") or {}
        h = d.get("headline") or {}
        if h.get("strongest"):
            boom = [x for x in h.get("about_to_boom_or_booming") or [] if isinstance(x, str) and not x.startswith("<")]
            bust = [x for x in h.get("about_to_bust_or_busting") or [] if isinstance(x, str) and not x.startswith("<")]
            add("data/industry-cycle.json", "Industry cycle", "/industry-cycle.html", "Booming or about to: %s. Busting: %s" % (
                ", ".join(boom[:4]) or "-", ", ".join(bust[:4]) or "-"), {"sectors": "flat"})
        d = docs.get("data/sector-emergence.json") or {}
        em = d.get("emerging_now")
        if isinstance(em, list):
            names = [x.get("sector") or x.get("name") or x.get("etf") for x in em if isinstance(x, dict)]
            add("data/sector-emergence.json", "Sector emergence", "/sector-rotation.html", "Emerging now: %s" % (", ".join([str(n) for n in names if n][:5]) or "none"), {"sectors": "flat"})
        d = docs.get("data/pick-models.json") or {}
        sec = [r for r in d.get("sector") or [] if isinstance(r, dict) and r.get("name")]
        if sec:
            add("data/pick-models.json", "Picking models (sector momentum)", "/pick-models.html", "12-1 momentum leaders: %s; laggards: %s" % (
                ", ".join(r["name"] for r in sec[:3]), ", ".join(r["name"] for r in sec[-3:])), {"sectors": "flat"},
                own={"verdict": "no edge", "text": "sector rotation by 12-1 momentum had no tested edge"})
        d = docs.get("data/regime-board.json") or {}
        if _g(d, "edge", "sectors", "words"):
            add("data/regime-board.json", "Regime board (sectors)", "/regime-board.html", _g(d, "edge", "sectors", "words"), {"sectors": "flat"},
                own={"verdict": "no edge", "text": "no tested edge for sectors"})
    safe(sectors)

    # --- brain check: Khalid's notes turned into rules and tested since 1996 with luck checks; one row per topic, from the rules
    # that held (both halves) or held thin (whole sample). Leans the way the rules that are on today point, by strength.
    def brain():
        d = docs.get("data/brain-check.json") or {}
        bt = d.get("by_topic")
        if not isinstance(bt, dict):
            return
        for name, rules in bt.items():
            topic = BRAIN_TOPIC.get(name)
            rs = [r for r in rules or [] if isinstance(r, dict) and r.get("verdict") in ("held", "held_thin")]
            if not topic or not rs:
                continue
            held = sum(1 for r in rs if r["verdict"] == "held")
            on = [r for r in rs if r.get("on_now")]
            net = sum(brain_lean(r.get("target"), r.get("dir")) * abs(_num(r.get("strength")) or 1.0) for r in on)
            lean = "up" if net > 0 else ("down" if net < 0 else "flat")
            on.sort(key=lambda r: -abs(_num(r.get("strength")) or 0))
            txt = "%d rule%s from the notes held since 1996 (%d in both halves); %s" % (
                len(rs), "" if len(rs) == 1 else "s", held, ("%d on now, " % len(on)) if on else "none on now")
            if on:
                r0 = on[0]
                txt += "%s: " % ("supports" if brain_lean(r0.get("target"), r0.get("dir")) > 0 else "warns")
                idea = str(r0.get("idea") or "")
                room = 198 - len(txt)
                txt += idea if len(idea) <= room else idea[:max(0, room - 1)].rsplit(" ", 1)[0] + "\u2026"
            add("data/brain-check.json", "Brain notes", "/brain-check.html", txt, {topic: lean},
                own={"verdict": "edge" if held else "weak edge",
                     "text": "rules from Khalid's notes that held after luck checks (200 calendar shifts, thresholds a quarter looser and tighter)"})
    safe(brain)

    # engines that abstain by their own contract: shown so nothing is hidden, never counted
    for key, name, page, topic in ABSTAIN:
        d = docs.get(key)
        if not isinstance(d, dict):
            continue
        dec = d.get("decision") or {}
        reason = (dec.get("reason") if isinstance(dec, dict) else None) or d.get("interpretation") if isinstance(d.get("interpretation"), str) else None
        reason = reason or (d.get("regime_read") if isinstance(d.get("regime_read"), str) else None) or "descriptive measurements only; no tested forecast"
        abst = d.get("calls_eligible") is False or (isinstance(dec, dict) and dec.get("verb") == "WAIT")
        add(key, name, page, ("Abstains by design: " if abst else "") + str(reason), {topic: "flat"}, abstains=abst)
    return out


def tally(rs):
    t = {}
    for r in rs:
        for ax, l in (r.get("lean") or {}).items():
            if l in ("up", "down", "flat"):
                t.setdefault(ax, {"up": 0, "down": 0, "flat": 0})[l] += 1
    return t
