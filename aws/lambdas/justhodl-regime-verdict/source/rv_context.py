"""rv_context -- today's reading of every regime, risk, cycle, liquidity and credit engine, shown beside the tested call.

These engines keep no usable history before 2011 (or abstain by contract), so they carry no weight in the call: each row is
the engine's own label, the way it leans on an axis, and its page. Pure Python, no I/O."""

CONTEXT_KEYS = ["data/crisis-score.json", "data/alarm-board.json", "data/regime.json", "data/quant-tools/regime.json",
                "data/combined-score.json", "data/beta-leaders.json", "data/earnings-growth.json", "data/cross-asset-regime.json",
                "data/vol-regime.json", "data/canary-warroom.json", "data/systemic-stress.json", "data/verdict.json",
                "data/global-business-cycle.json", "data/us-cycle.json", "data/plumbing-gauges.json", "data/liquidity-flow.json",
                "data/credit-stress.json", "data/regime-composite.json", "data/regime-board.json", "data/quant-tools.json", "data/liquidity-turn.json", "data/qe-qt.json"]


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
    return x if isinstance(x, (int, float)) else None


def _liq_text(liq):
    if not isinstance(liq, dict):
        return "-"
    v, ch = _num(liq.get("level_t")), _num(liq.get("ch4_b"))
    if v is None:
        return "-"
    return "$%.2fT%s" % (v, ", %+.0fbn in 4 weeks" % ch if ch is not None else "")


def rows(docs):
    """[{engine, page, read, lean: {axis: up/down}, as_of}] for every engine that answered."""
    docs = {k: v for k, v in (docs or {}).items() if isinstance(v, dict)}
    out = []

    def add(engine, page, read, lean, as_of):
        if read:
            out.append({"engine": engine, "page": page, "read": str(read)[:160], "lean": lean, "as_of": str(as_of or "")[:19]})

    d = docs.get("data/crisis-score.json") or {}
    if _num(d.get("score")) is not None:
        band = str(d.get("band") or "")
        add("Crisis score", "/crisis-score.html", "%.1f, %s (alarm at %s)" % (d["score"], band.lower(), d.get("alarm_at")),
            {"risk": "down" if band in ("ELEVATED", "STRESSED", "CRISIS") else ("up" if band == "CALM" else "flat")}, d.get("as_of"))
    d = docs.get("data/alarm-board.json") or {}
    blocks = [b for b in (d.get("blocks") or []) if isinstance(b, dict)] if isinstance(d.get("blocks"), list) else []
    if blocks:
        lit = sum(1 for b in blocks if (_num(b.get("level")) or 0) > 0)
        add("Alarm board", "/alarm-board.html", d.get("headline") or "%d of %d blocks flashing" % (lit, len(blocks)),
            {"risk": "down" if lit >= 2 else ("flat" if lit == 1 else "up")}, d.get("as_of"))
    d = docs.get("data/regime.json") or {}
    q = _g(d, "current", "quadrant")
    if q:
        g = {"GOLDILOCKS": ("up", "down"), "REFLATION": ("up", "up"), "STAGFLATION": ("down", "up"), "DEFLATION-BUST": ("down", "down")}.get(q, (None, None))
        lean = {"growth": g[0], "inflation": g[1]}
        ls = _g(d, "current", "liquidity_state")
        if ls:
            lean["liquidity"] = "up" if ls == "EASY" else ("down" if ls in ("TIGHT", "STRESSED") else "flat")
        add("Regime engine (state now)", "/regime.html", "%s for %s, liquidity %s" % (q.replace("-", " ").title(), _g(d, "current", "as_of_month"),
            str(ls or "").lower()), lean, d.get("generated_at"))
    d = docs.get("data/quant-tools/regime.json") or {}
    st = _g(d, "now", "state")
    if st:
        add("Market regime model (HMM)", "/quant-tools.html#s-regime", "%s for %s days, stock exposure %s%%" % (st, _g(d, "now", "days"), round((_g(d, "now", "exposure") or 0) * 100)),
            {"risk": "up" if st == "calm" else "down"}, _g(d, "now", "d"))
    d = docs.get("data/combined-score.json") or {}
    spy = next((r for r in d.get("board") or [] if isinstance(r, dict) and "SPY" in (r.get("id"), r.get("code"), r.get("t"), r.get("sym"))), None)
    if spy:
        sc = _num(spy.get("score"))
        rd = spy.get("read") or spy.get("call") or ""
        add("Combined score, S&P 500", "/combined-score.html#s-today", "%s/100, %s" % (round(sc) if sc is not None else "-", rd),
            {"risk": "up" if (sc or 50) >= 70 else ("down" if (sc or 50) <= 30 else "flat")}, d.get("as_of") or d.get("generated_at"))
    d = docs.get("data/beta-leaders.json") or {}
    rd = d.get("reading") or {}
    if rd.get("signal") is not None or rd.get("beta_state"):
        add("Beta vs leaders", "/quant-tools.html", rd.get("text") or "high beta %s, signal %s" % (rd.get("beta_state"), rd.get("signal")),
            {"risk": "up" if rd.get("signal") == "ON" else "flat"}, rd.get("date"))
    d = docs.get("data/earnings-growth.json") or {}
    cn = d.get("counts") or {}
    if cn.get("n"):
        gw, fl, fa = cn.get("growing", cn.get("grow")), cn.get("flat"), cn.get("falling", cn.get("fall"))
        net = (gw or 0) - (fa or 0)
        add("Earnings growth", "/earnings-growth.html#s-today", "%s growing, %s flat, %s falling of %s S&P 500 companies" % (gw, fl, fa, cn.get("n")),
            {"growth": "up" if (net or 0) > 0 else "down"}, d.get("as_of"))
    d = docs.get("data/cross-asset-regime.json") or {}
    r20 = d.get("regime_20d") or {}
    if r20.get("risk_label") or r20.get("regime"):
        lab = str(r20.get("risk_label") or "")
        add("Cross-asset regime (20 days)", "/regime-map.html", "%s, %s" % (str(r20.get("regime") or "").title(), lab.replace("_", " ").lower()),
            {"risk": "down" if "OFF" in lab else ("up" if "ON" in lab else "flat")}, d.get("generated_at"))
    d = docs.get("data/vol-regime.json") or {}
    if d.get("composite_regime"):
        cr = str(d["composite_regime"])
        add("Volatility regime", "/vol-regime.html", "%s (%s/100)" % (cr.title(), d.get("composite_score")),
            {"risk": "down" if cr in ("CONCERNED", "STRESSED", "PANIC", "ELEVATED") else "up"}, d.get("as_of"))
    d = docs.get("data/canary-warroom.json") or {}
    ms = d.get("master") or {}
    if ms.get("band"):
        b = str(ms["band"])
        add("Canaries early warning", "/canaries.html", ms.get("headline") or "%s (%s)" % (b, ms.get("early_warning_0_100")),
            {"risk": "down" if b in ("ELEVATED", "HIGH", "CRITICAL", "ALERT") else ("flat" if b == "WATCH" else "up")}, d.get("generated_at"))
    d = docs.get("data/systemic-stress.json") or {}
    cp = d.get("composite") or {}
    if cp.get("regime"):
        r = str(cp["regime"])
        add("Systemic stress (ECB CISS)", "/ciss.html", "%s/100, %s" % (cp.get("score_0_100"), r.lower()),
            {"risk": "down" if r in ("ELEVATED", "HIGH", "SEVERE", "CRISIS") else "up", "credit": "down" if r in ("ELEVATED", "HIGH", "SEVERE", "CRISIS") else "up"}, d.get("generated_at"))
    d = docs.get("data/verdict.json") or {}
    if d.get("bias"):
        b = str(d["bias"])
        add("Fusion verdict (shadow)", "/fusion.html", "%s, score %s, %s" % (b, d.get("score"), str(d.get("regime_label") or "").lower()),
            {"risk": "up" if b in ("bullish", "risk_on") else ("down" if b in ("bearish", "risk_off") else "flat")}, d.get("as_of"))
    d = docs.get("data/global-business-cycle.json") or {}
    gz = _num(_g(d, "global_composite_latest", "global_z"))
    if gz is not None:
        add("Global business cycle", "/global-cycle.html", "global z %+.2f, %s%% of countries expanding" % (gz, _g(d, "global_composite_latest", "expansion_breadth_pct")),
            {"growth": "up" if gz > 0.1 else ("down" if gz < -0.1 else "flat")}, d.get("generated_at"))
    d = docs.get("data/us-cycle.json") or {}
    cs = d.get("cycle_score") or {}
    if _num(cs.get("score_0_100")) is not None:
        lv = str(cs.get("level") or "")
        add("US cycle canaries", "/us-cycle.html", "%s/100, %s" % (cs["score_0_100"], lv.lower()),
            {"growth": "down" if lv in ("WATCH", "WARNING", "ALERT", "DOWNTURN") else "up"}, d.get("generated_at"))
    d = docs.get("data/plumbing-gauges.json") or {}
    hd = d.get("headline") or {}
    if hd.get("counts"):
        c = hd["counts"]
        add("Plumbing gauges", "/plumbing.html", "%s normal, %s elevated, %s high, %s extreme of 23" % (c.get("normal"), c.get("elevated"), c.get("high"), c.get("extreme")),
            {"liquidity": "down" if (c.get("high") or 0) + (c.get("extreme") or 0) >= 2 else ("flat" if (c.get("high") or 0) else "up")}, d.get("generated_at"))
    d = docs.get("data/liquidity-flow.json") or {}
    nl = _num(_g(d, "current", "net_liquidity_b"))
    m1 = _num(_g(d, "deltas", "1m", "net"))
    if nl is not None:
        add("Fed net liquidity", "/liquidity.html", "$%.0fbn%s" % (nl, ", %+.0fbn in a month" % m1 if m1 is not None else ""),
            {"liquidity": "up" if (m1 or 0) > 0 else ("down" if (m1 or 0) < 0 else "flat")}, d.get("generated_at"))
    d = docs.get("data/liquidity-turn.json") or {}
    if d.get("state") and _num(d.get("copp")) is not None:
        add("Liquidity turn line (corporate yields upside down)", "/liquidity.html#liquidity-turn", "%s since %s, Coppock %.1f; no dependable lead in tests" % (d["state"], d.get("since"), d["copp"]),
            {"liquidity": {"rising": "up", "falling": "down"}.get(d["state"], "flat")}, d.get("generated_at"))
    d = docs.get("data/qe-qt.json") or {}
    if _g(d, "now", "state") and _g(d, "next", "name"):                  # QE adds money, QT takes it out; small bill purchases do neither. How near the next QE is stays information
        add("QE and QT", "/qe-qt.html", "%s since %s; the next QE: %s" % (d["now"]["name"], d["now"]["since"], d["next"]["name"].lower()),
            {"liquidity": {"QE": "up", "QT": "down"}.get(d["now"]["state"], "flat")}, d.get("generated_at"))
    d = docs.get("data/credit-stress.json") or {}
    hy = _num(_g(d, "current_pct", "BAMLH0A0HYM2"))
    ccc = _num(_g(d, "current_pct", "BAMLH0A3HYC"))
    if hy is not None:
        add("Credit stress", "/credit-stress.html", "high yield %.2f%%, CCC %.2f%%" % (hy, ccc or 0), {}, d.get("as_of"))
    d = docs.get("data/regime-composite.json") or {}
    if _num(d.get("composite_score")) is not None:
        add("Regime composite", "/regime.html", "%s/100 over %d modules (descriptive)" % (d["composite_score"], d.get("n_modules_with_data") or 0),
            {"risk": "up" if d["composite_score"] >= 60 else ("down" if d["composite_score"] <= 40 else "flat")}, d.get("generated_at"))
    d = docs.get("data/quant-tools.json") or {}
    tn = d.get("timing_now") or {}
    if tn:
        liq = _g(tn, "liq") or {}
        add("Timing tools", "/quant-tools.html#s-timing", "VIX/VIX3M %s, risk appetite %s, net liquidity %s" % (
            _g(tn, "vts", "ratio"), _g(tn, "rai", "value"), _liq_text(liq)), {}, d.get("as_of"))
    return out


def tally(rs):
    """how the engines lean on each axis today: {axis: {up, down, flat}}."""
    t = {}
    for r in rs:
        for ax, l in (r.get("lean") or {}).items():
            if l in ("up", "down", "flat"):
                t.setdefault(ax, {"up": 0, "down": 0, "flat": 0})[l] += 1
    return t
