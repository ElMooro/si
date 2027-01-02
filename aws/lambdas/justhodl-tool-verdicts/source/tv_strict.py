"""The strict test beside every verdict (2026-12-23). Khalid, Dec 23 03:36 UTC: "Keep working in improving my system and adding
features to it to get it exactly how would hedge funds and institutional investors want it".

A fund's risk officer asks three things of a picking rule before trusting its record: what it earns after trading costs, whether the
test only met the names that lasted (survivors), and whether its lead could be luck when well over a hundred tools were tried. The
engines that pick do the arithmetic themselves with aws/shared/strict_test.py and publish a "strict" block; this module reads those
blocks and, for the tools without one, says plainly why (a forecast makes no trades, a timing switch trades a few times a year...).
Pure Python: tests feed it parsed documents."""

PM, TH, CS, RB, BC = "data/pick-models.json", "data/theme-heat.json", "data/combined-score.json", "data/regime-board.json", "data/buy-check.json"

LABEL = {"pass": "Passes the strict test", "after_costs": "Holds after costs, not the full strict bar",
         "weak": "Weak after costs", "fails": "Gone after costs", "untested": "Not checked yet",
         "still_risk": "Still cuts risk after costs", "risk_gone": "Falls no less after costs",
         "no_trades": "A forecast: no trades to cost", "not_checked": "Not checked yet"}
ORDER = ["pass", "after_costs", "still_risk", "weak", "fails", "risk_gone", "no_trades", "not_checked", "untested"]
GOOD = {"pass", "after_costs", "still_risk"}

OWN = {"fcback": ("data/futures-curves.json", "record.equal"), "fcstock": ("data/futures-curves.json", "record.stocks_equal"),
       "ddavoid": ("data/debt-due.json", "record.avoid"), "ddcredit": ("data/debt-due.json", "record.avoid_credit"),
       "vbcheap": ("data/value-bands.json", "record.cheap"),
       "wbclus": ("data/who-buys.json", "record.cluster"), "wball": ("data/who-buys.json", "record.cluster_all"),
       "wbarr": ("data/who-buys.json", "record.arriving"), "mendgap": ("data/flow-dates.json", "record.strict")}
OWN_FROM = {"fcback": "futures curves", "fcstock": "futures curves", "ddavoid": "debt due", "ddcredit": "debt due", "vbcheap": "valuation bands",
            "wbclus": "who is buying", "wball": "who is buying", "wbarr": "who is buying", "mendgap": "quarter-ends and expiries"}
RB_GROUP = {"rb_assets": "assets", "rb_etfs": "etfs", "rb_ind": "industries", "rb_sec": "sectors", "rb_stk": "stocks"}

FORECAST = {"garch", "cvar", "corr", "volfc", "sprfc", "yoyf", "c3y", "rv_infl", "rv_growth", "industry", "run", "pve", "trendturns",
            "crisis", "unwind", "ddwarn", "yzs", "betalead", "brain"}
SWITCH = {"voltarget", "hmm", "cusum", "credit", "kalman", "vts", "momyoy", "spryoy", "bc_market", "beatrate", "dxy", "netliq", "momentum",
          "replica", "folio", "builder", "calendar", "skew", "rai", "cape"}


def _get(d, path):
    for k in path.split("."):
        if not isinstance(d, dict):
            return None
        d = d.get(k)
    return d


def _pm_model(d, mid):
    for m in (d or {}).get("models") or []:
        if m.get("id") == mid:
            return m
    return None


def _strict_for(tid, docs):
    """-> (strict block, source words) from the engine's own document, or (None, None)"""
    if tid == "vmq" or tid == "bond" or tid.startswith("pm_"):
        mid = tid[3:] if tid.startswith("pm_") else tid
        m = _pm_model(docs.get(PM), mid)
        return ((m or {}).get("record") or {}).get("strict"), "picking models"
    if tid == "theme":
        st = _get(docs.get(TH), "record.strict")
        return (st.get("fund_only") if isinstance(st, dict) else None), "hottest themes, fund prices only"
    if tid == "score":
        return _get(docs.get(CS), "record.strict"), "combined score, top third of markets"
    if tid in OWN:
        k, path = OWN[tid]
        return _get(docs.get(k), path), OWN_FROM[tid]
    if tid in RB_GROUP:
        return _get(docs.get(RB), "test.%s.strict" % RB_GROUP[tid]), "regime board"
    return None, None


def summary(row, docs):
    """the strict line for one tool row of read_all"""
    tid, verdict = row.get("id"), row.get("verdict")
    st, src = _strict_for(tid, docs)
    if isinstance(st, dict) and st.get("verdict"):
        v = st["verdict"]
        if verdict == "risk":
            v = "still_risk" if st.get("cuts_risk") else "risk_gone"
        late = st.get("late") or {}
        whole = st.get("whole") or {}
        return {"v": v, "label": LABEL[v], "words": st.get("words") or "", "survivor": st.get("survivor"), "from": src,
                "late_t": late.get("t"), "whole_t": whole.get("t"), "net_ann": late.get("net_ann"), "base_ann": late.get("base_ann"),
                "cost_ann": late.get("cost_ann"), "turnover_m": late.get("turnover_m"), "net_worst": late.get("net_worst"),
                "base_worst": late.get("base_worst")}
    if tid in ("bc_asset", "ba_ath", "ba_base"):
        m = _pm_model(docs.get(PM), "athdeep")
        late = (((m or {}).get("record") or {}).get("strict") or {}).get("late") or {}
        extra = ""
        if late.get("net_ann") is not None:
            extra = (" The closest rule re-tested on S&P 500 members of each month (far under the record high) made %.1f%% a year after costs "
                     "against %.1f%% for all members from 2011, worst fall %.0f%% against %.0f%%.") % (
                late["net_ann"] * 100, late["base_ann"] * 100, late["net_worst"] * 100, late["base_worst"] * 100)
        v = "fails" if tid == "ba_ath" and late.get("net_ann") is not None and late["net_ann"] < late["base_ann"] else "not_checked"
        if tid == "ba_base":
            extra = ""
        return {"v": v, "label": LABEL[v], "survivor": "risk", "from": "buy checklist", "late_t": late.get("t"),
                "net_ann": late.get("net_ann"), "base_ann": late.get("base_ann"), "cost_ann": late.get("cost_ann"),
                "net_worst": late.get("net_worst"), "base_worst": late.get("base_worst"),
                "words": "Its test only holds symbols still trading today, so stocks that fell 50% and then disappeared are missing." + extra}
    if tid == "best":
        return {"v": "not_checked", "label": LABEL["not_checked"], "survivor": "risk", "from": "best trades",
                "words": "Trading costs are already counted in its record. Two of its lists (themes, stocks) lean on today's names back in time, "
                         "so its early years are flattered; it does not beat the S&P 500 after 2010 even before that."}
    if tid == "carry":
        return {"v": "not_checked", "label": LABEL["not_checked"], "survivor": "free", "from": "quant tools",
                "words": "Currencies as they traded at the time, so no survivors; the cost of switching currencies is not counted yet."}
    if tid in FORECAST or row.get("basis") == "study":
        return {"v": "no_trades", "label": LABEL["no_trades"], "survivor": None, "from": None,
                "words": "It is scored on how often its call or forecast was right, not on trades, so trading costs do not apply."}
    if tid in SWITCH:
        return {"v": "not_checked", "label": LABEL["not_checked"], "survivor": "free", "from": None,
                "words": "A switch between the market and cash that trades a few times a year; its small cost of switching is not counted yet."}
    if verdict in ("edge", "weak", "risk"):
        return {"v": "not_checked", "label": LABEL["not_checked"], "survivor": None, "from": None, "words": "Not run through the strict test yet."}
    return None


def counts(rows):
    out = {v: 0 for v in ORDER}
    for r in rows:
        s = r.get("strict")
        if s and r.get("kind") == "tool":
            out[s["v"]] = out.get(s["v"], 0) + 1
    return out


def headline(rows, luck):
    """one sentence for the page: how many of the proven and risk-cutting tools still stand under the strict test"""
    heads = [r for r in rows if r.get("kind") == "tool" and r.get("verdict") in ("edge", "risk") and r.get("strict")]
    checked = [r for r in heads if r["strict"]["v"] not in ("no_trades", "not_checked", "untested")]
    good = [r for r in checked if r["strict"]["v"] in GOOD]
    return ("Of %d proven or risk-cutting tools that pick or switch, %d were re-run with costs and survivor checks and %d still stand. "
            "With %d tools tested, about %d would look proven by luck alone." % (
                len([r for r in heads if r["strict"]["v"] != "no_trades"]), len(checked), len(good), luck["tests"], round(luck["by_chance"])))
