"""tv_core.py - every tool's tested verdict in one list, read from each tool's own record (pure: no network, no clock).

Khalid, 2026-12-21 22:02 UTC: "Build all three"; this is the third: "Proven tools first: many tools showed no edge in testing, so
move those into a reference group" (moved, not deleted).

Verdicts, one word each:
  edge      it held up in both halves of its test (or its own engine calls it an edge / tested / held)
  risk      it made the falls smaller, without adding return
  weak      it helped a little, or in one half only
  none      it was tested and showed no edge
  untested  nobody has tested it: no record, too few cases, or no history. That is not a failure.
Groups: proven (edge), risk, ref (weak + none: tested, and not enough to rely on), untested (its own group, never counted as a failure).

basis: "engine" = the tool's own document says the verdict; "numbers" = its document only holds test numbers and the rule written
beside the tool here turns them into the verdict; "study" = the record is kept inside the chart's own module (tv_studies.py).
"""
import math
import tv_strict as TS

VERSION = "1.0.5"
ORDER = ["edge", "risk", "weak", "none", "untested"]
GROUP = {"edge": "proven", "risk": "risk", "weak": "ref", "none": "ref", "untested": "untested"}
LABEL = {"edge": "Proven", "risk": "Cuts risk", "weak": "Weak edge", "none": "No edge", "untested": "Not tested"}
MEANING = {"edge": "Held up when checked on years it had not seen.",
           "risk": "Made the falls smaller in testing, but did not add return.",
           "weak": "Helped a little, or in only one half of the test.",
           "none": "Tested, and it did not beat the plain alternative.",
           "untested": "No test exists yet, so it is neither proven nor failed."}
RAW = {"edge": "edge", "tested": "edge", "held": "edge", "passed": "edge", "works": "edge", "backed": "edge",
       "risk": "risk", "cuts risk": "risk",
       "weak": "weak", "weak edge": "weak", "faded": "weak", "late years only": "weak", "early years only": "weak",
       "none": "none", "no edge": "none", "mixed": "none", "hurts": "none", "failed": "none", "not reliable": "none",
       "untested": "untested", "no tested reading": "untested", "too few": "untested", "too few picks": "untested", "too_few": "untested"}


def norm(raw):
    """a document's own word -> one of ORDER; a word never seen before counts as not tested, never as proven"""
    return RAW.get(str(raw or "").strip().lower(), "untested")


def num(x):
    return isinstance(x, (int, float)) and not isinstance(x, bool) and math.isfinite(x)


def get(o, path, default=None):
    for k in path.split("."):
        if isinstance(o, dict) and k in o:
            o = o[k]
        elif isinstance(o, list) and k.lstrip("-").isdigit() and -len(o) <= int(k) < len(o):
            o = o[int(k)]
        else:
            return default
    return o


def pct(x, d=1, scale=1):
    return "%.*f%%" % (d, x * scale)


def fall(x, scale=1):
    return "%.0f%%" % (-abs(x) * scale)


def side(s, scale=1, dd="mdd"):
    """[return a year, worst fall] in percent"""
    if not isinstance(s, dict) or not num(s.get("cagr")):
        return None
    w = s.get(dd)
    return [round(s["cagr"] * scale, 1), round(-abs(w) * scale, 1) if num(w) else None]


def cmp_of(early_rule, early_hold, late_rule, late_hold, vs="S&P 500 held", periods=("1996-2010", "2011-2026")):
    if not (late_rule and late_hold):
        return None
    return {"vs": vs, "periods": list(periods), "early": [early_rule, early_hold] if early_rule and early_hold else None, "late": [late_rule, late_hold]}


def cmp_text(c):
    if not c:
        return ""
    out = []
    for k, i in (("late", 1), ("early", 0)):
        p = c.get(k)
        if not p:
            continue
        r, h = p
        t = "%s: %s a year against %s just holding" % (c["periods"][i], pct(r[0]), pct(h[0]))
        if r[1] is not None and h[1] is not None:
            t += ", worst fall %s against %s" % (fall(r[1]), fall(h[1]))
        out.append(t)
    return "; ".join(out) + "."


# ------------------------------------------------------------------ readers: doc -> {raw, text, cmp} or None when the record is missing
PROVEN_T, WEAK_T = 2.0, 1.0


def rec(raw, text="", cmp=None, basis="engine", t=None):
    """One bar for every tool: an edge must have pointed the same way in the years its rule was set (the engine's own test)
    and lead by a t of 2 or more in the years after. A t of 1 to 2 is a weak edge; under 1 it could easily be luck."""
    if num(t) and norm(raw) == "edge" and t < PROVEN_T:
        raw = "weak" if t >= WEAK_T else "none"
        text = (text + " " if text else "") + ("Its lead after 2010 is %s (t %.1f; proven needs 2)." % ("thin" if t >= WEAK_T else "small enough to be luck", t))
    return {"raw": raw, "text": text, "cmp": cmp, "basis": basis}


def timing_t(te, rule, years, invested):
    """t of the better return for the risk: holding the S&P 500 some of the time moves with it by the root of that share"""
    a, b = get(te, rule + ".sharpe"), get(te, "hold.sharpe")
    if not (num(a) and num(b) and num(years) and num(invested) and 0 < invested < 100):
        return None
    return (a - b) * math.sqrt(years) / math.sqrt(2 * (1 - math.sqrt(invested / 100.0)))


def quant(section, key, text=None, rule="rule", sub=None):
    def f(d):
        r = get(d, "%s.%s" % (section, key))
        if not isinstance(r, dict) or not r.get("verdict"):
            return None
        s = r.get(sub or "spx") or {}
        tr, te = s.get("train") or {}, s.get("test") or {}
        per = r.get("periods") or {}
        c = cmp_of(side(tr.get(rule)), side(tr.get("hold")), side(te.get(rule)), side(te.get("hold")),
                   periods=(per.get("train", "1996-2010"), per.get("test", "2011-2026")))
        words = ""
        if text:
            try:
                words = text(r)
            except (KeyError, TypeError, IndexError, ValueError):
                words = ""
        t = get(te, "next_week.t")
        if not num(t):
            y = str(per.get("test", "2011-2026")).split("-")
            t = timing_t(te, rule, int(y[1]) - int(y[0]) + 1, te.get("invested")) if len(y) == 2 and y[0].isdigit() and y[1].isdigit() else None
        if not num(t) and num(get(r, "basket.test.sharpe")):
            t = r["basket"]["test"]["sharpe"] * 4.0                  # a long and short basket: its own Sharpe over 16 years
        return rec(r["verdict"], (words + " " if words else "") + ("S&P 500, " + cmp_text(c) + for_risk(tr, te, rule) if c else ""), c, t=t)
    return f


def for_risk(tr, te, rule):
    """return for the risk taken (Sharpe) of the rule against holding: what most timing verdicts are judged on"""
    v = [get(te, rule + ".sharpe"), get(te, "hold.sharpe"), get(tr, rule + ".sharpe"), get(tr, "hold.sharpe")]
    if not all(num(x) for x in v):
        return ""
    return " Return for the risk %.2f against %.2f, and %.2f against %.2f before." % tuple(v)


def pick(mid):
    def f(d):
        for m in d.get("models") or []:
            if m.get("id") == mid:
                e, l = get(m, "record.early") or {}, get(m, "record.late") or {}
                def sides(x):
                    if not (num(x.get("cagr")) and num(x.get("cagr_all"))):
                        return None, None
                    return ([round(x["cagr"] * 100, 1), round(-abs(x["mdd"]) * 100, 1) if num(x.get("mdd")) else None],
                            [round(x["cagr_all"] * 100, 1), round(-abs(x["mdd_all"]) * 100, 1) if num(x.get("mdd_all")) else None])
                er, eh = sides(e)
                lr, lh = sides(l)
                c = cmp_of(er, eh, lr, lh, vs="all of %s held" % (m.get("universe") or "its group"))
                return rec(m.get("verdict"), "Picks from %s. %s" % (m.get("universe") or "its group", cmp_text(c)), c, t=l.get("t"))
        return None
    return f


STRICT_RAW = {"pass": "edge", "after_costs": "edge", "weak": "weak", "untested": "untested"}


def strict_rec(path, base_words):
    """a record that is itself an aws/shared/strict_test block (futures curves, debt due, valuation bands, 2026-12-23): its own
    verdict, after costs, with the years before 2011 beside the years after"""
    def f(d):
        r = get(d, path)
        if not isinstance(r, dict) or not r.get("verdict"):
            return None
        v = r["verdict"]
        raw = STRICT_RAW.get(v) or ("risk" if r.get("cuts_risk") else "none")
        e, l = r.get("early") or {}, r.get("late") or {}

        def sides(x):
            if not (num(x.get("net_ann")) and num(x.get("base_ann"))):
                return None, None
            return ([round(x["net_ann"] * 100, 1), round(-abs(x["net_worst"]) * 100, 1) if num(x.get("net_worst")) else None],
                    [round(x["base_ann"] * 100, 1), round(-abs(x["base_worst"]) * 100, 1) if num(x.get("base_worst")) else None])
        er, eh = sides(e)
        lr, lh = sides(l)
        c = cmp_of(er, eh, lr, lh, vs=base_words, periods=("%s-2010" % (e.get("from") or "")[:4] if e.get("from") else "before 2011", "2011 on"))
        return rec(raw, r.get("words") or cmp_text(c), c, t=l.get("t"))
    return f


def default_risk(d):
    """The picking models' default-risk warning: crash odds of the riskiest fifth by distance to default vs all members."""
    r = get(d, "default_risk.record")
    if not r or not r.get("verdict"):
        return None
    e, l = r.get("early") or {}, r.get("late") or {}
    if not (num(l.get("fall_share")) and num(l.get("fall_share_all")) and num(e.get("fall_share")) and num(e.get("fall_share_all"))):
        return None
    txt = ("The riskiest fifth fell 15%% or more the next month %.1f%% of the time vs %.1f%% for all members after 2010 (%.1f%% vs %.1f%% before); "
           "no worse on average, so a crash warning, not a return signal.") % (l["fall_share"] * 100, l["fall_share_all"] * 100, e["fall_share"] * 100, e["fall_share_all"] * 100)
    return rec(r["verdict"], txt, None)

def rrg_record(d):
    """Rotation graph quadrants (jh-chart-proviews.js, 2026-12-22): nine S&P sector funds against SPY, weekly 14-week RS-Ratio and
    RS-Momentum, monthly rebalance, equal weight, against holding all nine; rules set 1999-2010, judged 2011-2026. The study is fixed,
    so the record is written here; d is read only so the row shows once the quant tools document exists."""
    if not d:
        return None
    return rec("none", "Buying the Leading quadrant lost to holding all nine sector funds: -1.0% vs 5.0% a year 1999-2010 and 9.0% vs 12.4% "
               "from 2011. Lagging sectors beat them both times (10.7% vs 5.0%, then 13.3% vs 12.4%) but weakly after 2011 (t 0.6). A map, not a buy signal.", None)

def path_verdict(path, text=None, cmp=None, t_at=None):
    def f(d):
        v = get(d, path)
        if v is None:
            return None
        try:
            t = text(d) if text else ""
        except (KeyError, TypeError, IndexError, ValueError):
            t = ""
        try:
            c = cmp(d) if cmp else None
        except (KeyError, TypeError, IndexError, ValueError):
            c = None
        if c:
            t = (t + " " if t else "") + cmp_text(c)
        return rec(v, t, c, t=get(d, t_at) if t_at else None)
    return f


def axis(aid):
    def f(d):
        for a in d.get("axes") or []:
            if a.get("id") == aid:
                te, tr = a.get("test") or {}, a.get("train") or {}
                t = ""
                if num(te.get("hit")):
                    t = "Called the right side %.0f%% of the time after 2010 (%s calls) against %.0f%% for always guessing the usual side" % (
                        te["hit"], te.get("called"), te.get("best_guess", 50))
                    t += ", and %.0f%% against %.0f%% in 1996-2010." % (tr["hit"], tr.get("best_guess", 50)) if num(tr.get("hit")) else "."
                elif norm(a.get("verdict")) == "untested":
                    t = "No reading has enough history to test this call."
                return rec(a.get("verdict"), t, t=te.get("t"))
        return None
    return f


def gauge(gid):
    def f(d):
        for g in get(d, "record.gauges") or []:
            if g.get("id") == gid:
                tr, te = g.get("train") or {}, g.get("test") or {}
                if num(te.get("cagr")):
                    t = "Holding the S&P 500 only on its good side made %s a year in 2011-2026 with a worst fall of %s" % (pct(te["cagr"]), fall(te["worst"]))
                    t += "; %s and %s in 1996-2010." % (pct(tr["cagr"]), fall(tr["worst"])) if num(tr.get("cagr")) else "."
                else:
                    t = (g.get("note") or "").capitalize()
                return rec(g.get("verdict"), t)
        return None
    return f


def topic(tid):
    def f(d):
        for t in d.get("topics") or []:
            if t.get("id") == tid:
                te = get(t, "record.test") or {}
                x = "Right side %.0f%% of the time after 2010 against %.0f%% for always guessing the usual side." % (te["hit"], te.get("best_guess", 50)) if num(te.get("hit")) else ""
                return rec(t.get("verdict"), "Grade %s. %s" % (t.get("grade"), x))
        return None
    return f


def method(mid):
    def f(d):
        for m in d.get("methods") or []:
            if m.get("id") == mid:
                r = m.get("record") or {}
                o, b = r.get("out") or {}, r.get("base_out") or {}
                if "passed" not in r:
                    return None
                t = "After 2010: a win %.0f%% of the time and %.2f average reward for each unit risked, against %.0f%% and %.2f for a random entry (%s cases)." % (
                    o["win"], o["ev"], b["win"], b["ev"], "{:,}".format(o["n"])) if num(o.get("ev")) and num(b.get("ev")) else ""
                return rec("passed" if r["passed"] else "none", t)
        return None
    return f


def finder(d):
    ms = [m for m in d.get("methods") or [] if "passed" in (m.get("record") or {})]
    if not ms:
        return None
    ok = [m for m in ms if m["record"]["passed"]]
    return rec("passed" if ok else "none", "%d of its %d setups beat a random entry in both halves; only those feed the list." % (len(ok), len(ms)), None, "numbers")


def ways(d):
    """Ways to invest: eight ways of picking five markets a month, judged on 2011 on against the S&P 500"""
    r = get(d, "scan.record") or {}
    sp = next((x.get("late") for x in r.get("ref") or [] if x.get("id") == "sp500"), None)
    rs = [x for x in r.get("rules") or [] if x.get("late")]
    if not sp or not rs:
        return None
    ok = [x for x in rs if x["late"]["cagr"] > sp["cagr"] and (x["late"].get("t_sp") or 0) >= 2]
    return rec("passed" if ok else "none", "%d of %d ways of picking five markets a month beat holding the S&P 500 after 2011 by more than luck." % (len(ok), len(rs)), None, "numbers")


def boomsigns(d):
    """Booms and busts ahead: the ten best-scored industries after costs against the S&P 500, 2011 on; the bad side is told beside it"""
    b, w = get(d, "own.since.best") or {}, get(d, "own.since.worst") or {}
    if not (num(b.get("year")) and num(b.get("sp")) and num(w.get("year"))):
        return None
    t = "The ten best-scored industries made %.1f%% a year after costs since 2011 against %.1f%% for the S&P 500; the ten worst made %.1f%%." % (100 * b["year"], 100 * b["sp"], 100 * w["year"])
    return rec("passed" if b["year"] > b["sp"] else "none", t, None, "numbers", b.get("t"))


def explosive(d):
    """Most explosive: owning the wildest tenth of stocks for a year, against the S&P 500, 2011 on. That wild names stay wild is a fact about them, no edge"""
    t = get(d, "persistence.stock.top.late") or {}
    if t.get("mean") is None or t.get("spx") is None:
        return None
    ok = t["mean"] > t["spx"] and (t.get("beat") or 0) > 0.5
    return rec("passed" if ok else "none", "Wild names stayed wild, but owning the wildest tenth of stocks made %.1f%% a year since 2011 against %.1f%% for the S&P 500." % (100 * t["mean"], 100 * t["spx"]), None, "numbers")



def fallen(d):
    """Fallen giants: do falls, squeezes, double bottoms or the 250-week average beat the average S&P 500 company in both halves since 1998"""
    rs, f = d.get("signals") or [], next((x for x in d.get("recovery") or [] if x.get("fall") == 50), None)
    if not rs or not f:
        return None
    ok = [x for x in rs if x.get("verdict") == "better"]
    return rec("passed" if ok else "none", "%s of %d signals beat the average S&P 500 company in both halves since 1998. After a fall of 50%%, %d of 100 were back at their high within five years." % (len(ok) or "None", len(rs), f["y5"]["back"]), None, "numbers")

def crypto_rules(d):
    """Crypto strategies: a rule counts only beyond luck in both periods; the halving calendar rests on four halvings, so it never does. Two dozen rules were
    tried, so a pass is shown as smaller falls and never as a proven edge"""
    rs = [x for x in d.get("rules") or [] if x.get("sure") and x.get("id") != "halving" and x.get("late")]
    if not d.get("tested") or not num(get(d, "hold.late.ann")):
        return None
    if not rs:
        return rec("none", "None of %d rules on Bitcoin beat holding it by more than luck in both periods." % d["tested"], None, "numbers")
    b, h = max(rs, key=lambda x: x["late"].get("sharpe") or 0), d["hold"]["late"]
    return rec("cuts risk", "%s: %.0f%% a year since 2018 with a worst fall of %.0f%%, against %.0f%% and %.0f%% for holding Bitcoin. %d rules were tried." % (b["name"], 100 * b["late"]["ann"], -100 * b["late"]["worst"], 100 * h["ann"], -100 * h["worst"], d["tested"]), None, "numbers")


def crypto_picks(d):
    p = d.get("picks") or {}
    e, l = get(p, "btc.early.ann"), get(p, "btc.late.ann")
    rs = [x["plain"] for x in p.get("rules") or [] if get(x, "plain.early.ann") is not None and get(x, "plain.late.ann") is not None]
    if not (rs and num(e) and num(l)):
        return None
    ok = [x for x in rs if x["early"]["ann"] > e and x["late"]["ann"] > l]
    return rec("weak edge" if ok else "none", "%d of %d ways of picking coins beat holding Bitcoin in both periods, coins that died included." % (len(ok), len(rs)), None, "numbers")


def crypto_signs(what, path="tests"):
    """readings of dominance, altseason, miners and exchange transfers: an edge only when one held in both periods beyond luck"""
    def f(d):
        ts = get(d, path) or []
        if not ts:
            return None
        ok = [t["name"] for t in ts if t.get("verdict") == "edge"]
        return rec("weak edge" if ok else "none", ("%s held up in both periods." % ok[0]) if ok else "None of %d %s readings said anything lasting about later returns." % (len(ts), what), None, "numbers")
    return f


def onoff(d):
    """Risk on, risk off: the S&P 500 held only while the call is on, against holding it, and how often falls of 7% followed each call.
    The bar is the regime verdict's: a clearly better return for the risk (0.10) or it earns nothing over holding"""
    r = {p: get(d, "record.%s" % p) or {} for p in ("early", "late")}
    f = {p: r[p].get("follow") or {} for p in r}
    y = {p: [[get(f[p], w + ".year"), get(f[p], w + ".worst")] for w in ("call", "hold")] for p in r}
    late, a, b = r["late"], get(f["late"], "call.sharpe"), get(f["late"], "hold.sharpe")
    if not (num(a) and num(b) and num(late.get("fall_on")) and num(late.get("fall_off"))):
        return None
    lv = "passed" if a >= b + .1 and y["late"][0][0] > y["late"][1][0] else "cuts risk" if a >= b + .1 else "none"
    t = "Since 2011 the S&P 500 fell 7%% within three months after %.0f%% of risk on weeks and %.0f%% of risk off weeks; luck alone does as well in %.0f of 100 tries." % (late["fall_on"], late["fall_off"], late.get("luck") or 0)
    c = cmp_of(y["early"][0], y["early"][1], y["late"][0], y["late"][1])
    return rec(lv, t + " " + cmp_text(c), c, "numbers")


def edge_level(path, words):
    def f(d):
        e = get(d, path)
        if not isinstance(e, dict):
            return None
        raw = e.get("level") if "level" in e else ("backed" if e.get("backed") is True else "none" if e.get("backed") is False else None)
        return rec(raw, e.get(words) or "") if raw else None
    return f


def macro_rule(rid):
    def f(d):
        r = get(d, "record.macro.%s" % rid)
        if not isinstance(r, dict) or not r.get("verdict"):
            return None
        p, a, t = get(r, "late.pass") or {}, get(r, "late.all") or {}, ""
        if num(p.get("r13")) and num(a.get("r13")):
            t = "S&P 500 over the next 3 months after 2010: %s when it passes, %s in any week." % (pct(p["r13"], 1, 100), pct(a["r13"], 1, 100))
        return rec(r["verdict"], t, t=get(r, "late.t13"))
    return f


def asset_rule(rid):
    def f(d):
        r = get(d, "record.asset.%s" % rid)
        if not isinstance(r, dict) or not r.get("verdict"):
            return None
        l, e = r.get("late") or {}, r.get("early") or {}
        t = ""
        if num(l.get("excess_3m")):
            t = "Stocks that pass beat the average of the test stocks by %+.1f points over the next 3 months after 2010 (%s cases)" % (l["excess_3m"] * 100, "{:,}".format(l.get("picks") or 0))
            t += ", and %+.1f in 1996-2010." % (e["excess_3m"] * 100) if num(e.get("excess_3m")) else "."
        return rec(r["verdict"], t, t=l.get("t"))
    return f


def lean_switch(d):
    s = get(d, "record.lean.switch") or {}
    e, l = s["early"], s["late"]
    return cmp_of([round(e["gate_cagr"] * 100, 1), round(e["gate_worst"] * 100, 1)], [round(e["hold_cagr"] * 100, 1), round(e["hold_worst"] * 100, 1)],
                  [round(l["gate_cagr"] * 100, 1), round(l["gate_worst"] * 100, 1)], [round(l["hold_cagr"] * 100, 1), round(l["hold_worst"] * 100, 1)])


def risk_timing(d):
    r = get(d, "record.risk_timing")
    return cmp_of(side(r["train"]["rule"], dd="worst"), side(r["train"]["hold"], dd="worst"), side(r["test"]["rule"], dd="worst"), side(r["test"]["hold"], dd="worst"))


def combined(d):
    r = d["record"]
    return cmp_of(side(r["train"]["top_third"], 100), side(r["train"]["all_equal"], 100), side(r["test"]["top_third"], 100), side(r["test"]["all_equal"], 100),
                  vs="every market held equally")


def theme_cmp(d):
    r = d["record"]
    s, j = r["set"], r["judged"]
    return cmp_of([s["top_ann_pct"], s["top_worst_pct"]], [s["spx_ann_pct"], s["spx_worst_pct"]], [j["top_ann_pct"], j["top_worst_pct"]], [j["spx_ann_pct"], j["spx_worst_pct"]])


def beta(d):
    v = str(d.get("verdict") or "")
    if not v:
        return None
    te = get(d, "record.test") or {}
    a, b = get(te, "signal.h63") or {}, get(te, "every_day.h63") or {}
    raw = "edge" if v.lower().startswith("held up") else "none"
    t = "Three months after a signal the S&P 500 was up %.0f%% of the time against %.0f%% on any day (%s signals after 2010, so a small sample)." % (a["up"], b["up"], a["n"]) if num(a.get("up")) and num(b.get("up")) else v
    z = None
    if num(a.get("up")) and num(a.get("n")) and num(b.get("up")) and 0 < b["up"] < 100:
        z = (a["up"] - b["up"]) / math.sqrt(b["up"] * (100 - b["up"]) / a["n"])
    return rec(raw, t, t=z)


def sell(d):
    t = d.get("tally") or {}
    n = sum(v for v in t.values() if isinstance(v, int))
    if not n:
        return None
    w = t.get("works", 0)
    return rec("works" if w else "none", "%d of %d sell rules beat simply holding for twelve months on reward for the risk in both halves." % (w, n), None, "numbers")


def crisis(d):
    """a warning, not a return: cuts risk when it was on in at least 4 of 5 crises, off at least 3/4 of the time"""
    o = d.get("own_line") or {}
    if not o.get("episodes_covered"):
        return None
    ok = o["episodes_hit"] / o["episodes_covered"] >= 0.8 and (o.get("time_in_alarm_pct") or 100) <= 25
    return rec("risk" if ok else "none", "Its alarm was on in %d of %d market crises since 2002, with %d false alarms, and rang %.0f%% of the time." % (
        o["episodes_hit"], o["episodes_covered"], o.get("false_alarms") or 0, o["time_in_alarm_pct"]), None, "numbers")


def carry_unwind(d):
    """a warning: cuts risk when a fall was at least 1.5 times as likely while it was on, in both halves"""
    a, b = get(d, "test.train") or {}, get(d, "test.test") or {}
    if not (num(a.get("lift")) and num(b.get("lift"))):
        return None
    return rec("risk" if min(a["lift"], b["lift"]) >= 1.5 else "weak" if min(a["lift"], b["lift"]) > 1.1 else "none",
               "While its warning was on, a carry unwind within a month was %.1f times as likely as on any day in %s, and %.1f times in %s; it caught %d of %d after 2010." % (
                   b["lift"], b.get("years"), a["lift"], a.get("years"), b["caught"], b["unwinds"]), None, "numbers")


def industry(d):
    """edge when the chosen score ranked industries with t of 2 or more in both halves"""
    for v in get(d, "test.variants") or []:
        if v.get("chosen"):
            a, b = v.get("in_sample") or {}, v.get("out_of_sample") or {}
            ta, tb = a.get("t_stat_overlap_adjusted"), b.get("t_stat_overlap_adjusted")
            if not (num(ta) and num(tb)):
                return None
            return rec("edge" if min(ta, tb) >= 2 else "weak" if min(ta, tb) >= 1 else "none",
                       "Ranked which industries' output grew most a year later: the top group beat the bottom by %.1f points after 2010 and %.1f before (t %.1f and %.1f). It ranks output, not stock prices." % (
                           b["top_minus_bottom_pts"], a["top_minus_bottom_pts"], tb, ta), None, "numbers")
    return None


def turns_breadth(d):
    """weak at most: it was tested on revised data, which flatters it"""
    c = get(d, "test.corr.12m") or {}
    v = [x for x in c.values() if num(x)]
    if len(v) < 2:
        return None
    return rec("weak" if min(v) >= 0.15 else "none", "Its link with the S&P 500's next year was %.2f in 1996-2009 and %.2f in 2010-2025, on data as revised later, which flatters it." % (v[0], v[1]), None, "numbers")


def outlook(d):
    h = d.get("horizons") or {}
    w = [str((h.get(k) or {}).get("record") or "") for k in ("1m", "6m", "12m")]
    w = [x for x in w if x]
    if not w:
        return None
    good = [x for x in w if x.lower() not in ("not reliable",)]
    return rec("weak" if good else "not reliable", "Its own test calls the record not reliable at %d of %d horizons." % (len(w) - len(good), len(w)))


def fortress(d):
    """picks against the S&P 500 fund: none when its best gate count won less than half the time"""
    g = get(d, "validation.by_price_gates") or {}
    k = sorted([x for x in g if str(x).isdigit() and (g[x].get("n") or 0) >= 200], key=int)
    if not k:
        return None
    b = g[k[-1]]
    return rec("edge" if b["hit63_pct"] >= 53 and b["median_ex63_pct"] > 0 else "none",
               "Its strictest group beat the S&P 500 over three months %.0f%% of the time, by %+.1f points in the middle case (%s cases since 2024)." % (b["hit63_pct"], b["median_ex63_pct"], "{:,}".format(b["n"])), None, "numbers")


def katlin(d):
    c = get(d, "validation.cohorts.above200.63s") or {}
    if not num(c.get("hit_rate_pct")):
        return None
    return rec("edge" if c["hit_rate_pct"] >= 53 and c["median_excess_pct"] > 0 else "none",
               "Its candidates beat the S&P 500 over three months %.0f%% of the time, by %+.1f points in the middle case (%s cases since late 2021)." % (c["hit_rate_pct"], c["median_excess_pct"], "{:,}".format(c["n"])), None, "numbers")


def pairs(d):
    r = d.get("record_all") or {}
    if not num(r.get("rate")):
        return None
    return rec("edge" if r["rate"] >= 55 and (r.get("avg_pnl") or 0) >= 0.5 else "none",
               "%.0f%% of %s stretched pairs since 1996 came back in time, for an average gain of %.2f%% before costs." % (r["rate"], "{:,}".format(r["n"]), r.get("avg_pnl") or 0), None, "numbers")


def scorecard(d):
    n = d.get("n_signals_graded")
    if not num(n) or not n:
        return None
    p = d.get("n_promoted") or 0
    return rec("weak" if p else "none", "%d of %d graded signals earned a promotion on their live results." % (p, n), None, "numbers")


def surprise(d):
    c = get(d, "test.spx_next_13w.corr")
    return rec("weak" if abs(c) >= 0.15 else "none", "Its link with the S&P 500's next 13 weeks is %.2f, close to nothing; it describes the data, it does not forecast stocks." % c, None, "numbers") if num(c) else None


def brain(d):
    a, b = d.get("counts") or {}, d.get("counts2") or {}
    n = sum(v for v in list(a.values()) + list(b.values()) if isinstance(v, int))
    h = (a.get("held") or 0) + (b.get("held") or 0)
    if not n:
        return None
    return rec("weak" if h else "none", "%d of %d rules from your notes held up in both halves of their test." % (h, n), None, "numbers")


def builder(d):
    """a mix counts as cutting risk when its worst fall was smaller than the S&P 500's in both halves"""
    ms = get(d, "backtest.methods") or []
    spx = next((m for m in ms if m.get("id") == "spx"), None)
    if not spx:
        return None
    def h(m, k):
        return get(m, "stats.%s" % k) or {}
    rows = [m for m in ms if not m.get("bench") and num(h(m, "first_half").get("max_dd")) and num(h(m, "second_half").get("max_dd"))]
    if not rows:
        return None
    def cut(m):
        return all(h(m, k)["max_dd"] > h(spx, k)["max_dd"] for k in ("first_half", "second_half"))
    good = [m for m in rows if cut(m)]
    best = max(good or rows, key=lambda m: min(h(m, "first_half").get("sharpe") or -9, h(m, "second_half").get("sharpe") or -9))
    c = cmp_of(side(h(best, "first_half"), 100, "max_dd"), side(h(spx, "first_half"), 100, "max_dd"), side(h(best, "second_half"), 100, "max_dd"), side(h(spx, "second_half"), 100, "max_dd"))
    return rec("risk" if len(good) * 2 > len(rows) else "none", "%d of its %d mixes fell less than the S&P 500 in both halves. %s, %s" % (len(good), len(rows), best.get("n"), cmp_text(c)), c, "numbers")


def folio(d):
    """the Portfolio engine's suggested mix, re-weighted monthly since 1998 on stocks, Treasuries, gold and coins: it counts as cutting
    risk when it fell less than the S&P 500 in both halves. Coins lifted the later half, so a better return for risk is not called an edge."""
    e = get(d, "record.wide") or []
    if len(e) < 2:
        return None
    a, b = e[0].get("s") or {}, e[1].get("s") or {}
    c = cmp_of(side(a.get("steady"), 100), side(a.get("spx"), 100), side(b.get("steady"), 100), side(b.get("spx"), 100), periods=("1998-2010", "2011-2026"))
    if not c:
        return None
    less = all(x["steady"]["mdd"] > x["spx"]["mdd"] for x in (a, b))
    return rec("risk" if less else "none", "Its suggested mix %s the S&P 500 in both halves. %s" % ("fell less than" if less else "did not fall less than", cmp_text(c)), c, "numbers")


def best_trades(d):
    """its own test against the S&P 500: proven only when its record says so, cuts risk when both halves fell
    less, weak when it was better for the risk in one half only"""
    r = d.get("record") or {}
    e, l = get(r, "early") or {}, get(r, "late") or {}
    c = cmp_of(side(e.get("rule"), 100), side(e.get("spx"), 100), side(l.get("rule"), 100), side(l.get("spx"), 100))
    if not c or not isinstance(r.get("beats_spx"), dict):
        return None
    less = all(c[k] and c[k][0][1] is not None and c[k][1][1] is not None and c[k][0][1] > c[k][1][1] for k in ("early", "late"))
    raw = "edge" if r["beats_spx"].get("proven") else "risk" if less else "weak" if r["beats_spx"].get("per_risk") or (get(e, "rule.sharpe") or 0) > (get(e, "spx.sharpe") or 0) else "none"
    return rec(raw, cmp_text(c), c, "numbers")


def replica(d):
    """the engine's word, and the reason: what it did while the S&P 500 fell"""
    t = d.get("trend") or {}
    r = t.get("replica") or {}
    if not t.get("verdict") or not r:
        return None
    c = [x for x in r.get("crises") or [] if num(x.get("book"))]
    s, e = side(r.get("test"), 100), side(r.get("train"), 100)
    x = "Made money in %d of the %d big S&P 500 falls since 2000. " % (sum(1 for k in c if k["book"] > 0), len(c)) if c else ""
    return rec(t["verdict"], x + ("On its own it made %s a year in 2011-2026 and %s in 1996-2010, so it is insurance, not a return." % (pct(s[0]), pct(e[0])) if s and e else ""))


# ------------------------------------------------------------------ the tools
QT, PM, CS, EG = "data/quant-tools.json", "data/pick-models.json", "data/combined-score.json", "data/earnings-growth.json"
RV, DD, BC, OF = "data/regime-verdict.json", "data/decision-desk.json", "data/buy-check.json", "data/opportunity-finder.json"
FC, DDUE, VB = "data/futures-curves.json", "data/debt-due.json", "data/value-bands.json"
WB = "data/who-buys.json"
WI = "data/ways-in.json"
XP = "data/explosive/record.json"
FG = "data/fallen-giants/record.json"
RO = "data/risk-on-off.json"
BS = "data/boom-signs/record.json"
CX = "data/crypto-strategies.json"
FD = "data/flow-dates.json"


def T(id, name, family, href, doc, read, icon=None, links=(), kind="tool", does=""):
    return {"id": id, "name": name, "family": family, "href": href, "doc": doc, "read": read, "icon": icon, "links": [href] + list(links), "kind": kind, "does": does}


def tools():
    q = "/quant-tools.html#"
    out = [
        T("garch", "GARCH volatility forecast", "Risk", q + "s-board", QT, quant("record", "garch", lambda r: "Closer to the next month's real volatility than last month's reading on %d%% of %d markets after 2010, and %d%% before." % (r["beats"]["test"]["last_month"], r["markets"]["test"], r["beats"]["train"]["last_month"])), "xgarch", does="forecasts the next month's volatility"),
        T("cvar", "CVaR, the average bad day", "Risk", q + "s-board", QT, quant("record", "cvar", lambda r: "Losses passed its line on %.1f%% of days after 2010 (5%% is perfect) and averaged %.2f times what it said." % (r["fhs"]["test"]["breach"], r["fhs"]["test"]["es"])), "xcvar", does="sizes the average loss on the worst 5% of days"),
        T("corr", "Correlation and crash link", "Risk", q + "s-more", QT, quant("record_more", "corr", lambda r: "Beat last year's correlation on %d%% of %d markets after 2010, and %d%% before." % (r["beats_last_year_pct"]["test"], r["markets"]["test"], r["beats_last_year_pct"]["train"])), "xcorr", does="forecasts how closely a market moves with the S&P 500"),
        T("voltarget", "Volatility target size", "Risk", q + "s-board", QT, quant("record", "voltarget", None, "vt"), "xvt", does="holds less when a market is wild"),
        T("hmm", "Market regime model", "Risk", q + "s-regime", QT, quant("record", "regime"), "xreg", does="calls the market calm, stressed or in crisis"),
        T("cusum", "Trend breaks (CUSUM)", "Risk", q + "s-more", QT, quant("record_more", "cusum"), "xcusum", does="flags when a trend breaks"),
        T("credit", "Credit spread trend", "Risk", q + "s-gauges", QT, quant("record_more", "credit"), "xcred", does="steps back while junk bond spreads widen"),
        T("kalman", "Kalman trend line", "Risk", q + "s-board", QT, lambda d: (lambda s: rec(get(d, "record.kalman.verdict"), "S&P 500 worst fall %s against %s after 2010 with return for the risk %.2f against %.2f; %s against %s before." % (
            fall(s["test"]["kalman"]["mdd"]), fall(s["test"]["hold"]["mdd"]), s["test"]["kalman"]["sharpe"], s["test"]["hold"]["sharpe"], fall(s["train"]["kalman"]["mdd"]), fall(s["train"]["hold"]["mdd"]))) if s else None)(get(d, "record.kalman.spx")), "kalm", does="a smoothed trend line on the price"),
        T("hurst", "Hurst exponent", "Risk", q + "s-board", QT, quant("record", "hurst", lambda r: "Trends paid %.2f more when it was high in 1996-2010 but %.2f less after 2010." % (r["trend_payoff"]["train"]["above_055"] - r["trend_payoff"]["train"]["all"], r["trend_payoff"]["test"]["all"] - r["trend_payoff"]["test"]["above_055"])), "xhurst", does="trending or snapping back"),
        T("pain", "Drawdown and Ulcer index", "Risk", q + "s-rboard", QT, quant("record_more", "pain", lambda r: "Ranked next year's worst falls (%.2f), but plain volatility did better (%.2f)." % (r["predict_drawdown"]["test"]["ulcer"], r["predict_drawdown"]["test"]["volatility"])), "xpain", does="how long and deep a market sits under its high"),
        T("fragility", "Fragility index", "Risk", q + "s-more", QT, quant("record_more", "fragility", None, "rule", "absorb"), "xfrag", does="how tightly big stocks move together"),

        T("vrp", "Volatility risk premium", "Timing", q + "s-gauges", QT, quant("record_more", "vrp"), "xvrp", does="holds stocks while options price in more fear than is likely"),
        T("netliq", "Fed net liquidity", "Timing", q + "s-timing", QT, quant("record_timing", "liq"), "xliq", does="holds stocks the week after Fed cash grew"),
        T("vts", "VIX against 3-month VIX", "Timing", q + "s-timing", QT, quant("record_timing", "vts"), "xvts", does="steps aside when near fear tops later fear"),
        T("calendar", "Calendar effects", "Timing", q + "s-timing", QT, quant("record_timing", "calendar", None, "rule", "combined"), "xcal", does="turn of month, Fed days, holidays"),
        T("skew", "SKEW index", "Timing", q + "s-timing", QT, quant("record_timing", "skew"), "xskew", does="price of crash insurance"),
        T("rai", "Risk appetite index", "Timing", q + "s-timing", QT, quant("record_timing", "rai"), "xrai", does="risk on or off across assets"),
        T("cape", "CAPE and earnings yield", "Timing", q + "s-timing", QT, quant("record_timing", "val", lambda r: "Its 10-year forecast missed by %.1f points a year after 2010 against %.1f before." % (r["miss_pts"]["test"], r["miss_pts"]["train"])), "xval", does="the 10-year return stocks are priced for"),

        T("carry", "Carry basket", "Momentum and carry", q + "s-carry", QT, quant("record", "carry", lambda r: "Long the highest payers and short the lowest: %s a year after 2010 with a worst fall of %s, and %s with %s before." % (pct(r["basket"]["test"]["cagr"]), fall(r["basket"]["test"]["mdd"]), pct(r["basket"]["train"]["cagr"]), fall(r["basket"]["train"]["mdd"]))), "xcarry", does="own what pays you to wait"),
        T("momentum", "12-1 momentum", "Momentum and carry", q + "s-mom", QT, quant("record", "momentum", lambda r: "Holding markets only while it is up cut the middle worst fall to %s from %s after 2010, with return for the risk %.2f against %.2f." % (fall(r["long_flat"]["test"]["mdd"][0]), fall(r["long_flat"]["test"]["mdd"][1]), r["long_flat"]["test"]["sharpe"][0], r["long_flat"]["test"]["sharpe"][1])), "xmom", does="the signal trend funds use"),
        T("momyoy", "Momentum change on a year", "Momentum and carry", q + "s-score", QT, quant("record_more", "momyoy"), "xmomy", does="is the trend gaining or losing strength"),
        T("spryoy", "Price spread change on a year", "Momentum and carry", q + "s-score", QT, quant("record_more", "spryoy"), "xspry", does="halves the position when bars widen"),
        T("volyoy", "Volume change on a year", "Momentum and carry", q + "s-score", QT, quant("record_more", "volyoy", lambda r: "Rising volume with a rising price beat the average by %.1f points in the next 3 months after 2010 but only %.1f before, too uneven to rely on." % (r["confirm"]["test"]["edge"], r["confirm"]["train"]["edge"])), "xvoly", does="does volume confirm the price"),

        T("vmq", "Value + momentum + quality blend", "Picks", "/pick-models.html#s-stocks", PM, pick("vmq"), "xpick", links=["/pick-models.html#s-today"], does="ranks S&P 500 stocks"),
        T("bond", "Government bonds: carry + value + momentum", "Picks", "/pick-models.html#s-bond", PM, pick("bond"), does="ranks countries' bonds"),
        T("theme", "Hottest themes", "Picks", "/theme-heat.html", "data/theme-heat.json", path_verdict("record.verdict", None, theme_cmp, "record.judged.t"), links=["/theme-heat.html#s-map", "/theme-heat.html#s-etfs", "/theme-heat.html#s-stocks", "/theme-heat.html#s-record", "/theme-heat.html#s-today"], does="the five themes gaining the most"),
        T("best", "Best trades", "Picks", "/best-trades.html", "data/best-trades.json", best_trades, does="one short list from the proven pickers"),
        T("ways", "Ways to invest: market lists", "Picks", "/ways-in.html", WI, ways, links=["/ways-in.html#s-scan", "/ways-in.html#s-board", "/ways-in.html#s-record"], does="every way into a market, the best one, and where markets stand"),
        T("boomsigns", "Booms and busts ahead: industries", "Picks", "/boom-signs.html", BS, boomsigns, links=["/boom-signs.html#s-all", "/boom-signs.html#s-stocks", "/boom-signs.html#s-test"], does="scores every industry on orders, prices, room, customers and sales"),
        T("explosive", "Most explosive stocks", "Picks", "/explosive.html", XP, explosive, links=["/explosive.html#s-list", "/explosive.html#s-moving", "/explosive.html#s-test"], does="names whose pumps and dumps run the furthest"),
        T("fallen", "Fallen giants: falls, squeezes, double bottoms", "Picks", "/fallen-giants.html", FG, fallen, links=["/fallen-giants.html#s-list", "/fallen-giants.html#s-news", "/fallen-giants.html#s-test"], does="finds big names far under their highs"),
        T("crypto_rules", "Bitcoin trend rules", "Timing", "/crypto-strategies.html", CX, crypto_rules, links=["/crypto-strategies.html#s-now", "/crypto-strategies.html#s-grow", "/crypto-strategies.html#s-mix", "/crypto-desk.html"], does="when to hold Bitcoin and when to stand aside"),
        T("crypto_dom", "Dominance and altseason", "Timing", "/crypto-dominance.html", "data/crypto-dominance.json", crypto_signs("dominance and altseason"), links=["/crypto-dominance.html#s-alt", "/crypto-dominance.html#s-test"], does="Bitcoin, stablecoins or the other coins"),
        T("crypto_miners", "Bitcoin miners giving up", "Timing", "/crypto-miners.html", "data/crypto-miners-desk.json", crypto_signs("miner"), links=["/crypto-miners.html#s-test"], does="miners selling and switching off"),
        T("crypto_flows", "Huge transfers into exchanges", "Timing", "/crypto-miners.html#s-flow", "data/crypto-transfers.json", crypto_signs("Bitcoin transfer", "coins.BTC.tests"), does="coins sent to be sold"),
        T("crypto_options", "Dear and cheap options", "Timing", "/crypto-options.html", "data/crypto-options-desk.json", crypto_signs("option", "coins.BTC.tests"), links=["/crypto-options.html#s-test"], does="what Bitcoin options cost"),
        T("crypto_funds", "Bitcoin fund money", "Timing", "/crypto-funds.html", "data/crypto-funds.json", crypto_signs("fund", "coins.BTC.tests"), links=["/crypto-funds.html#s-test"], does="money in and out of the US Bitcoin funds"),
        T("crypto_funding", "Crowded crypto bets", "Timing", "/crypto-funding.html", "data/crypto-funding-map.json", crypto_signs("funding", "tests"), links=["/crypto-funding.html#s-test"], does="what leveraged buyers pay to stay in"),
        T("crypto_ether", "Ether signs", "Timing", "/ether-desk.html", "data/ether-desk.json", crypto_signs("Ether", "tests"), links=["/ether-desk.html#s-test"], does="staking, supply, use and value of Ether"),
        T("crypto_mood", "Crypto fear and greed", "Timing", "/crypto-mood.html", "data/crypto-mood.json", crypto_signs("mood", "tests"), links=["/crypto-mood.html#s-test"], does="buying Bitcoin when others are afraid"),
        T("crypto_cycle", "Many cycle signals at once", "Timing", "/crypto-cycle.html", "data/bitcoin-cycle.json", crypto_signs("cycle", "tests"), links=["/crypto-cycle.html#s-test"], does="buying Bitcoin when the famous bottom signals are on"),
        T("crypto_holders", "What Bitcoin holders do", "Timing", "/crypto-holders.html", "data/bitcoin-holders.json", crypto_signs("holder", "tests"), links=["/crypto-holders.html#s-test"], does="holders under water, selling at a loss or adding coins"),
        T("crypto_chains", "Growth of DeFi", "Timing", "/crypto-chains.html", "data/crypto-chains.json", crypto_signs("DeFi", "tests"), links=["/crypto-chains.html#s-test"], does="buying Bitcoin when money, trading or bets on chains grow"),
        T("crypto_exch", "Coins leaving exchanges", "Timing", "/crypto-exchanges.html", "data/crypto-exchanges.json", crypto_signs("exchange", "tests"), links=["/crypto-exchanges.html#s-test"], does="buying Bitcoin when coins leave exchanges or stablecoins pile up there"),
        T("crypto_picks", "Picking coins", "Picks", "/crypto-strategies.html#s-picks", CX, crypto_picks, links=["/crypto-screener.html"], does="twelve ways to choose coins"),
        T("finder", "Opportunity finder", "Picks", "/opportunity-finder.html", OF, finder, links=["/opportunity-finder.html#s-now", "/opportunity-finder.html#s-methods"], does="big upside, small downside setups"),
        T("rb_assets", "Regime board: asset classes", "Picks", "/regime-board.html", "data/regime-board.json", edge_level("edge.assets", "words"), links=["/regime-board.html#s-test"], does="best assets for today's regime"),
        T("rb_etfs", "Regime board: ETFs", "Picks", "/regime-board.html", "data/regime-board.json", edge_level("edge.etfs", "words"), does="best funds for today's regime"),
        T("rb_ind", "Regime board: industries", "Picks", "/regime-board.html", "data/regime-board.json", edge_level("edge.industries", "words"), does="best industries for today's regime"),
        T("rb_sec", "Regime board: sectors", "Picks", "/regime-board.html", "data/regime-board.json", edge_level("edge.sectors", "words"), does="best sectors for today's regime"),
        T("rb_stk", "Regime board: S&P 500 stocks", "Picks", "/regime-board.html", "data/regime-board.json", edge_level("edge.stocks", "words"), does="best stocks for today's regime"),
        T("ap_stk", "Asset picker: stocks", "Picks", "/asset-picker.html#s-stocks", "data/asset-picker.json", edge_level("edge.stocks", "text"), links=["/asset-picker.html"], does="stock screen by score"),
        T("ap_ast", "Asset picker: asset classes", "Picks", "/asset-picker.html#s-assets", "data/asset-picker.json", edge_level("edge.assets", "text"), does="every asset class ranked"),
        T("ap_etf", "Asset picker: funds", "Picks", "/asset-picker.html#s-funds", "data/asset-picker.json", edge_level("edge.funds", "text"), does="fund scorecard"),
        T("fortress", "Fortress coil", "Picks", "/fortress.html", "data/fortress.json", fortress, does="stocks that refuse to fall"),
        T("katlin", "Katlin buy desk", "Picks", "/katlin.html", "data/katlin.json", katlin, does="bottoms with big upside"),
        T("statarb", "Pairs and baskets scanner", "Picks", "/stat-arb.html", "data/stat-arb.json", pairs, links=["/stat-arb.html#s-heat"], does="stretched pairs that may snap back"),

        T("score", "Combined score", "Score and decisions", "/combined-score.html", CS, path_verdict("record.verdict", lambda d: "Holding the best-scored third of markets.", combined, "record.test.ic_t"), "xscore", links=["/combined-score.html#s-today", "/combined-score.html#s-board", "/combined-score.html#s-record", "/combined-score.html#s-tools"], does="one 0 to 100 read per market"),
        T("replica", "Trend fund replica", "Score and decisions", "/combined-score.html#s-trend", CS, replica, does="copies what trend funds hold"),
        T("cs_stocks", "Combined score: S&P 500 stocks", "Score and decisions", "/combined-score.html#s-stocks", CS, path_verdict("stocks.verdict", lambda d: "The stock version of the score did not reliably beat holding all members in both halves." if norm(get(d, "stocks.verdict")) == "none" else ""), does="the same score on single stocks"),
        T("drift", "Earnings surprise drift", "Score and decisions", "/combined-score.html#s-earn", CS, path_verdict("earnings.verdict", lambda d: "The best surprises made %s a year against %s for the worst after 2010, but %s against %s in 1996-2010." % tuple(pct(get(d, "earnings.%s.cagr" % k), 1, 100) for k in ("test.top", "test.bottom", "train.top", "train.bottom"))), does="stocks that beat estimates keep rising"),
        T("onoff", "Risk on, risk off", "Score and decisions", "/risk-on-off.html", RO, onoff, links=["/risk-on-off.html#s-votes", "/risk-on-off.html#s-crises", "/risk-on-off.html#s-record"], does="28 metrics that held up in 1998, 2008 and 2020 vote on whether to hold risk"),
        T("rv_risk", "Regime verdict: risk on or off", "Score and decisions", "/regime-verdict.html", RV, path_verdict("axes.0.verdict", None, risk_timing), "xrgm", links=["/regime-verdict.html#s-today"], does="one call from every engine"),
        T("rv_infl", "Regime verdict: inflation", "Score and decisions", "/regime-verdict.html#s-axes", RV, axis("inflation"), does="inflation rising or falling"),
        T("rv_growth", "Regime verdict: growth", "Score and decisions", "/regime-verdict.html#s-axes", RV, axis("growth"), does="growth speeding up or slowing"),
        T("rv_liq", "Regime verdict: liquidity", "Score and decisions", "/regime-verdict.html#s-axes", RV, axis("liquidity"), does="money easier or tighter"),
        T("rv_credit", "Regime verdict: credit", "Score and decisions", "/regime-verdict.html#s-axes", RV, axis("credit"), does="credit better or worse"),
        T("rv_rates", "Regime verdict: rates", "Score and decisions", "/regime-verdict.html#s-axes", RV, axis("rates"), does="rates up or down"),
        T("rv_dollar", "Regime verdict: dollar", "Score and decisions", "/regime-verdict.html#s-axes", RV, axis("dollar"), does="dollar up or down"),
        T("decide", "Final decisions: S&P 500", "Score and decisions", "/decisions.html", DD, topic("spy"), links=["/decisions.html#s-today", "/decisions.html#s-overall", "/decisions.html#s-glance", "/decisions.html#s-topics"], does="one graded call from every engine"),
        T("bc_market", "Buy checklist: market rules", "Score and decisions", "/buy-check.html#s-macro", BC, path_verdict("record.lean.verdict", None, lean_switch), links=["/buy-check.html", "/buy-check.html#s-verdict"], does="is the market safe to buy into"),
        T("bc_asset", "Buy checklist: asset rules", "Score and decisions", "/buy-check.html#s-asset", BC, asset_rule("lean"), links=["/buy-screener.html", "/buy-screener.html#s-list"], does="does the asset itself fit"),
        T("sell", "Sell rules", "Score and decisions", "/sell.html", "data/sell-rules.json", sell, links=["/sell.html#s-board"], does="stops, trend breaks, targets"),
        T("sigcard", "Signal scorecard", "Score and decisions", "/signal-scorecard.html", "data/signal-scorecard.json", scorecard, does="how every live signal did"),
        T("brain", "Rules from your notes", "Score and decisions", "/brain-check.html", "data/brain-check.json", brain, does="your own rules, tested"),

        T("crisis", "Crisis score", "Warnings", "/crisis-score.html", "data/crisis-score.json", crisis, does="market stress on one line"),
        T("unwind", "Carry unwind gauge", "Warnings", "/carry-trade.html", "data/carry-trade.json", carry_unwind, links=["/carry-trade.html#s-heat"], does="warns before carry trades blow up"),
        T("betalead", "High beta against leaders", "Warnings", "/chart.html", "data/beta-leaders.json", beta, "xbeta", does="risky stocks running while leaders rest"),
        T("ddwarn", "Default-risk warning", "Warnings", "/pick-models.html#s-risk", PM, default_risk, does="flags stocks with the highest odds of a crash month"),

        T("rrg", "Rotation graph quadrants (RRG)", "Turns and cycles", "/chart.html?fn=RRG", QT, rrg_record, does="maps where strength moves between sectors, funds and markets"),
        T("industry", "Strong and weak industries", "Turns and cycles", "/industry-cycle.html", "data/industry-cycle.json", industry, does="which industries boom or bust next"),
        T("trendturns", "Trend turns breadth", "Turns and cycles", "/trend-turns.html", "data/trend-turns.json", turns_breadth, links=["/trend-turns.html#s-test"], does="who is turning up or down"),
        T("outlook", "Return outlook", "Turns and cycles", "/return-outlook.html", "data/return-outlook.json", outlook, does="S&P 500 return over the next year"),
        T("surprise", "Economic surprise index", "Turns and cycles", "/economic-surprise.html", "data/surprise-index.json", surprise, does="is data beating forecasts"),
        T("eps", "Earnings breadth", "Earnings", "/earnings-growth.html#s-breadth", EG, gauge("breadth_level"), "xeps", does="how many companies are growing earnings"),
        T("beatrate", "Beat rate rising", "Earnings", "/earnings-growth.html#s-gauges", EG, gauge("beat_trend"), does="are more companies beating"),
        T("dxy", "Dollar index falling or calm", "Earnings", "/earnings-growth.html#s-dxy", EG, gauge("dxy"), "xdxy", does="a strong dollar weighs on profits abroad"),
        T("epsaccel", "Earnings growth speeding up", "Earnings", "/earnings-growth.html#s-eps", EG, gauge("eps_accel"), does="is profit growth accelerating"),
        T("erp", "Earnings yield over the 10-year", "Earnings", "/earnings-growth.html#s-gauges", EG, gauge("erp"), does="are stocks cheap next to bonds"),

        # 2026-12-23 Bloomberg rounds (Khalid, Dec 23 16:53 UTC): records kept by the engines with the strict test itself
        T("fcback", "Energy futures backwardation", "Timing", "/futures-curves.html#s-record", FC, strict_rec("record.equal", "all four energy contracts held"),
          does="holds crude, heating oil, gasoline and gas only while the nearest contract is above the next"),
        T("fcstock", "Energy stocks below their 5-year average", "Timing", "/futures-curves.html#s-record", FC, strict_rec("record.stocks_equal", "the energy contracts held"),
          does="holds an energy contract while its weekly stocks are below the 5-year average"),
        T("ddavoid", "Leave out companies that must borrow again", "Picks", "/debt-due.html#s-record", DDUE, strict_rec("record.avoid", "every S&P 500 member"),
          does="drops members whose cash and a year of cash flow do not cover the debt due within a year"),
        T("ddcredit", "Leave them out only while credit spreads widen", "Picks", "/debt-due.html#s-record", DDUE, strict_rec("record.avoid_credit", "every S&P 500 member"),
          does="the same, only while Baa spreads are above their own past year"),
        T("vbcheap", "Cheapest against its own ten years", "Picks", "/value-bands.html#s-record", VB, strict_rec("record.cheap", "every S&P 500 member"),
          does="holds members whose P/E, P/S and P/FCF sit in the cheapest fifth of their own ten years"),
        # 2026-12-24 who is buying (Khalid, Dec 24 00:10 UTC), on names and prices as they were (Sharadar)
        T("wbclus", "Two or more insiders buying, S&P 500", "Picks", "/who-buys.html#s-record", WB, strict_rec("record.cluster", "every S&P 500 member"),
          does="holds members where two or more officers or directors bought in three months"),
        T("wball", "Two or more insiders buying, every company", "Picks", "/who-buys.html#s-record", WB, strict_rec("record.cluster_all", "every US company over $300M"),
          does="the same rule among all US companies worth $300 million or more"),
        T("wbarr", "Big funds arriving", "Picks", "/who-buys.html#s-record", WB, strict_rec("record.arriving", "every S&P 500 member"),
          does="holds the fifth whose share of 13F fund holders grew most over a year"),
        T("mendgap", "Month-end trade back between stocks and bonds", "Timing", "/flow-dates.html#s-pattern", FD, strict_rec("record.strict", "a plain 60/40 mix"),
          does="holds more stocks for a month's last five sessions after they lagged Treasuries, fewer after they led"),
        T("folio", "Portfolio", "Allocation", "/portfolio-engine.html", "data/portfolio-engine.json", folio, links=["/portfolio-engine.html#s-sug", "/portfolio-engine.html#s-test"], does="weights, forecasts, scenarios and hedges for your own holdings"),
        T("builder", "Portfolio builder", "Allocation", "/portfolio-builder.html", "data/portfolio-builder.json", builder, links=["/portfolio-builder.html#s-test", "/combined-score.html#s-alloc"], does="risk parity and risk budgets"),
    ]
    seen = {t["id"] for t in out}
    for mid, name in (("bond_mom", "Government bonds: momentum"), ("high52", "Near the 52-week high"), ("lowbeta", "Low beta"), ("def", "Defensive blend"), ("com_val", "Commodity value"),
                      ("resmom", "Residual momentum"), ("indmom", "Industry momentum"), ("nsi", "Net share issuance"), ("agr", "Asset growth"), ("magic", "Magic formula"),
                      ("qmj", "Quality minus junk"), ("sector", "Sector rotation"), ("gem", "Dual momentum"), ("country", "Country value + momentum"), ("com_mom", "Commodity momentum"),
                      # hedge fund tools batch 4 (2026-12-22)
                      ("dd", "Distance to default"), ("lowvol", "Low volatility"), ("lowcorr", "Betting against correlation"), ("lowdbeta", "Low downside beta"),
                      ("lowivol", "Low idiosyncratic volatility"), ("season", "Same-month seasonality"), ("annprem", "Earnings-month premium"),
                      ("gpa", "Gross profitability"), ("strev", "Short-term reversal")):
        href = {"bond_mom": "s-bond", "com_val": "s-commodity", "com_mom": "s-commodity", "sector": "s-etf", "gem": "s-etf", "country": "s-country"}.get(mid, "s-score")
        assert mid not in seen
        out.append(T("pm_" + mid, "Picking model: " + name, "Picks", "/pick-models.html#" + href, PM, pick(mid), does="ranks its group and holds the best"))
    for tid, name in (("qqq", "Nasdaq 100"), ("efa", "Developed markets"), ("eem", "Emerging markets"), ("bonds", "Long Treasuries"), ("gold", "Gold"), ("oil", "Crude oil"),
                      ("copper", "Copper"), ("btc", "Bitcoin"), ("sectors", "US sectors")):
        out.append(T("dd_" + tid, "Final decisions: " + name, "Score and decisions", "/decisions.html#s-topics", DD, topic(tid), kind="rule"))
    for rid, name in (("spx", "S&P 500 trend"), ("dxy", "Dollar"), ("credit", "Credit spreads"), ("junk", "Junk bonds"), ("angel", "Fallen angels"), ("rates", "Rates"), ("fed", "Fed policy"),
                      ("repo", "Repo market"), ("fails", "Fails to deliver"), ("infl", "Inflation"), ("ciss", "Euro area stress"), ("world", "World stocks"), ("lei", "Leading indicators"),
                      ("cycle", "Business cycle"), ("mfg", "Manufacturing"), ("jobs", "Jobs"), ("crisis", "Crisis score"), ("gate", "All rules together")):
        out.append(T("bm_" + rid, "Buy rule: " + name, "Buy checklist rules", "/buy-check.html#s-macro", BC, macro_rule(rid), kind="rule"))
    for rid, name in (("own", "Own trend"), ("base", "Base breakout"), ("resil", "Resilience"), ("ath", "50% or more under its record high"), ("tech", "Technicals"), ("sr3m", "At a 3-month support or resistance level"), ("theme", "Hot theme")):
        out.append(T("ba_" + rid, "Asset rule: " + name, "Buy checklist rules", "/buy-check.html#s-asset", BC, asset_rule(rid), kind="rule"))
    for mid, name in (("cheap_opt", "Cheap options"), ("analog", "Similar past setups"), ("trend", "Uptrend with calm volatility"), ("ml", "Machine learning odds"), ("washout", "Washout"),
                      ("drawdown", "Deepest fall in 5 years"), ("cot_short", "Speculators most short"), ("fear", "Fearful market"), ("vol_spike", "Volatility spike"), ("carry", "Pays you to hold"), ("value", "Cheap on its own history")):
        out.append(T("of_" + mid, "Setup: " + name, "Opportunity setups", "/opportunity-finder.html#s-methods", OF, method(mid), kind="rule"))
    return out


# tools on his menus that nobody has tested yet: labelled so, never called failures
UNTESTED = [
    ("alarm", "Alarm board", "Warnings", "/alarm-board.html", "It shows its line through past crises, but no rule has been tested on it."),
    ("canaries", "Canaries", "Warnings", "/canaries.html", "Its canaries are counted against past falls, but no buy or sell rule has been tested."),
    ("gamma", "Dealer gamma", "Warnings", "/dealer-gamma.html", "Free options history is too short to test."),
    ("riskeng", "Risk engine", "Risk", "/risk-engine.html", "It measures a portfolio's risk; it is not a signal to test."),
    ("riskmap", "Risk map", "Risk", "/regime-map.html", "It shows what is booming or falling today; nothing tested."),
    ("rrmeter", "Risk versus reward meter", "Allocation", "/risk-reward.html", "Its odds are simulated from past moves; the ranking has not been tested."),
    ("stratport", "Strategy portfolio", "Allocation", "/strategy-portfolio.html", "Too few finished trades to judge any strategy yet."),
    ("provenport", "Proven-edge portfolio", "Allocation", "/proven-portfolio.html", "Still provisional: its live record is too short to judge."),
    ("sysflows", "Systematic flows", "Allocation", "/systematic-flows.html", "It estimates what funds hold; no trading rule has been tested."),
    ("factor", "Factor model", "Picks", "/factor-model.html", "It explains returns; no picking rule has been tested on it."),
    ("crowding", "Hedge fund crowding", "Picks", "/hf-crowding.html", "Holdings are shown as filed; no rule has been tested."),
    ("footprint", "Smart money footprints", "Picks", "/smart-money-footprints.html", "Its signals are being graded live; no long test exists."),
    ("events", "Event-driven desk", "Picks", "/event-desk.html", "Deal odds come from filings; no trading rule has been tested."),
    ("topsig", "Top signals", "Score and decisions", "/top-signals.html", "A daily list of engine signals; no test of the list itself."),
    ("rotation", "Rotation radar", "Turns and cycles", "/rotation-radar.html", "No test exists for its scores."),
    ("gbc", "Global business cycle", "Turns and cycles", "/global-cycle.html", "It describes the cycle; no trading rule has been tested."),
    ("recession", "Global recession odds", "Turns and cycles", "/global-recession.html", "Its odds are marked research only until they are tested."),
    ("bottom", "Bottom desk", "Turns and cycles", "/bottom.html", "It counts how past bottoms went, but not against the S&P 500."),
    ("thrust", "Breadth thrust", "Turns and cycles", "/breadth-thrust.html", "Only five past cases, too few to judge."),
    ("regimeq", "Growth and inflation regime", "Turns and cycles", "/regime.html", "It names the quadrant; the quadrant itself has not been tested."),
]


def read_all(docs, studies, prev=None):
    """-> list of tools with verdicts. docs: key -> parsed document (None = could not be read)."""
    old = {t.get("id"): t for t in (prev or {}).get("tools") or []}
    out, missing = [], []
    for t in tools():
        d = docs.get(t["doc"])
        r = None
        if isinstance(d, dict):
            try:
                r = t["read"](d)
            except (KeyError, TypeError, IndexError, ValueError, ZeroDivisionError, AttributeError):
                r = None
        row = {k: t[k] for k in ("id", "name", "family", "href", "icon", "links", "kind", "does")}
        row["from"] = t["doc"]
        if r is None:
            missing.append(t["id"])
            o = old.get(t["id"])
            if o:   # keep the last verdict that was read, and say how old it is
                row.update({k: o.get(k) for k in ("verdict", "said", "record", "cmp", "basis", "as_of")})
                row["stale"] = True
            else:
                row.update(verdict="untested", said=None, record="Its record could not be read today.", cmp=None, basis="engine", as_of=None, stale=True)
        else:
            row.update(verdict=norm(r["raw"]), said=str(r["raw"]), record=" ".join(r["text"].split()), cmp=r["cmp"], basis=r["basis"], as_of=str(d.get("as_of") or d.get("generated_at") or d.get("generated") or "")[:10] or None)
        out.append(row)
    for s in studies:
        out.append({"id": s["id"], "name": s["name"], "family": s["family"], "href": "/chart.html", "icon": s["icon"], "links": [], "kind": "tool", "does": s["does"], "from": s["module"],
                    "verdict": norm(s["verdict"]), "said": s["verdict"], "record": s["record"], "cmp": s.get("cmp"), "basis": "study", "as_of": s["as_of"]})
    for i, name, fam, href, why in UNTESTED:
        out.append({"id": i, "name": name, "family": fam, "href": href, "icon": None, "links": [href], "kind": "tool", "does": "", "from": None,
                    "verdict": "untested", "said": None, "record": why, "cmp": None, "basis": "none", "as_of": None})
    for r in out:
        r["group"] = GROUP[r["verdict"]]
        try:
            st = TS.summary(r, docs)
        except (KeyError, TypeError, IndexError, ValueError, ZeroDivisionError, AttributeError):
            st = None
        if st:
            r["strict"] = st
    rank = {v: i for i, v in enumerate(ORDER)}
    pos = {r["id"]: i for i, r in enumerate(out)}
    out.sort(key=lambda r: (r["kind"] != "tool", rank[r["verdict"]], pos[r["id"]]))
    return out, missing


def link_map(rows):
    """page address -> group, for menus. An address several tools share is labelled only when they agree on the group; a mixed page gets
    its best group with mixed: true, so a menu can leave it among the pages instead of calling it proven."""
    by = {}
    for r in rows:
        if r["kind"] != "tool":
            continue
        for h in r["links"]:
            if h != "/chart.html":
                by.setdefault(h, []).append(r)
    out = {}
    rank = {v: i for i, v in enumerate(ORDER)}
    for h, rs in by.items():
        vs = sorted({r["verdict"] for r in rs}, key=rank.get)
        gs = {GROUP[v] for v in vs}
        n = {}
        for r in rs:
            n[r["verdict"]] = n.get(r["verdict"], 0) + 1
        out[h] = {"v": vs[0], "g": GROUP[vs[0]], "n": n}
        if len(gs) > 1:
            out[h]["mixed"] = True
    return out


def changes(rows, prev, today, keep=60):
    log = [x for x in (prev or {}).get("changes") or [] if isinstance(x, dict)]
    old = {t.get("id"): t for t in (prev or {}).get("tools") or []}
    new = []
    for r in rows:
        o = old.get(r["id"])
        if o and o.get("verdict") and o["verdict"] != r["verdict"] and not r.get("stale"):
            new.append({"date": today, "id": r["id"], "name": r["name"], "from": o["verdict"], "to": r["verdict"]})
    return (new + log)[:keep]


def bench(docs):
    """the S&P 500 held, first in every list: the plain alternative each tool has to beat"""
    s = get(docs.get(QT) or {}, "record_more.vrp.spx") or {}
    a, b = side(get(s, "train.hold")), side(get(s, "test.hold"))
    if not b:
        return None
    return {"name": "S&P 500, bought and held", "early": a, "late": b, "periods": ["1996-2010", "2011-2026"], "from": QT}


def build(docs, studies, prev, now):
    rows, missing = read_all(docs, studies, prev)
    tested = sum(1 for r in rows if r["kind"] == "tool" and r["verdict"] in ("edge", "weak", "none", "risk"))
    luck = {"tests": tested, "by_chance": round(tested * 0.5 * math.erfc(2 / math.sqrt(2)), 1), "t": 2.0}
    today = now[:10]
    heads = [r for r in rows if r["kind"] == "tool"]
    count = {v: sum(1 for r in heads if r["verdict"] == v) for v in ORDER}
    rules = {v: sum(1 for r in rows if r["kind"] == "rule" and r["verdict"] == v) for v in ORDER}
    icons = {r["icon"]: {"v": r["verdict"], "g": r["group"], "id": r["id"]} for r in rows if r["icon"]}
    return {"engine": "justhodl-tool-verdicts", "version": VERSION, "generated_at": now, "as_of": today,
            "headline": "%d tools are proven, %d cut risk, %d moved to reference and %d were never tested." % (
                count["edge"], count["risk"], count["weak"] + count["none"], count["untested"]),
            "bench": bench(docs), "counts": count, "rule_counts": rules,
            "groups": {"proven": count["edge"], "risk": count["risk"], "ref": count["weak"] + count["none"], "untested": count["untested"]},
            "order": ORDER, "labels": LABEL, "meaning": MEANING, "group_of": GROUP,
            "tools": rows, "icons": icons, "links": link_map(rows), "changes": changes(rows, prev, today),
            "missing": missing,
            "strict": {"headline": TS.headline(rows, luck), "counts": TS.counts(rows), "labels": TS.LABEL, "order": TS.ORDER, "luck": luck,
                       "costs": "Stocks 0.25% a side to 2000, 0.10% 2001-2010, 0.05% from 2011; broad funds 0.10/0.05/0.03%; theme and country funds 0.15/0.10%; coins 0.50/0.25%.",
                       "bar": "Pass = still ahead of its field after costs in 2011 on with t 2 or more, a t of 3 on its whole record (Harvey, Liu and Zhu, 2016), and names as they were at the time."},
            "method": ["Each verdict is read every day from the tool's own record, so a tool changes group by itself when its test changes.",
                       "Most tools were set on 1996-2010 and judged on 2011 onward, years they had not seen.",
                       "Proven: it held up in both halves. Cuts risk: smaller falls without more return. Weak edge: a little help, or one half only. No edge: it did not beat the plain alternative. Not tested: no record yet, which is not a failure.",
                       "A past record is no promise: a proven tool can stop working, and it moves to reference when its own test says so.",
                       "The strict test beside each verdict re-runs picking rules after trading costs, flags tests that used today's names back in time, and asks for a t of 3 on the whole record, because some of %d tests pass by luck." % tested]}
