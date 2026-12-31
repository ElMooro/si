"""dd_build -- one graded final decision per topic from every engine, and one overall conclusion (pure Python, no I/O).

Khalid, 2026-12-21 14:45 UTC: "keep working on my system unifiying different data from different engines and pages to come with
with one unified decision is the main goal we should work on. Bcs we have different engines with different data but we need one
final decision that takes all the data from all the the different engines for that topic. Analyze them all , rank them based on
their importance and grade them all and finally come up with one final conclusion".

Topics:
  * seven macro topics (risk, growth, inflation, liquidity, credit, rates, dollar): the market regime verdict's calls and every
    reading behind them, read from its document (justhodl-regime-verdict tests them; nothing is recomputed here);
  * nine markets (US stocks, US tech, stocks outside the US, emerging markets, long Treasuries, gold, oil, copper, bitcoin):
    favor / neutral / avoid over the next 3 months from every engine reading with a monthly history (dd_assets);
  * US sectors: the combined score's ranking, top three against all of them.
Every engine that speaks to a topic is listed under it, ranked by importance and graded:
  A  proven      carries weight and still worked after 2010 (t-stat 2 or more since 2011)
  B  holds up    carries weight and still pointed the right way after 2010 (t-stat 1 or more), or its own engine's test found an edge
  C  faded       carries weight from 1996-2010 but weaker after 2010, or its own engine's test found it only cuts risk
  D  no edge     tested here, no weight (or its own engine's test found no edge)
  E  today only  no history to test, or the engine abstains from calls by design: shown, never counted
  F  stale       its document has not been written within its usual time
Importance: readings that carry weight in the call come first, then the rest; within each, grade, then weight, then the strength of
its record after 2010. Each topic's call is the weighted
average of its graded readings; the call itself is graded the same way from its own record after 2010.
"""
import math

import dd_assets as A
from dd_math import shift, pct_chg

VERSION = "1.3.0"
GRADE_ORDER = "ABCDEF"
GRADE_TEXT = {"A": "Proven: carries weight and still worked after 2010",
              "B": "Holds up: carries weight and still pointed the right way after 2010",
              "C": "Faded: weighted on its early record, weaker after 2010",
              "D": "No tested edge: shown, no weight",
              "E": "Today only: no history to test, or abstains by design",
              "F": "Stale: not written within its usual time"}
DECISION_GRADE = {"edge": "A", "cuts risk": "B", "weak edge": "C", "no edge": "D", "no tested reading": "E", "not enough history": "E"}
MACRO = [("risk", "Risk on or off"), ("growth", "Growth"), ("inflation", "Inflation"), ("liquidity", "Liquidity"),
         ("credit", "Credit"), ("rates", "Interest rates"), ("dollar", "US dollar")]
ASSET_LABEL = {"up": "Favor", "down": "Reduce", "mixed": "Neutral"}
LEAN_LABEL = {"up": "Leans up, no tested edge", "down": "Leans down, no tested edge", "mixed": "Neutral"}
COUNTED = ("A", "B", "C")          # a call whose own record after 2010 shows nothing is shown as a lean and moves no conclusion


def asset_label(c, grade, p):
    """the words for a market's call: a lean when its record shows no edge, and no "Reduce" when the market still beat bills most
    of the time after the same call."""
    if grade not in COUNTED:
        return LEAN_LABEL.get(c, "No tested reading")
    if c == "down" and p is not None and p > 0.5:
        return "Hold less than usual"
    return ASSET_LABEL.get(c, "No tested reading")


def _r(x, k=2):
    return None if x is None else round(x, k)


def grade_tested(w, train, test):
    if not train:
        return "E"
    if w and w > 0:
        t = (test or {}).get("t")
        if t is not None and t >= 2:
            return "A"
        if t is not None and t >= 1:
            return "B"
        return "C"
    return "D"


def grade_vote(w, falls):
    """a metric of the risk on, risk off engine: it votes when it warned of falls before 2011; how many of 100 lucky copies did as well
    since then sets the grade"""
    if not w:
        return "D"
    luck = ((falls or {}).get("late") or [None] * 3)[2]
    return "C" if luck is None or luck > 20 else ("A" if luck <= 5 else "B")


def grade_context(row, stale):
    if stale:
        return "F"
    if row.get("abstains"):
        return "E"
    v = (row.get("own") or {}).get("verdict")
    return {"edge": "B", "cuts risk": "C", "weak edge": "C", "no edge": "D"}.get(v, "E")


def _rank(rows):
    rows.sort(key=lambda r: (0 if (r.get("w") or 0) > 0 else 1, GRADE_ORDER.index(r["grade"]), -(r.get("w") or 0),
                             -abs(((r.get("test") or {}).get("t")) or 0), r["name"]))
    for i, r in enumerate(rows):
        r["rank"] = i + 1
    return rows


def _lean(z):
    return None if z is None else ("up" if z > 0.04 else ("down" if z < -0.04 else "flat"))


def _context_for(topic, ctx_rows, rv_engines, ages, limits):
    """the context rows leaning on this topic, graded; the regime verdict's own context engines count for macro topics and,
    through the risk call, for US stocks."""
    out = []
    pool = list(ctx_rows)
    for e in rv_engines or []:
        lean = dict(e.get("lean") or {})
        if "risk" in lean:
            lean.setdefault("spy", lean["risk"])
        pool.append({"engine": e.get("engine"), "page": e.get("page"), "read": e.get("read"), "lean": lean, "as_of": e.get("as_of"),
                     "doc": None, "abstains": bool(e.get("abstains")), "own": None})
    for r in pool:
        l = (r.get("lean") or {}).get(topic)
        if l is None:
            continue
        age = ages.get(r.get("doc")) if r.get("doc") else None
        lim = limits.get(r.get("doc"), 96.0) if r.get("doc") else 96.0
        stale = age is not None and age > lim
        g = grade_context(r, stale)
        out.append({"name": r["engine"], "source": r["engine"], "page": r.get("page"), "kind": "context", "w": 0.0, "z": None,
                    "lean": l, "read": r.get("read"), "as_of": r.get("as_of"), "grade": g, "grade_text": GRADE_TEXT[g],
                    "abstains": r.get("abstains"), "own": r.get("own"), "age_h": _r(age, 0), "train": None, "test": None, "pull": 0.0})
    return out


def _tally(rows):
    t = {"up": 0, "down": 0, "flat": 0}
    for r in rows:
        if r.get("lean") in t:
            t[r["lean"]] += 1
    return t


def macro_topics(rv, ctx_rows, ages, limits, rv_age):
    out = []
    stale_rv = rv_age is not None and rv_age > 48
    for tid, name in MACRO:
        ax = next((a for a in rv.get("axes") or [] if a.get("id") == tid), None)
        if not ax:
            continue
        legs = []
        for g in ax.get("legs") or []:
            gr = "F" if stale_rv else (grade_vote(g.get("w"), g["falls"]) if g.get("falls") else grade_tested(g.get("w"), g.get("train"), g.get("test")))
            legs.append({"name": g.get("name"), "source": g.get("source"), "page": (ax.get("by") or {}).get("page") or "/regime-verdict.html#s-axes", "kind": "tested",
                         "w": g.get("w") or 0.0, "z": g.get("z"), "raw": g.get("raw"), "lean": g.get("lean"), "pull": g.get("pull") or 0.0,
                         "train": g.get("train"), "test": g.get("test"), "grade": gr, "grade_text": GRADE_TEXT[gr]})
        ctx = _context_for(tid, ctx_rows, rv.get("engines"), ages, limits)
        rows = _rank(legs + ctx)
        v = ax.get("verdict") or "no tested reading"
        out.append({"id": tid, "name": name, "group": "Macro", "call": ax.get("call"), "label": ax.get("label"), "score": ax.get("score"),
                    "counted": DECISION_GRADE.get(v, "E") in COUNTED,
                    "p_up": ax.get("p_up"), "p_n": ax.get("p_n"), "p_any": ax.get("p_any"), "confidence": ax.get("confidence"), "agreement": ax.get("agreement"),
                    "year_ago": ax.get("year_ago"), "year_change": ax.get("year_change"), "month": ax.get("month"), "h": ax.get("h"),
                    "outcome": ax.get("outcome"), "verdict": v, "grade": DECISION_GRADE.get(v, "E"),
                    "record": {"train": ax.get("train"), "test": ax.get("test")}, "drivers": ax.get("drivers") or [],
                    "page": (ax.get("by") or {}).get("page") or "/regime-verdict.html#s-axes", "by": ax.get("by"), "engines": rows, "context_tally": _tally(ctx),
                    "counts": _counts(rows)})
    return out


def _counts(rows):
    c = {g: 0 for g in GRADE_ORDER}
    for r in rows:
        c[r["grade"]] += 1
    return {"engines": len(rows), "weighted": sum(1 for r in rows if (r.get("w") or 0) > 0), "by_grade": c,
            "abstain": sum(1 for r in rows if r.get("abstains")), "context": sum(1 for r in rows if r.get("kind") == "context")}


def asset_topic(b, ctx_rows, rv_engines, ages, limits, end):
    a = b["asset"]
    now_m = b["now_m"]
    rows = []
    for g in b["legs"]:
        z = g["z"].get(now_m) if now_m else None
        gr = grade_tested(g["w"], g.get("train"), g.get("test"))
        rows.append({"name": g["name"], "source": g["source"], "page": g["page"], "kind": "tested", "w": g["w"], "z": _r(z, 2),
                     "raw": _r(g["s"].get(now_m), 3) if now_m else None, "lean": _lean(z),
                     "pull": _r(g["w"] * z, 3) if (z is not None and g["w"] > 0) else 0.0,
                     "train": g.get("train"), "test": g.get("test"), "grade": gr, "grade_text": GRADE_TEXT[gr]})
    ctx = _context_for(a["id"], ctx_rows, rv_engines if a["id"] == "spy" else [], ages, limits)
    rows = _rank(rows + ctx)
    s = b["score"]
    c = A.call_of(s) if s is not None else "none"
    p = b["p_up"]
    conf = None if p is None else (p if c == "up" else (1 - p if c == "down" else max(p, 1 - p)))
    weighted = [r for r in rows if (r.get("w") or 0) > 0 and r.get("z") is not None]
    agree = None
    if len(weighted) >= 3 and s is not None and c != "mixed":
        wt = sum(r["w"] for r in weighted)
        same = sum(r["w"] for r in weighted if (r["z"] > 0) == (s > 0) and r["z"] != 0)
        agree = round(100.0 * same / wt) if wt else None
    sc = b["res"]["score"]
    prev = sc.get(shift(now_m, -12)) if now_m else None
    drivers = sorted([r for r in rows if r["kind"] == "tested" and (r.get("w") or 0) > 0 and r.get("z") is not None], key=lambda r: -abs(r["pull"]))[:4]
    # what followed months with today's call, every year with a record, and the market's swing: reward for the risk
    y = b["y"]
    same = [y[m] for m in b["months"] if m >= b["test_from"] and m in sc and m in y and A.call_of(sc[m]) == c]
    exp3 = sum(same) / len(same) if same else None
    rr = (exp3 / b["vol3"]) if (exp3 is not None and b["vol3"]) else None
    px = b["px"]
    last_m = max(px)
    r3 = (px[last_m] / px[shift(last_m, -3)] - 1) * 100 if px.get(shift(last_m, -3)) else None
    r12 = (px[last_m] / px[shift(last_m, -12)] - 1) * 100 if px.get(shift(last_m, -12)) else None
    tm = b["timing"]
    v = b["verdict"]
    grade = DECISION_GRADE.get(v, "E")
    return {"id": a["id"], "name": a["name"], "short": a["short"], "group": "Markets", "cls": a["cls"], "call": c,
            "label": asset_label(c, grade, p), "counted": grade in COUNTED, "score": _r(s, 3), "p_up": _r(p * 100, 1) if p is not None else None,
            "p_n": (((b["res"]["test"] or {}).get("up_after") or {}).get(c) or {}).get("n"), "p_any": (b["res"]["test"] or {}).get("base_up"),
            "confidence": _r(conf * 100, 0) if conf is not None else None, "agreement": agree, "year_ago": _r(prev, 3),
            "year_change": _r(s - prev, 3) if (s is not None and prev is not None) else None, "month": now_m, "h": A.H,
            "outcome": "%s return over 3-month bills in the next 3 months" % a["short"], "verdict": v, "grade": grade,
            "record": {"train": b["res"]["train"], "test": b["res"]["test"], "timing": tm, "train_years": list(b["train"]), "test_from": b["test_from"]},
            "expected_3m": _r(exp3, 2), "vol_3m": _r(b["vol3"], 2), "reward_risk": _r(rr, 2), "n_same": len(same), "r3m": _r(r3, 1), "r12m": _r(r12, 1),
            "drivers": [{"name": d["name"], "source": d["source"], "lean": d["lean"], "pull": d["pull"]} for d in drivers],
            "page": a["page"], "engines": rows, "context_tally": _tally(ctx), "counts": _counts(rows)}


def sector_topic(sec, ctx_rows, ages, limits):
    ctx = _rank(_context_for("sectors", ctx_rows, [], ages, limits))
    rec = sec["record"]
    v = sec["verdict"]
    top = [r for r in sec["now"] if r["call"] == "up"]
    bot = [r for r in sec["now"] if r["call"] == "down"]
    counted = DECISION_GRADE.get(v, "E") in COUNTED
    label = (("Favor " if counted else "Top ranked, no tested edge: ") + ", ".join(r["name"] for r in top)) if top else "No ranking today"
    rows = [{"name": "Combined score ranking of US sectors", "source": "combined score", "page": "/combined-score.html#s-today", "kind": "tested",
             "w": 1.0 if v != "no edge" else 0.0, "z": None, "lean": "flat", "pull": 0.0, "train": rec.get("train"), "test": rec.get("test"),
             "grade": {"edge": "A", "weak edge": "B"}.get(v, "D"), "grade_text": GRADE_TEXT[{"edge": "A", "weak edge": "B"}.get(v, "D")]}]
    rows = _rank(rows + ctx)
    return {"id": "sectors", "name": "US sectors", "group": "Sectors", "call": "rank", "label": label, "counted": counted, "score": None,
            "verdict": v, "grade": DECISION_GRADE.get(v, "E"), "record": rec, "board": sec["now"],
            "favor": [r["name"] for r in top], "avoid": [r["name"] for r in bot],
            "outcome": "Top %d sectors by combined score against all sectors over the next month" % sec["top"],
            "page": "/combined-score.html#s-today", "engines": rows, "context_tally": _tally(ctx), "counts": _counts(rows)}


def conclusion(topics, rv):
    T = {t["id"]: t for t in topics}
    risk, spy = T.get("risk") or {}, T.get("spy") or {}
    # only calls that showed an edge after 2010 set the stance; the others are named as leans
    rc, sc = (t.get("call") if t.get("counted") else None for t in (risk, spy))
    if rc is None and sc is None:
        stance, stxt = "No tested call on stocks", "keep your usual stock weight"
    elif rc == "up" and sc == "up":
        stance, stxt = "Offensive", "hold a full stock weight"
    elif rc == "down" and sc == "down":
        stance, stxt = "Defensive", "hold less in stocks than usual"
    elif "down" in (rc, sc):
        stance, stxt = "Cautious", "keep stocks below a full weight"
    elif "up" in (rc, sc):
        stance, stxt = "Balanced, leaning in", "hold a normal stock weight"
    else:
        stance, stxt = "Balanced", "hold a normal stock weight"
    mk = [t for t in topics if t.get("group") == "Markets"]
    # best reward for the risk: what followed today's call for each market, over its 3-month swing; S&P 500 shown first elsewhere
    ranked = sorted(mk, key=lambda t: (-(t.get("reward_risk") if t.get("reward_risk") is not None else -9), t["name"]))
    favor = [t for t in ranked if t["call"] == "up" and t.get("counted")]
    avoid = [t for t in sorted(mk, key=lambda t: t["score"] if t.get("score") is not None else 0) if t["call"] == "down" and t.get("counted")]
    leans = [t for t in [risk] + mk if t.get("call") in ("up", "down") and not t.get("counted")]
    head = rv.get("headline") or {}
    trusted = [t for t in topics if t.get("grade") in ("A", "B")]
    parts = ["%s: %s." % (stance, stxt[:1].upper() + stxt[1:])]
    if rc is None and sc is None and (risk.get("call") or spy.get("call")):
        parts.append("The market regime says %s and the S&P 500 score leans %s, but neither has beaten simply holding stocks since 2011." % (
            str(risk.get("label") or "nothing").lower(), {"up": "up", "down": "down"}.get(spy.get("call"), "neither way")))
    if favor:
        parts.append("Favor %s." % ", ".join(t["short"] for t in favor[:4]))
    if avoid:
        parts.append("Hold less %s." % ", ".join(t["short"] for t in avoid[:5]))
    if head.get("macro"):
        parts.append("Backdrop: %s." % head["macro"].rstrip("."))
    return {"stance": stance, "stance_text": stxt, "text": " ".join(parts),
            "favor": [{"id": t["id"], "name": t["name"], "short": t["short"], "score": t["score"], "grade": t["grade"], "reward_risk": t.get("reward_risk")} for t in favor],
            "avoid": [{"id": t["id"], "name": t["name"], "short": t["short"], "score": t["score"], "grade": t["grade"], "reward_risk": t.get("reward_risk")} for t in avoid],
            "reward_risk": [{"id": t["id"], "short": t["short"], "call": t["call"], "label": t["label"], "expected_3m": t.get("expected_3m"),
                             "vol_3m": t.get("vol_3m"), "reward_risk": t.get("reward_risk"), "grade": t["grade"]} for t in ranked],
            "risk": {"label": risk.get("label"), "grade": risk.get("grade"), "verdict": risk.get("verdict")},
            "spy": {"label": spy.get("label"), "grade": spy.get("grade"), "verdict": spy.get("verdict"), "p_up": spy.get("p_up")},
            "macro": head.get("macro"), "quadrant": head.get("quadrant"),
            "trusted": [{"id": t["id"], "name": t["name"], "label": t["label"], "grade": t["grade"]} for t in trusted],
            "leans": [{"id": t["id"], "name": t["name"], "short": t.get("short") or t["name"], "call": t["call"], "grade": t["grade"]} for t in leans]}


def fall_odds(doc, plug, tid, v, turn):
    """How often a 10% fall followed readings like today's, with his watchlists in the reading and without them, or None."""
    t = turn(plug, tid, v, places=3)
    if not t or t.get("odds") is None:
        return None
    t["text"] = "With your watchlists in this reading, the S&P 500 fell 10%% or more within 26 weeks after %.0f%% of days like today. Without them it was %.0f%%, and the usual is %.0f%%." % (
        100 * t["odds"], 100 * t["own_odds"], 100 * t["usual"])
    doc["fall"] = t
    return t


def history(built, rvh, sectors, end):
    months = [m for m in (rvh.get("months") or []) if m >= "1996-01"]
    if not months:
        from dd_math import month_range
        months = month_range("1996-01", end)
    out = {"months": months, "topics": {}, "truth": {}, "names": {}, "band": A.BAND}
    for b in built:
        sc = b["res"]["score"]
        aid = b["asset"]["id"]
        out["topics"][aid] = [_r(sc.get(m), 3) for m in months]
        out["truth"][aid] = [_r(b["px"].get(m), 4) for m in months]
        out["names"][aid] = b["asset"]["name"]
    idx = {m: i for i, m in enumerate(rvh.get("months") or [])}
    for ax, vals in (rvh.get("axes") or {}).items():
        out["topics"][ax] = [vals[idx[m]] if m in idx and idx[m] < len(vals) else None for m in months]
    for k, vals in (rvh.get("truth") or {}).items():
        out["truth"]["rv_" + k] = [vals[idx[m]] if m in idx and idx[m] < len(vals) else None for m in months]
    out["truth_names"] = dict(("rv_" + k, v) for k, v in (rvh.get("truth_names") or {}).items())
    out["sector_lead"] = [_r(sectors["lead"].get(m), 3) if sectors else None for m in months]
    return out


def build(inp, end, ctx_rows, ages, limits, generated_at=None):
    rv = inp.get("rv") or {}
    P = A.shared_panel(inp)
    built = []
    notes = []
    for a in A.ASSETS:
        b = A.build_asset(a, inp, P, end)
        if b is None:
            notes.append("no prices for %s" % a["name"])
            continue
        built.append(b)
    rv_age = ages.get("data/regime-verdict.json")
    topics = []
    by = {b["asset"]["id"]: b for b in built}
    for a in A.ASSETS:
        if a["id"] in by:
            topics.append(asset_topic(by[a["id"]], ctx_rows, rv.get("engines"), ages, limits, end))
    sec = A.build_sectors(inp, end)
    topics_macro = macro_topics(rv, ctx_rows, ages, limits, rv_age)
    topics = topics_macro + topics + [sector_topic(sec, ctx_rows, ages, limits)]
    concl = conclusion(topics, rv)
    hist = history(built, inp.get("rv_hist") or {}, sec, end)
    engines_seen = set()
    for t in topics:
        for r in t["engines"]:
            engines_seen.add(r["source"] if r["kind"] != "context" else r["name"])
    grades = {g: sum(t["counts"]["by_grade"][g] for t in topics) for g in GRADE_ORDER}
    doc = {"engine": "justhodl-decision-desk", "version": VERSION, "generated_at": generated_at, "month": end,
           "conclusion": concl, "topics": topics,
           "counts": {"topics": len(topics), "readings": sum(t["counts"]["engines"] for t in topics), "by_grade": grades,
                      "weighted": sum(t["counts"]["weighted"] for t in topics), "distinct_sources": len(engines_seen)},
           "grades": GRADE_TEXT, "decision_grades": DECISION_GRADE,
           "regime_verdict": {"as_of": rv.get("as_of"), "headline": (rv.get("headline") or {}).get("text"), "age_h": _r(rv_age, 0)},
           "rule": {"train": list(A.TRAIN), "test_from": A.TEST_FROM, "t_min": A.T_MIN, "w_cap": A.W_CAP, "band": A.BAND, "h": A.H,
                    "text": ("Every reading is a month-end value known at that month's end, scored against its own past only and signed so plus "
                             "should help the market. Its weight is its tested edge on 1996-2010 (t-stat of its link with the market's next 3 "
                             "months over bills, 0 below %.0f or against theory, capped at %.0f), frozen; 2011 onward is judged with those weights. "
                             "Score above +%.2f favors the market, below -%.2f avoids it. A call counts only when its own record after 2010 shows "
                             "an edge: it pointed the right way, or it beat holding the same average share of the market every month. Bitcoin trains on 2012-2018 and is judged from 2019.")
                    % (A.T_MIN, A.W_CAP, A.BAND, A.BAND)},
           "notes": notes + ["Macro topics are the market regime verdict's calls; their readings and records come from its document.",
                             "Engines with no history to test, or that abstain from calls by design, are listed and graded E; they never move a call.",
                             "Markets with short histories (emerging markets from 2005, high-beta crypto) train on fewer years; their grade says so."]}
    state = {"topics": {t["id"]: {"call": t["call"], "score": t.get("score"), "grade": t["grade"], "counted": t.get("counted")} for t in topics}, "month": end}
    return doc, hist, state
