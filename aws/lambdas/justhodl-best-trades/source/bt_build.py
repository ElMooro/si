"""bt_build - turns the engines' published documents into today's best trades and the tested record. Pure."""
from __future__ import annotations

import bt_core as C

TRADE = {"DX-Y.NYB": "UUP", "^GDAXI": "EWG", "^FTSE": "EWU", "^GSPTSE": "EWC", "^FCHI": "EWQ", "^KS11": "EWY", "^AXJO": "EWA",
         "^BVSP": "EWZ", "^HSI": "EWH", "GCUSD": "GLD", "SIUSD": "SLV", "HGUSD": "CPER", "CLUSD": "USO", "NGUSD": "UNG",
         "BTCUSD": "IBIT", "ETHUSD": "ETHA"}
TRADE_NAME = {"UUP": "US dollar index fund", "EWG": "Germany stocks", "EWU": "United Kingdom stocks", "EWC": "Canada stocks",
              "EWQ": "France stocks", "EWY": "South Korea stocks", "EWA": "Australia stocks", "EWZ": "Brazil stocks",
              "EWH": "Hong Kong stocks", "GLD": "Gold", "SLV": "Silver", "CPER": "Copper", "USO": "Crude oil", "UNG": "Natural gas",
              "IBIT": "Bitcoin", "ETHA": "Ether"}
# markets of the combined score that no US-listed fund of our own maps to (currency pairs, single Treasury yields) or that repeat one
SCORE_SKIP = {"NGUSD", "UST10Y", "UST30Y", "^N225"}
CLASS_OF = {"vmq": "Stock", "etf": "ETF", "asset": "Asset class", "theme": "Theme", "score": "Market"}
META = {
    "vmq": {"name": "Cheap, rising, high quality stocks", "engine": "justhodl-pick-models", "page": "/pick-models.html",
            "what": "S&P 500 stocks ranked on value, momentum and quality together", "group": "S&P 500 members, equal weight",
            "out": "it drops out of the first five of the value, momentum and quality ranking"},
    "etf": {"name": "Regime board funds", "engine": "justhodl-regime-board", "page": "/regime-board.html",
            "what": "about 130 funds ranked on momentum, trend and the past months most like today", "group": "the board's funds, equal weight",
            "out": "it drops out of the regime board's first five funds"},
    "asset": {"name": "Regime board asset classes", "engine": "justhodl-regime-board", "page": "/regime-board.html",
              "what": "25 asset classes ranked on momentum, trend and the past months most like today", "group": "the board's asset classes, equal weight",
              "out": "it drops out of the regime board's first five asset classes"},
    "theme": {"name": "Hottest themes", "engine": "justhodl-theme-heat", "page": "/theme-heat.html",
              "what": "investing themes ranked on six-month strength against the S&P 500 and unusual volume", "group": "all themes, equal weight",
              "out": "its theme drops out of the five hottest"},
    "score": {"name": "Combined score", "engine": "justhodl-combined-score", "page": "/combined-score.html",
              "what": "52 markets scored on the tools that kept working: trend, carry, momentum, credit and volatility", "group": "all 52 markets, equal weight",
              "out": "it drops out of the combined score's first five markets"},
}
# methods that were put on the same yardstick (first five names, a month at a time, 2011 on) and may not pick:
# [name, page, their growth a year, their own group's growth a year, why]. Fixed results of the study of 2026-12-21.
NOT_PICKING = [
    ["Opportunity finder: past look-alikes", "/opportunity-finder.html", 0.118, 0.158, "Holding its list only when this method said so lagged simply holding the list, by a clear margin."],
    ["Opportunity finder: trend", "/opportunity-finder.html", 0.136, 0.158, "Holding its list only in an uptrend lagged simply holding the list."],
    ["Opportunity finder: cheap options", "/opportunity-finder.html", 0.053, 0.158, "Holding its list only when options were cheap lagged by a clear margin."],
    ["Opportunity finder: most methods agreeing", "/opportunity-finder.html", 0.107, 0.158, "The five names with the most methods behind them lagged the list."],
    ["Opportunity finder: machine learning", "/opportunity-finder.html", 0.055, 0.083, "Its lead came from stocks and coins that are large today. Without them its first five lagged."],
    ["Buy checklist: half off its high", "/buy-check.html", 0.101, 0.122, "Tested on every past S&P 500 member, stocks 50% or more below their high lagged the others."],
]
PARTS = {"carry": "it pays more than Treasury bills", "tsm": "it is up over 1, 3 and 12 months", "blead": "the high-beta signal favors it",
         "mom": "its 12-month momentum is strong", "credit": "the credit signal favors it", "trend": "its price is above the 10-month average",
         "vrp": "the volatility signal favors it"}


def p1(x):
    return "%.1f%%" % (100 * x)


# ------------------------------------------------------------------------------------------------ inputs -> Book
def score_history_rank(doc, m, assets=None):
    A = assets if assets is not None else {k: dict(v) for k, v in (doc.get("assets") or {}).items()}
    x = [(-A[k][m], k) for k in A if not k.startswith("FX:") and k not in SCORE_SKIP and C.finite(A[k].get(m))]
    return [k for _, k in sorted(x)][:15]


def make_book(inp):
    """inp: monthly_top, rb_hist, th_hist, cs_hist, rv_hist, closes {sym: {month: close}}, tb3 {month: pct}, last (last finished month)."""
    last = inp["last"]
    top = {x["m"]: x["top"] for x in inp["rb_hist"]["top"]}
    themes = inp["th_hist"]["themes"]
    tp = {m: p for m, p in inp["th_hist"]["record"]["picks"]}
    A = {k: dict(v) for k, v in inp["cs_hist"]["assets"].items()}
    mt = {r[0][:7]: r for r in inp["monthly_top"]["rows"]}
    lists, need = {}, set()
    for m in C.months(C.START, last):
        ls = {}
        if m in mt:
            ls["vmq"] = [x[0] for x in mt[m][1]]
        if m in top:
            ls["etf"] = list(top[m].get("etfs") or [])
            ls["asset"] = [s for s in top[m].get("assets") or [] if s not in SCORE_SKIP]
        if tp.get(m):
            ls["theme"] = ["T:" + k for k in tp[m]]
        ls["score"] = score_history_rank(None, m, A)
        lists[m] = ls
        for l in ls.values():
            need.update(l)
    rets, trade = {}, dict(TRADE)
    cl = inp["closes"]
    cut = lambda d: {k: v for k, v in d.items() if k <= last}
    for s in need:
        if s.startswith("T:"):
            t = themes.get(s[2:]) or {}
            rets[s] = cut(C.rets_of({r[0]: r[1] for r in t.get("line") or []}))
            trade[s] = t.get("fund") or s
        else:
            own = C.rets_of(cl.get(s) or {})
            if s in TRADE and cl.get(TRADE[s]):
                own = C.splice(C.rets_of(cl[TRADE[s]]), own)
            rets[s] = cut(own)
    cash = {m: v / 1200.0 for m, v in inp["tb3"].items() if C.finite(v)}
    for m, r in mt.items():                       # the picking engine's own next-month results, delistings included
        for t, _, f1, _ in r[1]:
            if C.finite(f1) and C.nxt(m) <= last:
                q = rets.setdefault(t, {})
                q[C.nxt(m)] = f1
                if C.nxt(m, 2) not in q and C.nxt(m, 2) <= last:       # gone: the money waits in bills
                    for k in (2, 3):
                        if C.nxt(m, k) <= last:
                            q[C.nxt(m, k)] = cash.get(C.nxt(m, k - 1), 0.0)
    for k, v in (inp.get("theme_line") or {}).items():
        trade["T:" + k] = v
    risk = dict(zip(inp["rv_hist"]["months"], inp["rv_hist"]["axes"]["risk"]))
    return C.Book(lists, rets, cash, risk, trade)


def groups(inp):
    """each method's own field, equal weight, monthly returns."""
    last = inp["last"]
    out = {"vmq": {C.nxt(r[0][:7]): r[2] for r in inp["monthly_top"]["rows"] if C.finite(r[2])}}
    for k, g in (("etf", "etfs"), ("asset", "assets")):
        prev, d = 1.0, {}
        for row in inp["rb_hist"]["curves"][g]:      # [month held, picks, group, S&P 500], growth of 1
            d[row[0]] = row[2] / prev - 1
            prev = row[2]
        out[k] = d
    acc = {}
    for t in inp["th_hist"]["themes"].values():
        if t.get("kind") == "theme":
            for m, r in C.rets_of({x[0]: x[1] for x in t.get("line") or []}).items():
                acc.setdefault(m, []).append(r)
    out["theme"] = {m: C.mean(v) for m, v in acc.items() if len(v) >= 5}
    acc = {}
    for s in inp["cs_hist"]["assets"]:
        if s.startswith("FX:") or s in SCORE_SKIP:
            continue
        for m, r in C.rets_of(inp["closes"].get(s) or {}).items():
            acc.setdefault(m, []).append(r)
    out["score"] = {m: C.mean(v) for m, v in acc.items() if len(v) >= 10}
    # the same fields without bitcoin and ether
    acc = {}
    for s in inp["cs_hist"]["assets"]:
        if not s.startswith("FX:") and s not in SCORE_SKIP and not C.is_coin(s):
            for m, r in C.rets_of(inp["closes"].get(s) or {}).items():
                acc.setdefault(m, []).append(r)
    out["score_nc"] = {m: C.mean(v) for m, v in acc.items() if len(v) >= 10}
    acc = {}
    for s in {s for x in inp["rb_hist"]["top"] for s in x["top"].get("assets") or []} - SCORE_SKIP:
        if not C.is_coin(s):
            for m, r in C.rets_of(inp["closes"].get(s) or {}).items():
                acc.setdefault(m, []).append(r)
    out["asset_nc"] = {m: C.mean(v) for m, v in acc.items() if len(v) >= 5}
    return {k: {m: v for m, v in d.items() if C.nxt(C.START) <= m <= last} for k, d in out.items()}


def qualify(book, inp):
    """every method on the shared yardstick, and the lists that may pick. Done first, with all of them picking, so what each one
    contributed is what the rule would have taken from it."""
    ms = C.months(C.START, C.nxt(inp["last"], -1))
    grp = groups(inp)
    taken = {k: {} for k in C.LISTS}
    for m in ms:
        for s, k, _, _ in C.take(book, m, 2):
            taken[k].setdefault(m, []).append(s)
    methods, curves = [], {}
    for k in C.LISTS:
        r, series = C.list_record(book, ms, k, grp[k])
        t, _ = C.list_record(book, ms, k, grp[k], n=2, taken=taken[k])
        nc = C.list_record(book, ms, k, grp[k + "_nc"], coins=False)[0] if k + "_nc" in grp else None
        why = None
        if not C.ahead(r):
            why = "Its first five names have lagged its own field since 2011."
        elif not C.ahead(t):
            why = "The two names the rule takes from it have lagged its own field since 2011."
        elif nc is not None and not C.ahead(nc):
            why = "Its lead came from bitcoin and ether. Without them it lagged its own field."
        methods.append(dict({"id": k, "may_pick": C.may_pick(r, t, nc), "why_not": why}, **META[k], record=r, took=t, no_coins=nc))
        curves[k] = series
    return methods, curves


# ------------------------------------------------------------------------------------------------ the record
def record(book, inp):
    last = inp["last"]
    ms = C.months(C.START, C.nxt(last, -1))
    methods, curves = qualify(book, inp)
    book.active = [m["id"] for m in methods if m["may_pick"]]
    none = not book.active            # nothing passes: the lists are still shown, and the page says none of them earned it
    if none:
        book.active = list(C.LISTS)
    bench = {m: v for m, v in C.rets_of(inp["closes"]["SPY"]).items() if C.nxt(C.START) <= m <= last}
    lm = C.list_means(book, ms)
    rs, picks, turn = C.simulate(book, ms, C.RULE, lm=lm)
    nog, _, _ = C.simulate(book, ms, dict(C.RULE, gate="none"), lm=lm)
    e, l = (lambda d: C.split(d, None, C.TRAIN_END)), (lambda d: C.split(d, C.TEST_FROM))
    out = {"rule": C.RULE, "from": ms[0], "to": last, "turnover": round(turn, 2), "cost_each_way": C.COST}
    for nm, f in (("early", e), ("late", l)):
        out[nm] = {"rule": C.stats(f(rs), book.cash), "no_gate": C.stats(f(nog), book.cash), "spx": C.stats(f(bench), book.cash),
                   "versus": C.versus(f(rs), bench, book.cash)}
    a, b = out["late"]["rule"], out["late"]["spx"]
    out["beats_spx"] = {"growth": a["cagr"] > b["cagr"], "per_risk": a["sharpe"] > b["sharpe"], "proven": bool(
        a["sharpe"] > b["sharpe"] and (out["late"]["versus"].get("alpha_t") or 0) >= 2)}
    out["years"] = C.years(rs, bench)
    g = C.grid(book, ms)
    out["grid"] = g
    out["grid_beat"] = sum(1 for r in g if r["late"]["sharpe"] > b["sharpe"])
    out["rule_is_best_early"] = all(g[0][k] == C.RULE[k] for k in C.RULE)
    out["outcomes"] = C.outcomes(book, picks)
    out["bands"] = C.coverage_check(book, picks)
    out["order"] = C.order_check(book, picks, lm)
    out["active"], out["none_qualified"] = list(book.active), none
    cv = C.curve([rs, nog, bench])
    hist = {"columns": ["month", "best trades", "without the market switch", "S&P 500"], "curve": cv, "yoy": C.yoy(cv),
            "picks": [[m, 1 if book.risk_off(m) else 0, [[book.ticker(s), k, round(book.fwd(s, m), 4)] for s, k, _, _ in ps]] for m, ps in picks.items()],
            "lists": {k: C.curve([v]) for k, v in curves.items()}}
    return out, methods, hist


# ------------------------------------------------------------------------------------------------ today
def today_lists(inp):
    pm, th, cs = inp["pm"], inp["th"], inp["cs"]
    names, why, con = {}, {}, {}
    vm = [r for r in pm["stocks"] if r.get("vmq") is not None][:10]
    for r in vm:
        names[r["t"]] = r.get("name")
        why[("vmq", r["t"])] = why_stock(r)
        con[("vmq", r["t"])] = against("vmq", r)
    rows = {(r["g"], r["s"]): r for r in inp["rb_picks"]["rows"]}
    out = {"vmq": [r["t"] for r in vm]}
    for k, g in (("etf", "etfs"), ("asset", "assets")):
        ls = sorted([r for (gg, s), r in rows.items() if gg == g and s not in SCORE_SKIP and C.finite(r.get("score"))], key=lambda r: (-r["score"], r["s"]))
        out[k] = [r["s"] for r in ls[:12]]
        for r in ls[:12]:
            names[r["s"]] = r.get("n")
            why[(k, r["s"])] = why_board(r)
            con[(k, r["s"])] = against(k, r)
    ts = [t for t in th["themes"] if t.get("kind") == "theme" and t.get("line") and (t.get("pillars") or {}).get("momentum") is not None]
    heat = lambda t: 0.75 * t["pillars"]["momentum"] + 0.25 * (t["pillars"].get("attention") or 0)     # the tested part of the heat score
    ts.sort(key=lambda t: (-heat(t), t["id"]))
    out["theme"] = ["T:" + t["id"] for t in ts[:10]]
    for i, t in enumerate(ts[:10]):
        names["T:" + t["id"]] = t["name"]
        why[("theme", "T:" + t["id"])] = why_theme(t, i + 1, (inp.get("th_funds") or {}).get(t.get("line")))
        con[("theme", "T:" + t["id"])] = against("theme", t)
    bd = [r for r in cs["board"] if not r["id"].startswith("FX:") and r["id"] not in SCORE_SKIP and C.finite(r.get("score"))]
    bd.sort(key=lambda r: (-r["score"], r["id"]))
    out["score"] = [r["id"] for r in bd[:15]]
    for r in bd[:15]:
        names.setdefault(r["id"], r.get("n"))
        why[("score", r["id"])] = why_score(r)
        con[("score", r["id"])] = against("score", r)
    return out, names, why, con


def word_place(p):
    return "in the top %d%%" % max(1, round(100 - p)) if p >= 50 else "in the bottom %d%%" % max(1, round(p))


def why_stock(r):
    v, p = r.get("v") or {}, r.get("p") or {}
    out = ["Number %d of the S&P 500 on value, momentum and quality together." % r["rank"]]
    if C.finite(v.get("ey")):
        x = "Earns %s of its price a year" % p1(v["ey"])
        if C.finite(v.get("bp")) and v["bp"] > 0:
            x += ", at %.1f times book value" % (1 / v["bp"])
        out.append(x + ".")
    if C.finite(v.get("mom")):
        out.append("%s %s over 12 months, leaving out the last one%s." % ("Up" if v["mom"] >= 0 else "Down", p1(abs(v["mom"])),
                   ", and its own strength is %s" % word_place(p["resmom"]) if C.finite(p.get("resmom")) else ""))
    if C.finite(p.get("qmj")):
        out.append("Its quality (profits, growth, safety) is %s." % word_place(p["qmj"]))
    return out


def against(k, r):
    """what the picking engine itself holds against a name."""
    out = []
    if k == "vmq":
        tr = r.get("traps") or []
        if "altman" in tr:
            out.append("Its balance sheet score flags money trouble.")
        if "beneish" in tr:
            out.append("Its accounts score flags aggressive accounting.")
    elif k in ("etf", "asset"):
        rec = r.get("rec") or {}
        if rec.get("picked", 0) >= 12 and C.finite(rec.get("beat_bills")) and rec["beat_bills"] < 0.5:
            out.append("Only %d%% of the board's %d past picks of it beat Treasury bills." % (round(100 * rec["beat_bills"]), rec["picked"]))
    elif k == "theme":
        w = (r.get("flows") or {}).get("w20")
        if C.finite(w) and w < 0:
            out.append("Money has left its funds over the last 20 trading days.")
    elif k == "score" and r.get("read") != "buy":
        out.append("Its combined score reads \"%s\", not \"buy\". It is only the best of the rest." % (r.get("read") or "hold"))
    if k == "score" and C.finite(r.get("chg_1y")) and r["chg_1y"] <= -5:
        out.append("Its score is down from %.0f a year ago." % (r["score"] - r["chg_1y"]))
    return out


def why_board(r):
    out = []
    if C.finite(r.get("tot")):
        out.append("In past months most like today it averaged %+.1f%% over the next %d month%s." % (100 * r["tot"], r["hold"], "" if r["hold"] == 1 else "s"))
    if C.finite(r.get("hit")):
        out.append("It beat Treasury bills %d%% of those times." % round(100 * r["hit"]))
    rec = r.get("rec") or {}
    if rec.get("picked", 0) >= 12 and C.finite(rec.get("beat_bills")) and rec["beat_bills"] >= 0.5:
        out.append("The board picked it %d times since 2001, and %d%% beat bills." % (rec["picked"], round(100 * rec["beat_bills"])))
    return out


def why_theme(t, place, fund=None):
    out = ["The %s hottest theme on strength and volume." % ("1st 2nd 3rd 4th 5th 6th 7th 8th 9th 10th".split()[place - 1])]
    rel, ret = t.get("rel") or {}, t.get("ret") or {}
    if C.finite(rel.get("m6")):
        out.append("%.0f points %s the S&P 500 in six months, the middle of its funds." % (abs(rel["m6"]), "ahead of" if rel["m6"] >= 0 else "behind"))
    own = (fund or {}).get("rel") or {}
    if C.finite(own.get("m6")):
        out.append("%s itself is %.0f points %s." % (fund["t"], abs(own["m6"]), "ahead" if own["m6"] >= 0 else "behind"))
    if C.finite(t.get("volume_surge_pct")):
        out.append("Trading volume is %.0f%% %s its usual level." % (abs(t["volume_surge_pct"]), "above" if t["volume_surge_pct"] >= 0 else "below"))
    f = t.get("flows") or {}
    if C.finite(f.get("w20")):
        a = abs(f["w20"])
        out.append("Its funds %s $%s in 20 trading days (shown, not part of the test)." % ("took in" if f["w20"] >= 0 else "lost", "%.1fB" % (a / 1e9) if a >= 1e9 else "%.0fM" % (a / 1e6)))
    return out


def why_score(r):
    out = ["Combined score %.0f of 100 against all markets' 1996-2010 scores, a \"%s\"." % (r["score"], r.get("read") or "hold")]
    pos = [PARTS[p["t"]] for p in sorted(r.get("parts") or [], key=lambda p: -(p.get("c") or 0)) if (p.get("c") or 0) > 0.02 and p["t"] in PARTS][:2]
    if pos:
        out.append((" and ".join(pos)).capitalize() + ".")
    if C.finite(r.get("chg_1y")) and r["chg_1y"] >= 5:
        out.append("Its score is up from %.0f a year ago." % (r["score"] - r["chg_1y"]))
    return out


def market(inp):
    """what the market reads say about buying at all today. The tested switch is the risk verdict alone; the others are shown."""
    rv, dd, bc, cs = inp["rv"], inp.get("dd") or {}, inp.get("bc") or {}, inp["cs"]
    h = rv.get("headline") or {}
    score = h.get("risk_score")
    if score is None:
        ax = [a for a in rv.get("axes") or [] if a.get("id") == "risk"]
        score = ax[0].get("score") if ax else None
    off = C.finite(score) and score <= C.RISK_OFF
    reads = [{"id": "risk", "name": "Market regime", "page": "/regime-verdict.html", "read": h.get("risk") or "No read", "lean": "wait" if off else "buy",
              "note": ("Risk score %+.2f. The tested rule waits at %.2f or lower." % (score, C.RISK_OFF)).replace("-", "\u2212") if C.finite(score) else "No score today.", "tested": True}]
    by = h.get("by") if isinstance(h.get("by"), dict) and (h.get("by") or {}).get("of") else None      # the risk on, risk off engine makes the call and counts votes
    if by:
        k = by.get("more") or 0
        reads[0].update({"name": "Risk on, risk off", "page": "/risk-on-off.html",
                         "note": "%d of %d metrics say risk on. %d more %s to change sides before the call does." % (by["on"], by["of"], k, "has" if k == 1 else "have")})
    c = dd.get("conclusion") or {}
    if c.get("stance"):
        d = "defens" in c["stance"].lower() or "reduce" in c["stance"].lower()
        reads.append({"id": "decide", "name": "Final decisions", "page": "/decisions.html", "read": c["stance"],
                      "lean": "wait" if d else ("mixed" if c["stance"].lower().startswith("no tested") else "buy"),
                      "note": (c.get("stance_text") or "").capitalize() + "."})
    f = c.get("fall") or {}
    if C.finite(f.get("odds")) and C.finite(f.get("usual")):                       # a warning beside the picks; halving on it earned no more for the risk
        reads.append({"id": "fall", "name": "Chance of a 10% fall, with your watchlists", "page": "/decisions.html", "read": "%.0f%%" % (100 * f["odds"]), "lean": "mixed",
                      "note": "Within 26 weeks. %.0f%% without your lists, %.0f%% usually." % (100 * (f.get("own_odds") or 0), 100 * f["usual"]), "tested": True})
    m = bc.get("macro") or {}
    g = m.get("gate") or {}
    if g.get("of"):
        reads.append({"id": "gate", "name": "Buy checklist, strict", "page": "/buy-check.html", "read": "Buy" if g.get("open") else "Don't buy",
                      "lean": "buy" if g.get("open") else "wait", "note": "%d of %d market rules pass." % (g.get("pass") or 0, g["of"])})
    ln = ((bc.get("screener") or {}).get("lean") or {}).get("market") or m.get("lean") or {}
    if C.finite(ln.get("score")):
        reads.append({"id": "lean", "name": "Buy checklist, weighted", "page": "/buy-check.html", "read": "Lean buy" if ln.get("on") else "Don't buy",
                      "lean": "buy" if ln.get("on") else "wait", "note": "Scores %.0f, buys at %.0f or more." % (ln["score"], ln.get("threshold") or 40)})
    sp = cs.get("spx") or {}
    if C.finite(sp.get("score")):
        reads.append({"id": "spx", "name": "Combined score, S&P 500", "page": "/combined-score.html", "read": (sp.get("read") or "hold").capitalize(),
                      "lean": {"buy": "buy", "sell": "wait"}.get(sp.get("read"), "mixed"), "note": "%.0f of 100 against all markets' 1996-2010 scores." % sp["score"]})
    return {"action": "wait" if off else "buy", "risk_score": score, "flips_at": C.RISK_OFF, "by": {k: by.get(k) for k in ("on", "of", "more", "since", "state")} if by else None, "reads": reads,
            "wait_count": sum(1 for r in reads if r["lean"] == "wait"), "of": len(reads)}


def picks_today(book, inp, out, tb):
    """ten names, two from each method, ranked by expected gain for the bad case."""
    ls, names, why, con = today_lists(inp)
    m = "today"
    book.lists[m] = ls
    for s in {x for l in ls.values() for x in l}:
        if s.startswith("T:"):
            book.trade[s] = (inp.get("theme_line") or {}).get(s[2:], s)
        if s not in book.rets:
            if s.startswith("T:"):
                t = inp["th_hist"]["themes"].get(s[2:]) or {}
                r = C.rets_of({x[0]: x[1] for x in t.get("line") or []})
            else:
                r = C.rets_of(inp["closes"].get(s) or {})
                f = inp["closes"].get(TRADE.get(s, ""))
                if f:
                    r = C.splice(C.rets_of(f), r)
            book.rets[s] = {k: v for k, v in r.items() if k <= inp["last"]}
    cash3 = (1 + tb / 1200.0) ** 3 - 1
    chosen = C.take(book, m, 2, need_fwd=False)
    rows = []
    for s, k, place, also in chosen:
        vol = book.vol(s, inp["last"])
        b = C.band(out, k, vol, cash3)
        t = book.ticker(s)
        px = (inp["px"].get(t) or [None, None])
        nm = names.get(s)
        cls = CLASS_OF[k]
        if t in TRADE_NAME:
            nm = TRADE_NAME[t]
        if k == "theme":
            nm = "%s theme" % names[s]
        elif k == "vmq":
            cls = "Stock"
        rows.append({"t": t, "name": nm, "asset_class": cls, "list": k, "source_engine": META[k]["engine"], "place": place, "also": [q for q in also if q != k],
                     "side": "long", "px": px[1], "px_date": px[0], "exp_3m": b["exp"], "bad_3m": b["bad"], "good_3m": b["good"], "reward_risk": b["rr"],
                     "swing_y": round(vol, 4) if vol else None, "weight": 0.1, "why": why.get((k, s)) or [], "against": con.get((k, s)) or [],
                     "stop": round(px[1] * 0.85, 2) if C.finite(px[1]) else None,
                     "sell_rule": "Sell at the month end when %s, or when the market regime turns risk off." % META[k]["out"]})
    rows.sort(key=lambda r: (-r["reward_risk"], r["t"]))
    for i, r in enumerate(rows):
        r["rank"] = i + 1
        r["weight"] = round(1.0 / len(rows), 4)
    full = {k: [{"t": book.ticker(s), "name": TRADE_NAME.get(book.ticker(s)) or names.get(s)} for s in v[:5]] for k, v in ls.items()}
    del book.lists[m]
    return rows, full


def attach(rows, inp):
    """second opinions beside each pick: today's sell signal, the buy checklist's own rules, the next earnings day, a year of closes."""
    sig, bc, earn = inp.get("sell") or {}, inp.get("bc_rows") or {}, inp.get("earn") or {}
    for r in rows:
        s = sig.get(r["t"])
        if s and s.get("v"):
            r["sell_signal"] = {"v": s["v"], "why": s.get("why"), "date": s.get("d0"), "ma200": (s.get("lv") or {}).get("ma200")}
            if s["v"] == "Sell":
                r["against"].append("The sell signals say sell it (%s)." % (s.get("why") or "cut").lower())
            elif s["v"] == "Watch" and s.get("why") == "Cut":
                r["against"].append("The sell signals say watch it: a loss or trend rule fires on it.")
        d = (inp.get("ranked_late") or {}).get(r["list"])
        if d:
            r["against"].append("Its method last ranked on prices of %s." % d)
        q = bc.get(r["t"])
        if q:
            r["checklist"] = q
        g = (inp.get("signs") or {}).get(r["t"])                                      # the industry booms and busts scores: the warning side held up in their test
        if g:
            r["industry_signs"] = g["read"]
            if g.get("against"):
                r["against"].append(g["against"])
        if earn.get(r["t"]):
            r["earnings"] = earn[r["t"]]
        r["spark"] = (inp.get("spark") or {}).get(r["t"])
    return rows


def picks_doc(date, generated, as_of, mk, rows, spy):
    return {"schema": "best-trades-picks.v1", "date": date, "as_of": as_of, "generated_at": generated,
            "rule_id": "%s-%s-%s" % (C.RULE["select"], C.RULE["weight"], C.RULE["gate"]),
            "market": {"action": mk["action"], "position": "cash" if mk["action"] == "wait" else "long", "risk_score": mk["risk_score"]},
            "benchmark": {"t": "SPY", "px": spy[1], "px_date": spy[0]},
            "picks": [{k: r.get(k) for k in ("rank", "t", "name", "asset_class", "list", "source_engine", "side", "px", "px_date", "stop", "exp_3m", "bad_3m",
                                             "good_3m", "reward_risk", "weight", "sell_rule")} for r in rows]}
