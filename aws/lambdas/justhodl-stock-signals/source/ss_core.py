"""ss_core -- one card of JustHodl engine signals per stock (pure logic, no AWS).

Khalid (2026-12-15): "You should analyze and audit chart-pro bcs you will find a lot of things that would improve my system
exponentially". chart-pro shows, for the stock on screen, what each JustHodl engine says about it (valuation verdict and fair
value band, Congress buys, insider clusters, cheap-vs-peers, deep value, best setups, model convergence, catalysts). It does
that by loading about 40 MB of engine files into the browser on every page open. This engine does the join once a day and
writes one small file per stock, so the main chart, the desktop app and any page can show the same card instantly.

Every reading is the engine's own published figure. Nothing is estimated here: a stock with no reading from an engine simply
has no row for it. Feeds that publish empty lists today are named in the index as "empty", never filled in.
"""
from __future__ import annotations

import re
from datetime import datetime, timezone

VERSION = "1.0.0"
TICKER = re.compile(r"^[A-Z][A-Z0-9]{0,6}([.\-][A-Z0-9]{1,3})?$")

# tone: +1 leans bullish, -1 leans bearish, 0 information only
BULL_VERDICTS = {"STRONG OPPORTUNITY", "OPPORTUNITY"}
BEAR_VERDICTS = {"EXPENSIVE", "HIGH RISK"}


def norm(t):
    t = str(t or "").strip().upper()
    return t if TICKER.match(t) else None


def num(v):
    try:
        f = float(v)
    except (TypeError, ValueError):
        return None
    return f if f == f and f not in (float("inf"), float("-inf")) else None


def rnd(v, d=2):
    f = num(v)
    return None if f is None else round(f, d)


def day(v):
    s = str(v or "")[:10]
    return s if re.match(r"^\d{4}-\d{2}-\d{2}$", s) else None


def money(v):
    f = num(v)
    if f is None:
        return ""
    a = abs(f)
    for cut, suf in ((1e12, "T"), (1e9, "B"), (1e6, "M"), (1e3, "K")):
        if a >= cut:
            return "$%.1f%s" % (f / cut, suf)
    return "$%.0f" % f


def as_of_of(doc):
    if not isinstance(doc, dict):
        return None
    for k in ("generated_at", "as_of", "snapshot_date", "last_updated", "updated"):
        if doc.get(k):
            return str(doc[k])
    return None


class Book:
    """Collects signals per ticker."""

    def __init__(self):
        self.t = {}

    def get(self, t):
        if t not in self.t:
            self.t[t] = {"t": t, "signals": [], "lines": [], "marks": [], "upcoming": []}
        return self.t[t]

    def sig(self, t, key, label, tone, line, detail=None, src=None):
        t = norm(t)
        if not t:
            return None
        row = {"key": key, "label": label, "tone": int(tone), "line": line}
        if detail:
            row["detail"] = detail
        if src:
            row["src"] = src
        self.get(t)["signals"].append(row)
        return row


# ---------------------------------------------------------------------------------------------------------------- readers
def read_valuation(book, doc, src):
    n = 0
    for r in (doc or {}).get("all") or []:
        t = norm(r.get("ticker"))
        if not t:
            continue
        v = str(r.get("verdict") or "").upper()
        lo, mid, hi, px = num(r.get("fair_value_low")), num(r.get("fair_value_mid")), num(r.get("fair_value_high")), num(r.get("price"))
        tone = 1 if v in BULL_VERDICTS else -1 if v in BEAR_VERDICTS else 0
        up = rnd(r.get("undervalued_pct"), 1)
        line = (v.title() if v else "Valuation") + (" · fair value $%.2f" % mid if mid else "") + (
            " (%+.0f%% vs $%.2f then)" % (up, px) if up is not None and px else "")
        det = {"verdict": v or None, "price_then": rnd(px), "fv_low": rnd(lo), "fv_mid": rnd(mid), "fv_high": rnd(hi),
               "undervalued_pct": up, "confidence": r.get("confidence"), "score": rnd(r.get("opportunity_score"), 1),
               "scores": r.get("scores") if isinstance(r.get("scores"), dict) else None,
               "methods": {k: rnd(x) for k, x in (r.get("valuation_methods") or {}).items() if num(x) is not None} or None,
               "bottom_line": (r.get("bottom_line") or "")[:300] or None,
               "vs_industry": [{"metric": x.get("metric"), "value": rnd(x.get("value")), "median": rnd(x.get("sector_median")),
                                "good": bool(x.get("good"))} for x in (r.get("vs_industry") or [])[:6] if isinstance(x, dict)] or None}
        if book.sig(t, "valuation", "Valuation", tone, line, {k: x for k, x in det.items() if x is not None}, src):
            n += 1
            rec = book.get(t)
            rec.setdefault("name", r.get("company"))
            rec.setdefault("sector", r.get("sector"))
            rec.setdefault("industry", r.get("industry"))
            if mid and lo and hi and lo <= mid <= hi:
                rec["lines"] += [{"px": rnd(lo), "kind": "fv_low", "title": "Fair value low"},
                                 {"px": rnd(mid), "kind": "fv_mid", "title": "Fair value"},
                                 {"px": rnd(hi), "kind": "fv_high", "title": "Fair value high"}]
    return n


def read_analysts(book, doc, src):
    n = 0
    for t, r in ((doc or {}).get("all_tickers") or {}).items():
        t = norm(t)
        if not t or not isinstance(r, dict):
            continue
        comp = r.get("components") if isinstance(r.get("components"), dict) else {}
        tgt = num(r.get("target_median"))
        up = rnd(r.get("upside_pct") if r.get("upside_pct") is not None else comp.get("upside_pct"), 1)
        if not tgt:
            continue
        rec = str(r.get("rec") or r.get("rec_consensus") or "")
        na = r.get("total_analysts") or comp.get("total_analysts")
        tone = 1 if (up or 0) >= 10 and "buy" in rec.lower() else -1 if (up is not None and up <= -5) or "sell" in rec.lower() else 0
        line = "Analysts' median target $%.2f%s%s" % (tgt, " (%+.0f%% then)" % up if up is not None else "",
                                                     " · %s, %s analysts" % (rec, na) if rec and na else "")
        grades = []
        for g in (r.get("recent_grade_events") or [])[:4]:
            if isinstance(g, dict):
                grades.append({"firm": g.get("firm"), "new": g.get("new"), "prev": g.get("prev"), "dir": g.get("direction"), "date": day(g.get("date"))})
        det = {"target_median": rnd(tgt), "upside_pct": up, "rec": rec or None, "n_analysts": na,
               "net_buy_pct": rnd(r.get("net_buy_pct") if r.get("net_buy_pct") is not None else comp.get("net_buy_pct"), 1),
               "upgrades_30d": r.get("upgrades_30d"), "downgrades_30d": r.get("downgrades_30d"), "beat_pct_8q": rnd(r.get("beat_pct_8q"), 1),
               "last_surprise_pct": rnd(r.get("last_surprise_pct"), 1), "price_then": rnd(r.get("price")),
               "basis": (r.get("target_basis") or "")[:120] or None, "grades": grades or None}
        if book.sig(t, "analysts", "Analysts", tone, line, {k: x for k, x in det.items() if x is not None}, src):
            n += 1
            book.get(t)["lines"].append({"px": rnd(tgt), "kind": "analyst", "title": "Analysts' median target"})
    return n


def read_congress(book, doc, src):
    n = 0
    for t, r in ((doc or {}).get("by_ticker") or {}).items():
        t = norm(t)
        if not t or not isinstance(r, dict):
            continue
        nb, ns = int(num(r.get("n_buys")) or 0), int(num(r.get("n_sells")) or 0)
        if not nb and not ns:
            continue
        tone = 1 if nb > ns else -1 if ns > nb else 0
        buyers = []
        for m in r.get("buy_members") or []:
            if not isinstance(m, dict):
                continue
            d = day(m.get("tx_date"))
            buyers.append({"member": m.get("member"), "party": m.get("party"), "state": m.get("state"), "chamber": m.get("chamber"),
                           "amount": m.get("amount"), "date": d, "committee_match": bool(m.get("committee_match"))})
            if d:
                book.get(t)["marks"].append({"date": d, "kind": "congress_buy",
                                             "text": "%s (%s) bought %s" % (m.get("member") or "Member of Congress", m.get("party") or "?", m.get("amount") or "")})
        line = "Congress: %d buy%s, %d sell%s by %s member%s" % (nb, "" if nb == 1 else "s", ns, "" if ns == 1 else "s",
                                                                 r.get("n_buyers") or 0, "" if r.get("n_buyers") == 1 else "s")
        if r.get("committee_relevant"):
            line += " · a buyer sits on a committee that covers it"
        det = {"n_buys": nb, "n_sells": ns, "n_buyers": r.get("n_buyers"), "n_sellers": r.get("n_sellers"), "score": rnd(r.get("conviction_score"), 1),
               "committee_relevant": bool(r.get("committee_relevant")), "latest": day(r.get("latest_tx_date")), "buyers": buyers[:12]}
        if book.sig(t, "congress", "Congress", tone, line, det, src):
            n += 1
            book.get(t).setdefault("name", r.get("asset"))
    return n


def read_insiders(book, doc, src):
    n = 0
    seen = set()
    for r in (doc or {}).get("clusters") or []:
        t = norm(r.get("ticker"))
        if not t or t in seen:
            continue
        seen.add(t)
        roles = [x for x, f in (("CEO", "has_ceo"), ("CFO", "has_cfo"), ("chair", "has_chairman"), ("director", "has_director")) if r.get(f)]
        line = "Insider cluster: %s insiders bought %s, %s to %s%s" % (r.get("n_insiders"), money(r.get("total_value")), day(r.get("first_buy")) or "?",
                                                                   day(r.get("last_buy")) or "?", " (incl. " + ", ".join(roles[:2]) + ")" if roles[:2] and roles[0] in ("CEO", "CFO", "chair") else "")
        det = {"cluster": True, "n_insiders": r.get("n_insiders"), "n_buys": r.get("n_transactions"), "value": rnd(r.get("total_value"), 0),
               "avg_price": rnd(r.get("avg_price")), "first": day(r.get("first_buy")), "last": day(r.get("last_buy")), "roles": roles,
               "score": rnd(r.get("score"), 1),
               "insiders": [{"name": i.get("name"), "role": i.get("role"), "value": rnd(i.get("total_value"), 0)} for i in (r.get("insiders") or [])[:8] if isinstance(i, dict)]}
        if book.sig(t, "insiders", "Insiders", 1, line, {k: x for k, x in det.items() if x is not None}, src):
            n += 1
            book.get(t).setdefault("name", r.get("company"))
            for k, lab in (("first_buy", "first"), ("last_buy", "last")):
                d = day(r.get(k))
                if d:
                    book.get(t)["marks"].append({"date": d, "kind": "insider_buy", "text": "Insider cluster %s buy (%s insiders, %s)" % (lab, r.get("n_insiders"), money(r.get("total_value")))})
    for r in (doc or {}).get("all_ticker_buys") or []:
        t = norm(r.get("ticker"))
        if not t or t in seen:
            continue
        seen.add(t)
        line = "Insider buying: %s insider%s, %s, %s to %s" % (r.get("n_insiders"), "" if r.get("n_insiders") == 1 else "s", money(r.get("total_value")),
                                                         day(r.get("first_buy")) or "?", day(r.get("last_buy")) or "?")
        det = {"cluster": False, "n_insiders": r.get("n_insiders"), "n_buys": r.get("n_transactions"), "value": rnd(r.get("total_value"), 0),
               "first": day(r.get("first_buy")), "last": day(r.get("last_buy")), "roles": r.get("roles") or []}
        if book.sig(t, "insiders", "Insiders", 0, line, {k: x for k, x in det.items() if x is not None}, src):
            n += 1
            book.get(t).setdefault("name", r.get("company"))
            d = day(r.get("last_buy"))
            if d:
                book.get(t)["marks"].append({"date": d, "kind": "insider_buy", "text": "Insider buy (%s)" % money(r.get("total_value"))})
    return n


def read_dislocations(book, doc, src):
    doc = doc or {}
    sets = {k: {norm(r.get("ticker")) for r in (doc.get(k) or []) if isinstance(r, dict)} for k in ("buy_the_laggard", "cheap_and_inflecting")}
    n = 0
    seen = set()
    for r in doc.get("top_dislocations") or []:
        t = norm(r.get("ticker"))
        if not t or t in seen:
            continue
        seen.add(t)
        tags = []
        if t in sets["cheap_and_inflecting"]:
            tags.append("cheap and turning up")
        if t in sets["buy_the_laggard"]:
            tags.append("laggard of a strong group")
        vs = r.get("dislocated_vs")
        vs_t = vs if isinstance(vs, str) else (", ".join(str(x) for x in vs[:3]) if isinstance(vs, list) else None)
        line = "Cheap vs peers: score %s in %s%s%s" % (rnd(r.get("dislocation_score"), 1), r.get("cohort") or r.get("industry") or "its group",
                                                     " · " + ", ".join(tags) if tags else "", " · vs " + vs_t if vs_t else "")
        det = {"score": rnd(r.get("dislocation_score"), 1), "cohort": r.get("cohort"), "cohort_size": r.get("cohort_size"), "cheapness": rnd(r.get("cheapness"), 1),
               "quality": rnd(r.get("quality"), 1), "tags": tags, "vs": vs_t, "pe": rnd(r.get("pe"), 1), "ev_sales": rnd(r.get("ev_sales"), 2),
               "caveats": [str(c)[:120] for c in (r.get("caveats") or [])[:4]] if isinstance(r.get("caveats"), list) else None}
        if book.sig(t, "dislocation", "Cheap vs peers", 1, line, {k: x for k, x in det.items() if x not in (None, [], "")}, src):
            n += 1
            book.get(t).setdefault("name", r.get("name"))
    return n


def read_deep_value(book, doc, src):
    doc = doc or {}
    prime = {norm(r.get("ticker")) for r in (doc.get("prime_setups") or []) if isinstance(r, dict)}
    n = 0
    seen = set()
    for r in (doc.get("board") or []) + (doc.get("prime_setups") or []):
        t = norm(r.get("ticker")) if isinstance(r, dict) else None
        if not t or t in seen:
            continue
        seen.add(t)
        lenses, cats = r.get("value_lenses") or [], r.get("catalysts") or []
        line = "Deep value%s: %d value lenses%s" % (" (prime)" if t in prime else "", len(lenses), " + " + ", ".join(cats[:2]) if cats else "")
        det = {"prime": t in prime, "overlap_score": rnd(r.get("overlap_score"), 1), "lenses": lenses[:6], "catalysts": cats[:4],
               "inflection": (r.get("inflection") or [])[:3], "verdict": r.get("verdict"), "conviction": rnd(r.get("conviction"), 1),
               "distress": bool(r.get("distress_flag"))}
        if book.sig(t, "deep_value", "Deep value", -1 if r.get("distress_flag") else 1, line, det, src):
            n += 1
    return n


def read_setups(book, doc, src):
    n = 0
    for rank, r in enumerate((doc or {}).get("top_setups") or [], 1):
        t = norm(r.get("ticker"))
        if not t:
            continue
        keys = [s.get("key") for s in (r.get("signals") or []) if isinstance(s, dict) and s.get("key")]
        line = "Best setups #%d · %s · conviction %s" % (rank, (r.get("verdict") or "setup").title(), rnd(r.get("conviction"), 1))
        det = {"rank": rank, "verdict": r.get("verdict"), "conviction": rnd(r.get("conviction"), 1), "why": (r.get("why") or "")[:700] or None,
               "signals": keys[:8], "entry": rnd(r.get("entry")), "stop": rnd(r.get("stop")), "target": rnd(r.get("tp3")), "rr": rnd(r.get("rr"), 2),
               "horizon_days": r.get("horizon_days"), "earnings_in_days": r.get("earnings_in_days"), "red_flags": r.get("red_flags") or None}
        if book.sig(t, "setup", "Best setups", 1, line, {k: x for k, x in det.items() if x not in (None, [], "")}, src):
            n += 1
            rec = book.get(t)
            for k, kind, title in (("entry", "entry", "Setup entry"), ("stop", "stop", "Setup stop"), ("tp3", "target", "Setup target")):
                if num(r.get(k)):
                    rec["lines"].append({"px": rnd(r.get(k)), "kind": kind, "title": title})
    return n


ALERT_TEXT = {"CONVERGENCE_MED": "several engines agree (medium)", "CONVERGENCE_LOW": "several engines agree (low)",
              "INSIDER_CLUSTER": "insider cluster", "POLITICIAN_BUY": "Congress buy", "POLITICIAN_COMMITTEE": "Congress buy, committee match"}


def read_predictions(book, doc, src):
    n = 0
    for r in (doc or {}).get("predictions") or []:
        t = norm(r.get("ticker"))
        al = [a for a in (r.get("alerts") or []) if isinstance(a, str)]
        if not t or not al:
            continue
        f = r.get("features") or {}
        line = "Engine alerts: " + ", ".join(ALERT_TEXT.get(a, a.replace("_", " ").lower()) for a in al[:4])
        det = {"alerts": al, "convergence": rnd(f.get("convergence_score"), 1), "n_engines": f.get("n_engines")}
        if book.sig(t, "alerts", "Engine alerts", 1, line, {k: x for k, x in det.items() if x is not None}, src):
            n += 1
    return n


def read_upcoming(book, cat, earn, today):
    n = 0
    for r in (earn or {}).get("upcoming") or []:
        t, d = norm(r.get("t")), day(r.get("date"))
        if not t or not d or d < today:
            continue
        book.get(t)["upcoming"].append({"date": d, "type": "EARNINGS", "title": "Earnings" + (" " + {"BMO": "before the open", "AMC": "after the close"}.get(r.get("time"), "") if r.get("time") else ""),
                                        "eps_est": rnd(r.get("eps_e"), 2), "src": "earnings"})
        n += 1
    for r in (cat or {}).get("events") or []:
        t, d = norm(r.get("ticker")), day(r.get("date"))
        if not t or not d or d < today or str(r.get("type")) == "EARNINGS_ACTUAL":
            continue
        up = book.get(t)["upcoming"]
        if r.get("type") == "EARNINGS" and any(u["type"] == "EARNINGS" and u["date"] == d for u in up):
            continue
        up.append({"date": d, "type": r.get("type"), "title": (r.get("title") or "")[:90], "impact": r.get("impact"), "src": "catalysts"})
        n += 1
    return n


# ---------------------------------------------------------------------------------------------------------------- order + output
def order_key_fn(sp500, leaders, caps):
    lead_rank = {t: i for i, t in enumerate(leaders)}

    def key(t):
        return (0 if t in sp500 else 1, 0 if t in lead_rank else 1, -(caps.get(t) or 0), t)
    return key


def finish(book, sp500, leaders, caps, as_of):
    out = {}
    for t, rec in book.t.items():
        if not rec["signals"] and not rec["upcoming"]:
            continue
        sig = rec["signals"]
        bull = sum(1 for s in sig if s["tone"] > 0)
        bear = sum(1 for s in sig if s["tone"] < 0)
        rec["sp500"] = t in sp500
        rec["leader"] = t in set(leaders)
        rec["cap_musd"] = caps.get(t)
        rec["count"] = {"bull": bull, "bear": bear, "info": len(sig) - bull - bear}
        rec["marks"] = sorted({(m["date"], m["kind"], m["text"]): m for m in rec["marks"]}.values(), key=lambda m: (m["date"], m["kind"]))[-60:]
        rec["upcoming"] = sorted(rec["upcoming"], key=lambda u: u["date"])[:8]
        order = {"setup": 0, "valuation": 1, "analysts": 2, "insiders": 3, "congress": 4, "dislocation": 5, "deep_value": 6, "alerts": 7}
        rec["signals"] = sorted(sig, key=lambda s: (order.get(s["key"], 9), -s["tone"]))
        rec["as_of"] = as_of
        rec["v"] = VERSION
        out[t] = rec
    return out


LISTS = {  # list name -> (label, test)
    "best_setups": ("Best setups", lambda r: any(s["key"] == "setup" for s in r["signals"])),
    "undervalued": ("Valuation says opportunity", lambda r: any(s["key"] == "valuation" and s["tone"] > 0 for s in r["signals"])),
    "expensive": ("Valuation says expensive or high risk", lambda r: any(s["key"] == "valuation" and s["tone"] < 0 for s in r["signals"])),
    "analyst_upside": ("Analysts see 10%+ upside, Buy", lambda r: any(s["key"] == "analysts" and s["tone"] > 0 for s in r["signals"])),
    "insider_clusters": ("Insider clusters", lambda r: any(s["key"] == "insiders" and (s.get("detail") or {}).get("cluster") for s in r["signals"])),
    "congress_buys": ("Congress buying", lambda r: any(s["key"] == "congress" and s["tone"] > 0 for s in r["signals"])),
    "cheap_vs_peers": ("Cheap vs peers", lambda r: any(s["key"] == "dislocation" for s in r["signals"])),
    "deep_value": ("Deep value", lambda r: any(s["key"] == "deep_value" and s["tone"] > 0 for s in r["signals"])),
    "engine_alerts": ("Engine alerts", lambda r: any(s["key"] == "alerts" for s in r["signals"])),
    "many_agree": ("3 or more engines lean bullish", lambda r: r["count"]["bull"] >= 3),
}


def index_doc(cards, sources, sp500, leaders, caps, as_of):
    key = order_key_fn(sp500, leaders, caps)
    lists = {}
    for name, (label, test) in LISTS.items():
        ts = sorted((t for t, r in cards.items() if test(r)), key=key)
        lists[name] = {"label": label, "n": len(ts), "tickers": ts}
    tickers = {t: [r["count"]["bull"], r["count"]["bear"], len(r["signals"]), 1 if r["upcoming"] else 0] for t, r in sorted(cards.items(), key=lambda kv: key(kv[0]))}
    dark = [k for k, s in sources.items() if s.get("status") != "ok"]
    return {"engine": "justhodl-stock-signals", "version": VERSION, "as_of": as_of, "n_stocks": len(cards),
            "order": "S&P 500 members first, then industry leaders, then by market value",
            "tickers_cols": ["bull", "bear", "signals", "has_upcoming"], "tickers": tickers, "lists": lists,
            "sources": sources, "not_counted": dark,
            "card": "data/stock-signals/t/<TICKER>.json (one file per stock with at least one reading)",
            "note": "Each reading is the named engine's own published figure, joined by ticker. Feeds marked empty or stale are named, never filled in."}


def now_iso():
    return datetime.now(timezone.utc).isoformat(timespec="seconds")
