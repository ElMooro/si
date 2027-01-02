"""is_live - the running books: kept from day to day, never rewritten, and laid out for the page. Pure, no I/O.

A book is saved with dates in place of day numbers, and with one anchor per name (a day, its close, its close with dividends), so a later
split or a restated dividend moves the levels and never the result."""
import copy

import is_rules as R
import is_words as S
from is_sim import Book
from is_styles import STYLES

LEVELS = ("low", "pivot", "stop", "stop0", "target")


# ------------------------------------------------------------------------------------------------- one day
def say(w, b, i, raw):
    """today's decisions put in words, once, with today's figures"""
    for o in b.pend:
        if "_w" not in o[4]:
            t = o[1]
            k = raw(t, i)
            fn = S.leave if o[0] == "sell" else S.enter
            o[4] = dict(o[4], _w=fn(b.id, o[3], o[4], k), _d=w.days[i])


def step(w, b, i, raw):
    """one market day of one book; -> what was carried out on it"""
    before = {t: (len(p["adds"]), len(p.get("cuts", []))) for t, p in b.pos.items()}
    n = len(b.trades)
    ends = {d: m for m, d in enumerate(w.months)}
    b.step(w, i, ends.get(i))
    done = []
    for t, p in b.pos.items():
        a, c = before.get(t, (None, 0))
        x = w.get(t).c[w.get(t).at(min(i, w.get(t).last))] * raw(t, i)
        if a is None:
            p["raw"] = x
            done.append({"t": t, "what": "bought" if p["u"] > 0 else "sold short", "size": p["size"], "px": x, "rule": p["rule"], "why": p["facts"].get("_w")})
        elif len(p["adds"]) > a:
            p["adds"][-1].append(x)
            z = p["adds"][-1]
            done.append({"t": t, "what": "added" if p["u"] > 0 else "added to the short", "size": z[2], "px": x, "rule": z[3], "why": z[4].get("_w")})
        if len(p.get("cuts", [])) > c:
            z = p["cuts"][-1]
            done.append({"t": t, "what": "trimmed", "size": z[2], "px": x, "rule": z[3], "why": z[4].get("_w")})
    for r in b.trades[n:]:
        k = raw(r["t"], i)
        r["raw_out"] = r["px_out"] * k
        r["facts_out"] = dict(r["facts_out"])
        r["facts_out"].setdefault("_w", S.leave(b.id, r["rule_out"], r["facts_out"], k))
        done.append({"t": r["t"], "what": "sold" if r["side"] == "long" else "covered", "px": r["raw_out"], "result": r["result"], "rule": r["rule_out"], "why": r["facts_out"]["_w"]})
    say(w, b, i, raw)
    return done


# ------------------------------------------------------------------------------------------------- saving and picking up again
def anchor(w, t, i, real=None):
    """the last day on which the name really had a price, with that day's closes; real(t): that day's number where a line was carried on"""
    s = w.get(t)
    j = min(i, s.last, real(t) if real else i)
    k = s.at(j)
    return [w.days[j], s.c[k], s.a[k]]


def save(w, books, i, real=None):
    d = w.days
    out = {"day": d[i], "books": {}}
    for b in books:
        pos = {}
        for t, p in b.pos.items():
            q = copy.deepcopy(p)
            q["first"] = d[p["first"]]
            for x in q["adds"] + q.get("cuts", []):
                x[0] = d[x[0]]
            pos[t] = q
        tr = []
        for r in b.trades:
            z = copy.deepcopy(r)
            z["in"], z["out"] = d[r["in"]], d[r["out"]]
            z["adds"] = [[d[x[0]]] + x[1:] for x in z.get("adds") or []]
            tr.append(z)
        names = set(b.pos) | {o[1] for o in b.pend} | set(b.mem.get("last") or {})
        out["books"][b.id] = {"cash": b.cash, "nav": b.nav, "navs": [round(x, 7) for x in b.navs], "start": d[b.start], "reserve": b.reserve, "mem": copy.deepcopy(b.mem), "pos": pos, "pend": copy.deepcopy(b.pend), "trades": tr,
                              "anchors": {t: anchor(w, t, i, real) for t in names if w.A.get(t) or w.S.get(t)}}
    return out


def load(w, doc):
    """the saved books on this run's calendar; -> (books, the day number they stand on)"""
    ix = {d: i for i, d in enumerate(w.days)}
    i, out = ix[doc["day"]], []
    for c in STYLES:
        z = doc["books"][c.id]
        b = Book(c())
        b.cash, b.nav, b.navs, b.start, b.reserve, b.mem, b.pend = z["cash"], z["nav"], list(z["navs"]), ix[z["start"]], z["reserve"], copy.deepcopy(z["mem"]), copy.deepcopy(z["pend"])
        now = {}
        for t, (day, close, tot) in z["anchors"].items():
            s = w.A.get(t) or w.S.get(t)
            k = s.at(min(ix[day], s.last)) if s and day in ix else None
            now[t] = (s.c[k] / close, tot / s.a[k]) if k is not None else (1.0, 1.0)
        for t, p in z["pos"].items():
            q = copy.deepcopy(p)
            f, u = now.get(t, (1.0, 1.0))
            q["first"] = ix[p["first"]]
            q["u"] *= u
            for n in ("px", "last_px", "peak", "raw"):
                if n in q:
                    q[n] *= f if n != "raw" or t in w.S else 1.0
            for n in LEVELS:
                if n in q["meta"]:
                    q["meta"][n] *= f
            for x in q["adds"] + q.get("cuts", []):
                x[0] = ix[x[0]]
                x[1] *= f
                if len(x) > 5 and t in w.S:
                    x[5] *= f
            b.pos[t] = q
        for o in b.pend:
            f = now.get(o[1], (1.0, 1.0))[0]
            for n in LEVELS:
                if n in o[5]:
                    o[5][n] *= f
        for t, x in (b.mem.get("last") or {}).items():
            if "px" in x:
                x["px"] *= now.get(t, (1.0, 1.0))[0]
        for r in z["trades"]:
            q = copy.deepcopy(r)
            q["in"], q["out"] = ix.get(r["in"], 0), ix.get(r["out"], 0)
            q["adds"] = [[ix.get(x[0], 0)] + x[1:] for x in r.get("adds") or []]
            b.trades.append(q)
        out.append(b)
    return out, i


# ------------------------------------------------------------------------------------------------- the page's documents
def rd(x, n=4):
    return None if x is None or x != x else round(x, n)


def name_of(w, t, names):
    return S.NAMES[t][0] if t in S.NAMES else names.get(t) or t


def holding(w, b, i, t, raw, names, live):
    p, s = b.pos[t], w.get(t)
    k = raw(t, i)
    y = S.plan(b.id, w, b, i, t, k)
    d = {"t": t, "name": name_of(w, t, names), "kind": w.kind(t), "class": S.klass(t), "side": "long" if p["u"] > 0 else "short", "since": w.days[p["first"]], "px_in": rd(p.get("raw", p["px"])), "px": rd(s.c[s.at(min(i, s.last))] * k),
         "result": rd(b.gain(w, i, t)), "weight": rd(abs(b.weight(w, i, t))), **S.rule_card(b.id, p["rule"]), "why": p["facts"].get("_w"), "rebuilt": w.days[p["first"]] <= live,
         "adds": [{"date": w.days[x[0]], "px": rd(x[5] if len(x) > 5 else x[1]), "rule": x[3], "why": x[4].get("_w")} for x in p["adds"]], "leaving": b.leaving(t)}
    if t in w.info:
        d["sector"], d["industry"] = w.info[t][1], w.info[t][2]
    y = {n: (rd(v) if isinstance(v, float) else v) for n, v in y.items()}
    d["plan"] = y
    return d


def order(w, b, i, o, raw, names):
    t = o[1]
    s = w.get(t)
    d = {"t": t, "name": name_of(w, t, names), "class": S.klass(t), "do": {"buy": "add" if o[6] else "buy", "short": "add to the short" if o[6] else "sell short", "sell": "trim" if o[2] < 0.999 else "sell"}[o[0]], "size": rd(o[2]), "decided": o[4].get("_d"),
         "px": rd(s.c[s.at(min(i, s.last))] * raw(t, i)), **S.rule_card(b.id, o[3]), "why": o[4].get("_w")}
    if o[0] == "sell" and t in b.pos:
        if b.pos[t]["u"] < 0:
            d["do"] = "cover"
        d["result"] = rd(b.gain(w, i, t))
    return d


def orders(w, b, i, raw, names):
    """the orders for the next close, each with the money it can really get: sales free some first, a purchase without room is only a signal"""
    out = [order(w, b, i, o, raw, names) for o in sorted((o for o in b.pend if o[1] in w.A or o[1] in w.S), key=lambda o: o[0] != "sell")]
    keep = b.reserve / b.nav if b.nav else 0.0
    room = 1 - keep - sum(abs(b.weight(w, i, t)) for t in b.pos)
    for d in out:
        t = d["t"]
        if d["do"] in ("sell", "cover", "trim"):
            room += abs(b.weight(w, i, t)) * d["size"] if t in b.pos else 0.0
            continue
        x = min(d["size"] * (1 - keep), max(0.0, room))
        d["gets"] = rd(x) if x >= 0.3 * d["size"] and x >= 0.004 else 0.0
        room -= d["gets"]
    return out


def closed(w, b, r, names, live):
    t = r["t"]
    return {"t": t, "name": name_of(w, t, names), "side": r["side"], "in": w.days[r["in"]], "out": w.days[r["out"]], "px_out": rd(r.get("raw_out", r["px_out"])), "result": rd(r["result"]), "size": rd(r["size"]), "adds": len(r.get("adds") or []),
            "entry": S.rule_card(b.id, r["rule_in"]), "entry_why": r["facts_in"].get("_w"), **S.rule_card(b.id, r["rule_out"]), "why": r["facts_out"].get("_w"), "rebuilt": w.days[r["out"]] <= live}


def mix(w, b, i):
    """the book by asset class: shares of the money, bets on falls apart, the rest in Treasury bills"""
    d, short = {n: 0.0 for n in S.CLASSES}, 0.0
    for t in b.pos:
        x = b.weight(w, i, t)
        if x > 0:
            d[S.klass(t)] += x
        else:
            short -= x
    d[S.CLASSES[-1]] = max(0.0, 1 - sum(d.values()) - short)
    d["Bets on falls"] = short
    return {n: rd(x) for n, x in d.items()}


def reported(followed, stocks, file, mine):
    """the investor's own last quarterly filing beside the style, never mixed with it"""
    for m in (followed or {}).get("managers") or []:
        if m.get("name") == file:
            both = []
            for t in mine:
                for h in ((stocks or {}).get(t) or {}).get("h") or []:
                    if h[0] == m.get("cik") and h[2]:
                        both.append({"t": t, "pct": h[3], "what": h[6]})
            return {"manager": file, "period": followed.get("period"), "filed": m.get("filed"), "n": m.get("n"), "checked": bool(stocks), "top": [{"t": x[0], "name": x[1], "pct": x[4], "what": x[7]} for x in (m.get("holdings") or [])[:8]], "shared": both}
    return None


def board(styles):
    """names held by more than one style, and names one style owns while another bets against it"""
    by = {}
    for sid, d in styles.items():
        for h in d["holdings"]:
            x = by.setdefault(h["t"], {"t": h["t"], "name": h["name"], "class": h["class"], "kind": h["kind"], "long": [], "short": []})
            x["long" if h["side"] == "long" else "short"].append(sid)
    rows = [x for x in by.values() if len(x["long"]) + len(x["short"]) > 1]
    rows.sort(key=lambda x: (x["t"] != "SPY", -(len(x["long"]) + len(x["short"])), -len(x["short"]), x["t"]))
    fam = {s: R.STYLES[s]["family"] for s in styles}
    for x in rows:
        x["split"] = bool(x["long"] and x["short"])
        x["families"] = len({fam[s] for s in x["long"]})
    return rows


def document(w, books, i, raw, names, live, followed, stocks, record, version, stamp, quality):
    styles, all_trades = {}, {}
    il = next(j for j, d in enumerate(w.days) if d == live)
    sp = lambda j: w.bench.a[w.bench.at(j)]  # noqa: E731
    for b in books:
        me = R.STYLES[b.id]
        hs = sorted((holding(w, b, i, t, raw, names, live) for t in b.pos), key=lambda h: (h["t"] != "SPY", -h["weight"], h["t"]))
        tr = [closed(w, b, r, names, live) for r in sorted(b.trades, key=lambda r: (-r["out"], r["t"]))]
        all_trades[b.id] = tr
        base = b.navs[il - b.start]
        rec = ((record or {}).get("styles") or {}).get(b.id) or {}
        styles[b.id] = {**{n: me[n] for n in ("name", "who", "family", "idea", "assets", "holds", "cash", "falls", "time", "cannot", "ours")}, "note": S.note(b.id, b, w, i), "note_day": w.days[i] if b.id in S.DAILY else w.days[w.months[w.month_of(i)]], "holdings": hs, "orders": orders(w, b, i, raw, names),
                        "exits": tr[:8], "exits_n": len(tr), "mix": mix(w, b, i), "live": {"result": rd(b.nav / base - 1), "days": i - il, "closed": sum(1 for x in tr if not x["rebuilt"])},
                        "rules": [S.rule_card(b.id, n) for n in me["rules"]], "filing": reported(followed, stocks, me["file"], [h["t"] for h in hs]) if me["file"] else None, "record": rec.get("verdict")}
    n = len(books)
    m = {c: rd(sum(styles[b.id]["mix"][c] or 0 for b in books) / n) for c in S.CLASSES + ("Bets on falls",)}
    doc = {"engine": "justhodl-investor-styles", "version": version, "generated_at": stamp, "as_of": w.days[i], "live_from": live, "days_live": i - il,
           "what": "What thirteen famous investors’ published rules would own today, with the rule behind each purchase and sale. Styles, not the investors’ own picks; none of them has any part in it.",
           "order": [b.id for b in books], "families": [list(x) for x in R.FAMILIES], "styles": styles, "together": {"mix": m, "live": rd(sum(b.nav / b.navs[il - b.start] for b in books) / n - 1)}, "sp500": {"live": rd(sp(i) / sp(il) - 1), "px": rd(w.bench.c[w.bench.at(i)] * raw("SPY", i), 2)},
           "board": board(styles), "left_out": [list(x) for x in R.LEFT_OUT], "added": [list(x) for x in R.WHY_ADDED], "quality": quality}
    trades = {"engine": doc["engine"], "version": version, "generated_at": stamp, "as_of": doc["as_of"], "live_from": live, "styles": all_trades}
    live_line = {"days": [w.days[j] for j in range(il, i + 1)], "sp500": [rd(sp(j) / sp(il)) for j in range(il, i + 1)], "styles": {b.id: [rd(b.navs[j - b.start] / b.navs[il - b.start]) for j in range(il, i + 1)] for b in books}}
    doc["track"] = live_line
    return doc, trades


def ledger(w, books, i, done, raw, names, stamp):
    """what was decided and done on one day: written once, never again"""
    out = {"day": w.days[i], "written_at": stamp, "styles": {}}
    for b in books:
        out["styles"][b.id] = {"value": rd(b.nav, 7), "done": [{n: (rd(v) if isinstance(v, float) else v) for n, v in x.items()} for x in done.get(b.id, [])], "orders": orders(w, b, i, raw, names),
                               "holds": {t: rd(b.weight(w, i, t)) for t in b.pos}}
    return out
