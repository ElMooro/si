#!/usr/bin/env python3
"""daily - Khalid's TradingView watchlists as live barometers (his words, 2026-12-26: "materialize them and create an icon for each
one"). Once a day: fresh histories, one gauge per list, one document per list, the index the icons read. On the first run of a month
(or when a list's rows change) the record is judged again; between those the way each list is read stays frozen."""
from __future__ import annotations

import datetime as D
import json
import sys
import time

import numpy as np

import breadth
import causes
import crashes
import depth
import docs
import edge
import feeds
import grid as G
import ideas
import meaning as W
import model as M
import names as N
import plug
import record as R
import shards
import sizes
import stands
import topics
import store as ST
from pathlib import Path

HERE = Path(__file__).resolve().parent
INDEX, DIR = "data/watch-barometers.json", "data/watch-barometers/"
RECORD = "watch-barometers/v1/record.json"
SIGNS = 1                                              # one more when only the side a row votes on changes: judged again, no source is asked again
RULES = 10                                             # one more whenever the way rows are read changes: every record is judged again


COLORS = ("red", "blue", "green", "orange", "purple", "cyan", "pink")             # TradingView's seven flags, in its own order


def colors(tv):
    """His color tags: a ticker he flags in TradingView stands on that color's list, and on no other color. -> {color: {id, s: [tickers]}}"""
    out = {}
    for l in tv.get("lists") or []:
        c = str(l.get("color") or "").lower()
        if c in COLORS and l.get("symbols"):
            out[c] = {"id": str(l["id"]), "s": list(dict.fromkeys(x.strip() for x in l["symbols"] if x.strip() and not x.startswith("###")))}
    return {c: out[c] for c in COLORS if c in out}


def load_lists():
    tv = ST.get("data/tv-watchlists.json")
    if not tv or len(tv.get("lists") or []) < 50:
        raise SystemExit("his lists could not be read; yesterday's barometers stay")
    out = {}
    for l in tv["lists"]:
        lid = str(l["id"])
        if lid.startswith("e2e-"):
            continue
        rows = list(dict.fromkeys(x.strip() for x in l.get("symbols") or [] if x.strip() and not x.startswith("###")))
        if rows:
            n = docs.clean(l.get("name"))
            col = docs.clean(l.get("color"))
            out[lid] = (n if n and not n.isdigit() else col.capitalize() + " list" if col else "Unnamed list " + (n or lid), rows)
    return tv, out


def catalog(lists):
    c = json.loads((HERE / "catalog.json").read_text(encoding="utf-8"))
    cat, tags = {}, {x["t"] for x in c["lists"].values()}
    for lid, (name, ids) in lists.items():
        cat[lid] = c["lists"].get(lid) or M.guess(lid, name, ids, tags)
        tags.add(cat[lid]["t"])
    return c["groups"], cat


def compute(bank, lists, cat, frozen, events, today, month, called=None):
    """called: ticker -> what TradingView calls it. Everything between the histories and the documents; no storage in here, so a test can run it."""
    called = called or {}
    g = G.Grid(today=G.iso(today))
    S = bank.series()
    ids = {k: v[1] for k, v in lists.items()}
    every = sorted({s for v in ids.values() for s in v})
    like, how = stands.fill(S, sorted(set(every) | {k for s in every if G.is_expr(s) for k in G.legs(G.parse(s))}), g, G)
    for k in [k for k in S if stands.BOND.match(k) and k not in like]:
        del S[k]
    S.update(like)
    key = {s: src for s, (_, src) in how.items()}
    key.update({s: m["name"] for s, m in bank.m.items() if m.get("p") == "jh-sizes" and s in S})
    t = M.Table(g, S, every, key, {s: max([G.spacing(bank.h[k][0]) for k in stands.legs(src, G) if k in bank.h and len(bank.h[k][0]) > 1] or [0]) for s, (_, src) in how.items()})
    T, rec = M.targets(t, S)
    tops = [e["d"] for e in events if e["kind"] == "top"]
    crash = crashes.Crashes(t, T)
    keys = {k: "%s|%d" % (cat[k]["k"] + cat[k]["s"] + cat[k]["f"], sum(s in t.ix for s in v)) for k, v in ids.items()}
    W.table({s: called.get(s) or docs.plain(bank.m.get(s, {}).get("name"), s) for s in {*every, *(k for s in every if G.is_expr(s) for k in G.legs(G.parse(s)))}})
    fam, sd = {}, {}

    def family(s):
        if s not in fam:
            fam[s] = W.family(s, W.NAMES.get(s, ""))
        return fam[s]

    def usual(s):
        return float(np.nanmedian(np.abs(t.get(s))))
    W.YIELDS.clear()
    W.YIELDS.update(s for s in t.names if s.split(":")[0] in ("CME", "ICEEUR", "HKEX", "FX") and "!" in s and family(s) in ("FUN", "RAT") and usual(s) < 25)

    def said(lid, s):
        """What a row says about its list's subject, by what it is."""
        c = cat[lid]
        if c["t"] in W.RATES:
            return (W.rate(s, bool(t.rt[s]), usual(s)) or np.nan) * M.turn(c)
        if c["t"] in W.PLAIN:
            return M.turn(c)
        k = s, M.subject(c)
        if k not in sd:
            sd[k] = W.side(s, W.NAMES.get(s, ""), k[1], family(s))
        return sd[k]
    fresh = frozen.get("month") != month or frozen.get("rules") != RULES or frozen.get("signs") != SIGNS or set(frozen.get("lists") or {}) != set(ids) or any(frozen["keys"].get(k, "").split("|")[0] != keys[k].split("|")[0] for k in ids)
    if fresh:
        A, n = R.build(g, t, T, rec, M.votes(t, T, ids, cat, side=said, fell=crash), cat, tops, {k for k in ids if cat[k]["t"] in W.PLAIN})
        frozen = {"month": month, "rules": RULES, "signs": SIGNS, "keys": keys, "lists": A, "n": n, "judged": G.iso(today)}
    A = frozen["lists"]
    V = M.votes(t, T, ids, cat, {k: r["v"] for k, r in A.items()}, said, family, crash)
    for s in t.names:                                                     # a twin or a quiet row has its family too, though it does not vote
        family(s)
    facts, names = {}, called
    for s in t.names:
        h = S.get(s)
        m = bank.m.get(s, {})
        facts[s] = {"name": docs.plain(m.get("name"), s), "last": G.iso(min(h[0][-1], today)) if h else None, "open": bool(h) and docs.provider_open(m.get("p"), m.get("via"))}
        if names.get(s):
            facts[s]["name"] = names[s]
        if s in how:
            part = stands.legs(how[s][1], G)
            ends = [int(bank.h[p][0][-1]) for p in part if p in bank.h]                  # the day of what it is read from, not of the week it is carried to
            if ends:
                facts[s]["last"] = G.iso(min(*ends, today))
            facts[s].update(name=names.get(s) or "", by=S[s][3], how=how[s][0], open=all(docs.provider_open(bank.m.get(p, {}).get("p"), bank.m.get(p, {}).get("via")) for p in part), **({"from": part[0]} if len(part) == 1 else {}))
        elif m.get("p") in ("jh-sizes", "jh-breadth"):
            facts[s]["how"] = "built"
    claims = ideas.build(t, T, rec, events)
    spx13 = float(np.exp(T["spx"][-1] - T["spx"][-14]) - 1) * 100
    why = W.purposes()
    for p in why.values():
        p["v"] = W.VIEWS[p["v"]]
    Y, strip = R.outcomes(g, T, rec), docs.strips(t)
    why_, moves, places, how_so = causes.Causes(t), depth.moves(), depth.lists(), depth.links()
    out, index = {}, []
    for lid, (name, rows) in lists.items():
        r = A[lid]
        got = V[lid].get(r["v"]) if r["v"] else None
        if got is None:
            index.append(docs.blank_row(lid, name, rows, cat[lid]))
            out[lid] = {**(why.get(cat[lid]["t"]) or {}), "ver": docs.VERSION, "id": lid, "t": cat[lid]["t"], "n": name, "l": cat[lid]["l"], "g": cat[lid]["g"], "k": cat[lid]["k"], "verdict": "blank",
                        "rows_n": len(rows), "live": 0, "blank": rows[:1500], "rows": []}
            continue
        d = docs.list_doc(t, T, rec, lid, name, rows, cat[lid], r, *got, facts, tops, today, Y, strip)
        d.update(why.get(cat[lid]["t"]) or {"v": "tide", "ask": "What does this list say?", "hi": "It points up", "lo": "It points down"}, ver=docs.VERSION)
        d["idea"] = claims.get(cat[lid]["t"], [])
        won = None if d["hi"] else docs.counted(d, t, got[2], spx13)
        d["ans"] = won[0] if won else docs.answer(d, t, got[2], cat[lid]["t"] in W.PLAIN)
        if won:
            d["top"], d["low"] = won[1:]
        docs.picture(d, t, T, rec, cat[lid], *got, V[lid].get("parts") or {}, fam, facts)
        docs.crash(d, crash, t, got[2], Y["fall"][0])
        d["deep"] = depth.read(d, why_, moves, places, how_so)
        out[lid] = d
        index.append(docs.index_row(d))
    market = docs.markets(t, T, rec, events)
    market["causes"] = depth.board(why_, moves, Y, T, rec)
    market["causes"]["led"] = {k: sum(1 for d in out.values() if (d.get("deep") or {}).get("lead") == k) for k in causes.STORIES}
    market["reads"] = (why_, moves, places, how_so, market["causes"])
    market["to"] = facts.get("SPCFD:SPX", {}).get("last")
    market["strip"] = [strip[0][t.ix["SPCFD:SPX"]], *strip[1:]] if "SPCFD:SPX" in t.ix else None
    market["together"] = docs.together(t, T, cat, {l: V[l][A[l]["v"]][0] for l in V if A[l]["v"] and V[l].get(A[l]["v"])}, Y, lists)
    market["by"] = {s: f.get("by") or ("counted from its member stocks" if f.get("how") == "built" else "") for s, f in facts.items() if f.get("how")}
    market["shards"] = shards.build(t, S, bank, facts)
    X = {l: V[l][A[l]["v"]][0] for l in V if A[l]["v"] and V[l].get(A[l]["v"])}
    C = topics.combine(g, X, cat, {l: d.get("v") for l, d in out.items()}, Y, T)
    market["crash"] = crashes.board(crash, ids, {s: f.get("name") for s, f in facts.items()}, Y["fall"][0])
    market["fell"] = {k[0]: crashes.doc(crash, sorted({t.ix[s] for l in C[k[0]][0] for s in ids[l] if s in t.ix}), t.key, Y["fall"][0]) for k in topics.TOPICS if k[0] in C and k[0] in topics.CRASH}
    market["edge"] = (g, edge.scores(A, V, cat), Y, C)
    market["topics"] = (g, T, C, Y, index, out)
    market["plug"] = (g, X, A, C, Y, crash, ids)
    market["how"] = {k: sum(1 for s in every if facts.get(s, {}).get("how") == k) for k in ("same", "px", "fund", "calc", "near", "built")}
    return t, frozen, out, index, market, fresh


def full_names(out, market, called):
    """The library's full name on every row that still shows only its code: a spread is named by its two parts."""
    full = {r[0]: r[1] for r in called["rows"] if r[1]}
    for d in out.values():
        for r in d["rows"]:
            r["n"] = r["n"] or full.get(r["s"], "")
    for r in (market.get("crash") or {}).get("rows", []):
        r[1] = r[1] or full.get(r[0], "")


def main(argv):
    t0 = time.time()
    now = D.datetime.now(D.timezone.utc)
    today = (now.date() - G.EPOCH).days
    old = ST.get(INDEX) or {}
    if old.get("day") == now.date().isoformat() and "--again" not in argv:
        print("today is already done")
        return
    tv, lists = load_lists()
    groups, cat = catalog(lists)
    bank = feeds.Bank.load()
    rows = sorted({s for _, v in lists.values() for s in v})
    ids = {s for s in rows if not G.is_expr(s)} | {k for s in rows if G.is_expr(s) for k in G.legs(G.parse(s))} | set(M.CORE)
    like = stands.table(ids)
    for _ in range(2):                                                    # a stand-in's own source may be read from another
        like.update(stands.table(ids))
        ids = ids | {k for s in ids if s in like and len(bank.h.get(s, ((), ()))[0]) < 52 for k in stands.legs(like[s][1], G)}
    ids = sorted(ids)
    if bank.state.get("rules") != RULES:                                 # new ways to read a row: every blank one is asked again today
        for s in ids:
            if s not in bank.h:
                bank.m.get(s, {}).pop("tried", None)
        bank.state["rules"] = RULES
    tickers = ST.digest([s for s in ids if feeds.US.match(s)])            # a US row he added is read from its first day on
    log = {"us": feeds.us(bank, ids, today, full=(now.day <= 3 and bank.state.get("us_full", 0) < today - 5) or bank.state.get("us_for") != tickers)}
    bank.state["us_for"] = tickers
    print(log, flush=True)
    log["read"] = feeds.refresh(bank, ids, today, **({"budget": 1500, "limit": 20000} if not bank.state.get("day") else {"budget": 700}))
    print(log["read"], flush=True)
    log["central_banks"] = feeds.central_banks(bank, ids, today)
    log["official"] = feeds.official(bank, ids, today)
    log["curves"] = feeds.curves(bank, today)
    log["extra"] = feeds.extra(bank, ids, today, next((int(a[9:]) for a in argv if a.startswith("--margin=")), 0))
    log["yields"] = feeds.yields(bank, ids, today)
    log["world_bank"] = feeds.world_bank(bank, ids, today)
    log["yearly"] = feeds.yearly(bank, ids, today)
    new = set(sizes.plan(ids)) - set((bank.state.get("sizes") or {}).get("tried") or [])
    log["breadth"] = breadth.update(bank, today, full=log["us"].get("full", False) or bool(new), ids=ids)
    print(log, flush=True)
    if "--quiet" not in argv:
        log["ask"] = feeds.ask(bank, ids, today)
    print(log, round(time.time() - t0), flush=True)
    if len(bank.h) < 5000:
        raise SystemExit("only %d histories; yesterday's barometers stay" % len(bank.h))
    bank.state["day"] = today
    ST.put(feeds.Bank.KEY, bank.bytes(), ST.PRIVATE)
    events = (ST.get("data/market-events.json") or {}).get("events") or []
    frozen = json.loads(ST.private(RECORD) or b"{}")
    known = ST.get(N.KNOWN, ST.PRIVATE) or {}
    t, frozen, out, index, market, fresh = compute(bank, lists, cat, frozen, events, today, now.strftime("%Y-%m"), known)
    called = N.library(lists, known, ST.get(N.IDENT, ST.PRIVATE) or {}, bank, set(t.names), market.pop("by"), now.date().isoformat(), feeds.ways(ST.get("data/symbol-map.json")))
    if called["named"] < 0.9 * called["n"]:
        raise SystemExit("only %d of %d tickers have a name; yesterday's list stays" % (called["named"], called["n"]))
    ST.put(N.KEY, called)
    full_names(out, market, called)
    print("names", called["named"], "of", called["n"], called["by"], flush=True)
    publish(now, groups, lists, frozen, out, index, market, fresh, len(set(t.names) & set(rows)), len(rows), tv, log)   # his own tickers only: the table also holds the markets a list is judged on
    print("done", round(time.time() - t0), "s; read %d files, %.0f MB; wrote %d files, %.1f MB" % (ST.READ[0], ST.READ[1] / 1e6, ST.WROTE[0], ST.WROTE[1] / 1e6))


def plug_in(P, index, now):
    """His lists in the engines' own scores (plug.py). A day it cannot be worked out, yesterday's stays, and after six days the engines go back to
    their own scores by themselves. The pages that show it."""
    tag = {x["id"]: [x["t"], x["l"], (x.get("ans") or [None])[0]] for x in index}
    old = ST.get(plug.KEY)
    try:
        doc, pages, rec = plug.build(*P, lambda k: ST.get(k), tag, now, old, ST.get(plug.RECORD))
    except Exception as x:                                                  # noqa: BLE001 - the lists themselves are published all the same
        print("plug: not today,", type(x).__name__, x, flush=True)
        return (old or {}).get("pages") or []
    ST.put(plug.KEY, doc)
    for p, d in pages.items():
        ST.put(plug.DIR + p.replace("/", "-") + ".json", d)
    ST.put(plug.RECORD, rec)
    print("plug", doc["tested"], "tested,", doc["helped"], "helped,", len(doc["in"]), "in:", " ".join(doc["in"]), flush=True)
    return doc["pages"]


def publish(now, groups, lists, frozen, out, index, market, fresh, live, total, tv, log):
    from concurrent.futures import ThreadPoolExecutor
    seen = json.loads(ST.private("watch-barometers/v1/digests.json") or b"{}")
    todo = []
    for lid, d in out.items():
        h = ST.digest(d)
        if seen.get(lid) != h:
            todo.append((lid, d))
            seen[lid] = h
    lines = market.pop("shards", [])
    todo += [("../s/%02x" % i, d) for i, d in enumerate(lines)]
    with ThreadPoolExecutor(16) as ex:
        list(ex.map(lambda a: ST.put(DIR + (a[0][3:] + ".json" if a[0].startswith("../") else "l/%s.json" % a[0]), a[1]), todo))
    how, together, edges = market.pop("how", {}), market.pop("together", []), market.pop("edge", None)
    subject, plugged = market.pop("topics", None), market.pop("plug", None)
    ST.put(DIR + "crash.json", dict(market.pop("crash"), day=now.date().isoformat()))
    crash = market.pop("fell")
    into = plug_in(plugged, index, now) if plugged else []
    reads = market.pop("reads", None)
    if subject:
        doc = topics.build(*subject, now, crash)
        ST.put(topics.KEY, dict(depth.attach(doc, out, *reads) if reads else doc, plug=into))
    if edges:
        ST.put(edge.KEY, edge.build(*edges[:3], lambda k: ST.get(k), {x["id"]: [x["t"], x["l"]] for x in index}, now, edges[3]))
    ST.put(DIR + "causes.json", dict(market.pop("causes"), day=now.date().isoformat(), generated_at=now.isoformat(timespec="seconds")))
    ST.put(DIR + "market.json", market)
    if fresh:
        ST.put(RECORD, frozen, ST.PRIVATE)
    n = {k: sum(1 for x in index if x["vd"] == k) for k in ("before", "with", "none", "short", "blank")}
    doc = {"contract": "watch-barometers.v1", "engine": "watch-barometers", "version": docs.VERSION, "day": now.date().isoformat(),
           "generated_at": now.isoformat(timespec="seconds"), "captured": tv.get("generated_at"), "judged": frozen["judged"], "groups": groups, "families": W.FAMILY,
           "names": {k: v[0] for k, v in M.SUBJECTS.items()}, "counts": dict(n, lists=len(index), rows=total, live=live, how=how), "together": together,
           "tried": frozen["n"], "signals": [s for d in out.values() for s in (docs.signals(d) if d.get("on") else [])], "lists": index}
    tags = colors(tv)
    if tags:
        ST.put(DIR + "colors.json", {"contract": "watch-barometers.colors.v1", "captured": tv.get("generated_at"), "day": doc["day"], "colors": tags})
        mine = {v["id"]: c for c, v in tags.items()}
        doc["lists"] = [dict(x, co=mine[x["id"]]) if x["id"] in mine else x for x in index]
        say = {x["id"]: x["ans"][2] if x.get("ans") else "" for x in index}
        ST.put(DIR + "menu.json", {"contract": "watch-barometers.menu.v1", "day": doc["day"], "lists": len(index),      # the few words his phone's first screen needs
                                   "colors": [[c, v["id"], len(v["s"]), say.get(v["id"], "")] for c, v in tags.items()]})
    ST.put(INDEX, doc)
    ST.put("watch-barometers/v1/digests.json", seen, ST.PRIVATE)
    print("lists", len(index), n, "written", len(todo) - len(lines), "judged again" if fresh else "record as judged " + frozen["judged"])


if __name__ == "__main__":
    main(sys.argv[1:])
