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
import docs
import feeds
import grid as G
import model as M
import record as R
import store as ST
from pathlib import Path

HERE = Path(__file__).resolve().parent
INDEX, DIR = "data/watch-barometers.json", "data/watch-barometers/"
RECORD = "watch-barometers/v1/record.json"
RULES = 4                                              # one more whenever the way rows are read changes: every record is judged again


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
            out[lid] = ("Unnamed list " + (n or lid) if not n or n.isdigit() else n, rows)
    return tv, out


def catalog(lists):
    c = json.loads((HERE / "catalog.json").read_text(encoding="utf-8"))
    cat, tags = {}, {x["t"] for x in c["lists"].values()}
    for lid, (name, ids) in lists.items():
        cat[lid] = c["lists"].get(lid) or M.guess(lid, name, ids, tags)
        tags.add(cat[lid]["t"])
    return c["groups"], cat


def compute(bank, lists, cat, frozen, events, today, month):
    """Everything between the histories and the documents; no storage in here, so a test can run it."""
    g = G.Grid(today=G.iso(today))
    S = bank.series()
    ids = {k: v[1] for k, v in lists.items()}
    t = M.Table(g, S, sorted({s for v in ids.values() for s in v}))
    T, rec = M.targets(t, S)
    tops = [e["d"] for e in events if e["kind"] == "top"]
    keys = {k: "%s|%d" % (cat[k]["k"] + cat[k]["s"] + cat[k]["f"], sum(s in t.ix for s in v)) for k, v in ids.items()}
    fresh = frozen.get("month") != month or frozen.get("rules") != RULES or set(frozen.get("lists") or {}) != set(ids) or any(frozen["keys"].get(k, "").split("|")[0] != keys[k].split("|")[0] for k in ids)
    if fresh:
        A, n = R.build(g, t, T, rec, M.votes(t, T, ids, cat), cat, tops)
        frozen = {"month": month, "rules": RULES, "keys": keys, "lists": A, "n": n, "judged": G.iso(today)}
    A = frozen["lists"]
    V = M.votes(t, T, ids, cat, {k: r["v"] for k, r in A.items()})
    facts = {}
    for s in t.names:
        h = S.get(s)
        m = bank.m.get(s, {})
        facts[s] = {"name": docs.plain(m.get("name"), s), "last": G.iso(min(h[0][-1], today)) if h else None, "open": bool(h) and docs.provider_open(m.get("p"), m.get("via"))}
    out, index = {}, []
    for lid, (name, rows) in lists.items():
        r = A[lid]
        got = V[lid].get(r["v"]) if r["v"] else None
        if got is None:
            index.append(docs.blank_row(lid, name, rows, cat[lid]))
            out[lid] = {"v": docs.VERSION, "id": lid, "t": cat[lid]["t"], "n": name, "l": cat[lid]["l"], "g": cat[lid]["g"], "k": cat[lid]["k"], "verdict": "blank",
                        "rows_n": len(rows), "live": 0, "cut": len(rows) == docs.CUT, "blank": rows[:500], "rows": []}
            continue
        d = docs.list_doc(t, T, rec, lid, name, rows, cat[lid], r, *got, facts, tops, today)
        out[lid] = d
        index.append(docs.index_row(d))
    market = docs.markets(t, T, rec, events)
    market["to"] = facts.get("SPCFD:SPX", {}).get("last")
    return t, frozen, out, index, market, fresh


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
    ids = sorted({s for s in rows if not G.is_expr(s)} | {k for s in rows if G.is_expr(s) for k in G.legs(G.parse(s))} | set(M.CORE))
    log = {"us": feeds.us(bank, ids, today, full=now.day <= 3 and bank.state.get("us_full", 0) < today - 5)}
    print(log, flush=True)
    log["read"] = feeds.refresh(bank, ids, today, **({"budget": 1500, "limit": 20000} if not bank.state.get("day") else {"budget": 700}))
    print(log["read"], flush=True)
    log["central_banks"] = feeds.central_banks(bank, ids, today)
    log["official"] = feeds.official(bank, ids, today)
    log["curves"] = feeds.curves(bank, today)
    log["yields"] = feeds.yields(bank, ids, today)
    log["world_bank"] = feeds.world_bank(bank, ids, today)
    log["breadth"] = breadth.update(bank, today, full=log["us"].get("full", False))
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
    t, frozen, out, index, market, fresh = compute(bank, lists, cat, frozen, events, today, now.strftime("%Y-%m"))
    publish(now, groups, lists, frozen, out, index, market, fresh, len(t.names), len(rows), tv, log)
    print("done", round(time.time() - t0), "s; read %d files, %.0f MB; wrote %d files, %.1f MB" % (ST.READ[0], ST.READ[1] / 1e6, ST.WROTE[0], ST.WROTE[1] / 1e6))


def publish(now, groups, lists, frozen, out, index, market, fresh, live, total, tv, log):
    from concurrent.futures import ThreadPoolExecutor
    seen = json.loads(ST.private("watch-barometers/v1/digests.json") or b"{}")
    todo = []
    for lid, d in out.items():
        h = ST.digest(d)
        if seen.get(lid) != h:
            todo.append((lid, d))
            seen[lid] = h
    with ThreadPoolExecutor(16) as ex:
        list(ex.map(lambda a: ST.put(DIR + "l/%s.json" % a[0], a[1]), todo))
    ST.put(DIR + "market.json", market)
    if fresh:
        ST.put(RECORD, frozen, ST.PRIVATE)
    n = {k: sum(1 for x in index if x["vd"] == k) for k in ("before", "with", "none", "short", "blank")}
    doc = {"contract": "watch-barometers.v1", "engine": "watch-barometers", "version": docs.VERSION, "day": now.date().isoformat(),
           "generated_at": now.isoformat(timespec="seconds"), "captured": tv.get("generated_at"), "judged": frozen["judged"], "groups": groups,
           "names": {k: v[0] for k, v in M.SUBJECTS.items()}, "counts": dict(n, lists=len(index), rows=total, live=live, cut=sum(x["c"] for x in index)),
           "tried": frozen["n"], "signals": [s for d in out.values() for s in (docs.signals(d) if d.get("on") else [])], "lists": index}
    ST.put(INDEX, doc)
    ST.put("watch-barometers/v1/digests.json", seen, ST.PRIVATE)
    print("lists", len(index), n, "written", len(todo), "judged again" if fresh else "record as judged " + frozen["judged"])


if __name__ == "__main__":
    main(sys.argv[1:])
