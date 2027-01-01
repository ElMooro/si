#!/usr/bin/env python3
"""build - every night: today's reading of each indicator written from Khalid's notes, its tested record, and a few new ones the AI
writes and tests by itself (Khalid, 2026-12-28: "ai should try to develop new indicators based solely on my brain notes and put
them under khalid on chart"). Free: it runs on GitHub's machine and starts nothing on AWS. "dry" as an argument writes nothing.

Public: data/khalid-indicators.json (names, words made from the formulas, readings, records) and one file of daily readings per
indicator. Private (khalid-ind/): the ledger of every idea tried, and each day's reading as it was published, which is what an
indicator is graded on from the day it was written. No note and no part of one is read here: only rules."""
from __future__ import annotations

from concurrent.futures import ProcessPoolExecutor
from datetime import datetime, timezone
import sys
import time

import numpy as np

import load as L
import atoms as A
import gauges as GG
import propose as X
import tools as TT
import trial as T
import tune as U
import series as Q

STATE = L.PRIV + "state.json"
KIND = {"dip": "danger", "fall": "danger", "rise": "chance", "dollar": "chance", "gold": "chance", "tech": "chance", "yields": "chance"}
SHORT = {"spx": "S&P 500", "ndx": "Nasdaq 100", "small": "small companies", "eem": "emerging markets", "hsi": "Hong Kong", "nikkei": "Japan", "dax": "Germany", "banks": "banks", "staples": "staples",
         "cyclical": "cyclicals", "industry": "industrials", "utilities": "utilities", "semis": "chips", "energy": "energy", "homes": "real estate", "bond": "Treasuries", "longbond": "long Treasuries", "y3m": "3-month yield",
         "y2": "2-year yield", "y5": "5-year yield", "y10": "10-year yield", "y30": "30-year yield", "fed": "Fed rate", "real10": "real yield", "hopes": "expected inflation", "hy": "junk spread", "ccc": "CCC spread",
         "ig": "company spread", "baa": "Baa spread", "cp": "commercial paper", "vix": "VIX", "vix3m": "3-month VIX", "bondvol": "bond swings", "fxvol": "dollar swings", "swings": "stock swings", "dxy": "dollar", "jpy": "yen",
         "aud": "Aussie dollar", "krw": "won", "cny": "yuan", "chf": "Swiss franc", "fedassets": "Fed balance sheet", "tga": "Treasury cash", "rrp": "cash at the Fed", "reserves": "bank reserves", "netliq": "Fed liquidity",
         "claims": "jobless claims", "credit": "bank credit", "jobless": "jobless rate", "jobless3": "jobless rate", "jobs": "job growth", "cpi": "inflation", "corecpi": "core inflation", "permits": "permits", "starts": "housing starts",
         "output": "factory output", "orders": "goods orders", "mood": "consumer mood", "sales": "retail sales", "m2": "money supply", "abroad": "stocks abroad", "tech": "technology", "health": "health care", "materials": "materials", "junk": "junk bonds", "corporate": "company bonds", "embond": "emerging bonds", "gas": "natural gas", "eur": "euro", "gbp": "pound",
         "mortgage": "mortgage rate", "lending": "bank lending rules", "business": "business loans", "gold": "gold", "silver": "silver", "copper": "copper", "oil": "oil", "btc": "bitcoin",
         "bund": "German 10-year yield", "bund3": "German 3-month rate", "jgb": "Japan's 10-year yield", "btp": "Italian yield", "unemp": "jobless rate", "margin": "margin debt", "cape": "stock prices to earnings", "above200": "stocks above 200-day",
         "highs": "new highs", "fails": "Treasury fails", "repogap": "repo stress", "swap": "swap lines", "window": "discount window", "auction": "auction demand", "bids": "auction bids", "custody": "foreign custody", "hideout": "money funds",
         "crowdlead": "broken leaders", "crowdfail": "failed breakouts", "crowdsell": "stocks under selling", "crowdsplit": "highs and lows at once", "deposits": "bank deposits", "mxn": "peso", "brl": "Brazilian real", "zar": "rand", "inr": "rupee", "y1": "1-year yield", "eth": "Ether", "toplike": "likeness to a past top", "unpaid": "unpaid loans", "homeprice": "home prices", "factoryprice": "factory prices", "profits": "company profits", "bondlink": "stock and bond link", "dollarlink": "stock and dollar link"}
TITLE = {"dip": "AI dip warning", "fall": "AI crash warning", "rise": "AI good times gauge", "dollar": "AI dollar gauge", "gold": "AI gold gauge", "tech": "AI Nasdaq gauge", "yields": "AI yield gauge"}
SPEAKS = {"dip": "a 5% fall", "fall": "a 10% fall", "rise": "a rising S&P 500", "dollar": "a rising dollar", "gold": "rising gold", "tech": "the Nasdaq 100 beating the S&P 500", "yields": "rising long yields"}
ORDER = {"edge": 0, "held": 1, "hint": 2, "short": 3, "none": 4}
SPAN = {63: "3 months", 126: "6 months", 252: "a year"}
COPY = .8
MOST, PER_CLAIM_FIRST = 12, 3                      # AI-written ones shown at once; how many a claim may send to the unseen years on the first night


def short(x):
    a, s, b = A.split(x)
    return SHORT[a] if not s else "%s %s %s" % (SHORT[a], "/" if s == "/" else "minus", SHORT[b])


def ask_words(c):
    n = {"spx": "the S&P 500", "dxy": "the dollar index", "gold": "gold", "ndx/spx": "the Nasdaq 100 against the S&P 500", "y10": "the 10-year Treasury yield", "eem": "emerging markets", "btc": "Bitcoin", "oil": "oil", "longbond": "long Treasuries", "jpy": "yen per dollar",
         "banks/spx": "bank stocks against the S&P 500", "energy/spx": "energy stocks against the S&P 500", "small/spx": "small companies against the S&P 500",
         "abroad": "stocks outside the US", "hsi": "Hong Kong stocks", "silver": "silver"}[c["of"]]
    s = {252: "12 months"}.get(c["n"], SPAN[c["n"]])
    if c["what"].startswith("fall"):
        return "%s falls %s%% or more within %s" % (n, c["what"][4:], s)
    return "%s over the next %s" % (n, s)


def recipe_key(r):
    return "%s>%s:%s:%d:%s" % (r["claim"]["of"], r["claim"]["what"], r["how"], r["claim"]["n"], ",".join(sorted(A.key(p) for p in r["parts"])))


def rules(log):
    """his ideas as rules: the reviewed ones and those the market AI has found in his newer notes. -> (rules, counts)"""
    import brain as B
    import store as S
    out = [dict(r, n=1) for r in B.RL.RULES2]
    kept = S.get(B.KEPT, S.PRIVATE) or {}
    new = [r for r in (kept.get("rules") or {}).values() if r.get("expr") and r.get("target") and r.get("dir")]
    for r in new:
        out.append({"expr": r["expr"], "target": r["target"], "dir": r["dir"], "n": r.get("n") or 1})
    links = S.get(S.PRIV + "brain/links.json", S.PRIVATE) or {}          # what the free local model understood, note by note (scripts/market_ai/reader.py)
    rows = links if isinstance(links, list) else links.get("rows") or links.get("links") or links.get("ideas") or []
    rows = list(rows.values()) if isinstance(rows, dict) else rows
    read = [z for z in rows if isinstance(z, dict) and isinstance(z.get("rule"), dict) and z["rule"].get("expr") and z["rule"].get("target") and z["rule"].get("dir")]
    heard = sum(z.get("n") == 0 for z in read)                          # said in videos only: other people's words, never a rule of his
    read = [z for z in read if z.get("n") != 0]
    for z in read:
        n = z.get("n") or z.get("notes") or 1
        out.append({"expr": z["rule"]["expr"], "target": z["rule"]["target"], "dir": z["rule"]["dir"], "n": len(n) if isinstance(n, list) else n if isinstance(n, (int, float)) else 1})
    log("rules: %d reviewed, %d found by pattern, %d by the reader (%s notes read); %d heard only in videos are left out" % (len(B.RL.RULES2), len(new), len(read), kept.get("read"), heard))
    return out, {"reviewed": len(B.RL.RULES2), "found": len(new) + len(read), "notes": int(kept.get("read") or 0)}


def whole(desk, pool):
    """every idea of one kind at once, each weighing as much as he comes back to it. -> 0..100 each day, how many genes"""
    P = np.array([desk.place(z["part"]) for z in pool])
    w = np.array([z["w"] for z in pool])[:, None]
    ok = np.isfinite(P)
    tot = (ok * w).sum(0)
    v = np.where(tot >= .4 * w.sum(), (np.where(ok, P, 0) * w).sum(0) / np.maximum(tot, 1e-9), np.nan)
    return A.place(v), P


D = None                                            # the desk, shared with the worker processes


def _judge(a):
    v, claim = a
    return T.judge(v, D.raw(claim["of"]), D.days, claim, Q.dn(T.SPLIT), Q.dn(T.START))


def _tune(a):
    g, v, claims = a
    return U.decide(D, g, v, claims, Q.dn(T.START), Q.dn(T.SPLIT))


def ranked(z):
    return (ORDER[z["verdict"]], (z["late"] or {}).get("p") or 1)


def tuning(st, work, log):
    """each indicator's one tweak, decided once in its life. work: [(id, {how, parts, of}, readings, [(question, record)])]. -> tries it took in all"""
    todo = []
    for i, g, v, qs in work:
        if i in st["tuned"]:
            continue
        qs = sorted(qs, key=lambda z: ranked(dict(z[1], verdict=T.verdict(z[1], 0, z[0]["dir"]))))      # the question it is known for first
        if qs[0][1]["early"] and qs[0][1]["late"]:
            todo.append((i, g, v, [z[0] for z in qs], qs[0][1]))
    with ProcessPoolExecutor(4) as ex:
        for (i, g, v, cs, r), d in zip(todo, ex.map(_tune, [t[1:4] for t in todo])):
            if d.get("better"):
                new = T.judge(U.make(D, g, v, d["way"]), D.raw(cs[0]["of"]), D.days, cs[0], Q.dn(T.SPLIT), Q.dn(T.START))
                d["better"] = ORDER[T.verdict(new, 0, cs[0]["dir"])] <= ORDER[T.verdict(r, 0, cs[0]["dir"])] and T.sided(new["late"], cs[0]["dir"])
            st["tuned"][i] = dict(d, on=int(D.days[-1]))
            log("tweak %-12s tried %d, picked %s, early %s, late %s -> %s" % (i, d["tried"], d["way"], d["early"], d["late"], "in" if d.get("better") else "stays as it was"))
    t = st["tuned"].values()
    picked = [d for d in t if d["way"]]
    log("tweaks: %d indicators, %d tried, %d picked on the early years, %d of them better on the later ones, %d in" % (len(t), sum(d["tried"] for d in t), len(picked), sum(bool(d["late"]) and d["late"]["gain"] > 0 for d in picked), sum(bool(d.get("better")) for d in t)))


def _breed(a):
    c, pool, seed = a
    b = X.Breeder(D, X.CLAIMS[c], pool, Q.dn(T.START), Q.dn(T.SPLIT), seed)
    out = []
    for k in b.breed()[:120]:
        r = b.recipe(k)
        out.append((r, A.blend(D, r)[0]))
    return c, out


def alike(u, v):
    m = np.isfinite(u) & np.isfinite(v)
    return m.sum() > 500 and abs(np.corrcoef(u[m], v[m])[0, 1]) > .7


def spells_of(v, claim, days):
    """the times it went high since 1996, and what came of each: [[day, 1 it happened / 0 it did not / None too soon]]"""
    y = T.outcome(D.raw(claim["of"]), claim)
    on = np.isfinite(v) & (v >= T.HIGH) & (days >= Q.dn(T.START))
    out = []
    for i in T.spells(on, days):
        z = y[i]
        out.append([int(days[i]), None if not np.isfinite(z) else int(z > .5) if claim["what"].startswith("fall") else int(z > 0)])
    return out


def live(day_reading, claim, days):
    """graded on the readings as published, from the day it was written: {days, first, order} once enough days have run out."""
    if not day_reading:
        return None
    y = T.outcome(D.raw(claim["of"]), claim)
    at = {int(d): i for i, d in enumerate(days)}
    g = [(float(r), y[at[int(d)]]) for d, r in day_reading.items() if int(d) in at and np.isfinite(y[at[int(d)]])]
    out = {"days": len(g), "since": min(int(d) for d in day_reading)}
    if len(g) >= 126:
        a, b = np.array([z[0] for z in g]), np.array([z[1] for z in g])
        f = claim["what"].startswith("fall")
        if not f or (b.sum() > 5 and (1 - b).sum() > 5):
            out["order"] = round(float(T.order(a * claim["dir"], b, f)), 1)
    return out


def main(argv):
    global D
    dry, t0, log = "dry" in argv, time.time(), lambda *a: print(*a, flush=True)
    ser, notes = L.load(log)
    if "px:SPY" not in ser:
        raise SystemExit("no S&P 500 closes today: nothing written, yesterday's stays")
    days = ser["px:SPY"].t
    D = A.Desk(ser, days)
    R, count = rules(log)
    G = X.genes(R)
    log("genes: " + ", ".join("%s %d" % (c, len(v)) for c, v in G.items()))
    st = L.private(STATE)
    st.setdefault("tries", []), st.setdefault("bred", []), st.setdefault("born", {}), st.setdefault("said", {}), st.setdefault("genes", {}), st.setdefault("tuned", {})
    today, stamp = int(days[-1]), datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

    items = []
    for w in GG.WHOLE:
        pool = list(G[w["of"]].values())
        v, P = whole(D, pool)
        top, seen = [], set()                       # the twelve he mentions most, one view of each reading
        for n in sorted(range(len(pool)), key=lambda i: -(pool[i]["w"] if np.isfinite(P[i, -1]) else 0)):
            if pool[n]["part"]["x"] not in seen and len(top) < 12:
                seen.add(pool[n]["part"]["x"])
                top.append(n)
        items.append(dict(w, by="notes", v=v, asks=GG.ASK[w["kind"]], ideas=len({k for z in pool for k in z["from"]}), n_parts=len(pool), parts=[dict(pool[i]["part"], w=round(pool[i]["w"], 1)) for i in top], how="avg"))
    for g in GG.ALL:
        v, _ = A.blend(D, dict(g, how=g["how"]))
        items.append(dict(g, by="notes", v=v, asks=g.get("ask") or GG.ASK[g["kind"]], ideas=len(g["from"]), n_parts=len(g["parts"])))

    # a newer one that says nearly the same as an older one isn't a new indicator: it isn't shown, but its questions still count as tries
    copies, kept = 0, []
    for i in items:
        near = [(abs(np.corrcoef(i["v"][m], o["v"][m])[0, 1]), o["id"]) for o in kept for m in [np.isfinite(i["v"]) & np.isfinite(o["v"])] if m.sum() > 500]
        if near and max(near)[0] > COPY:
            log("a near copy: %s of %s (%.2f)" % ((i["id"],) + max(near)[::-1]))
            copies += len(i["asks"])
        else:
            kept.append(i)
    items = kept

    # the AI's own: one kind of question a night, and at once every kind his newest notes say something new about
    born_genes = {c: sorted(v) for c, v in G.items()}
    fresh = [c for c in G if st["genes"].get(c) is not None and set(born_genes[c]) - set(st["genes"][c])]
    first = not st["genes"]
    turn = list(X.CLAIMS)[today % len(X.CLAIMS)]
    todo = list(X.CLAIMS) if first else sorted(set(fresh) | ({turn} if st.get("last") != today else set()))      # a second run on the same day asks nothing twice
    st["last"] = today
    st["genes"] = born_genes
    tried = {t["key"] for t in st["tries"]}
    old = [(r, A.blend(D, r)[0]) for r in st["bred"]]
    seen_v = {}
    for t in st["tries"]:
        if t.get("recipe"):
            seen_v.setdefault(t["claim"], []).append(A.blend(D, t["recipe"])[0])
    new = []
    with ProcessPoolExecutor(4) as ex:
        for c, out in ex.map(_breed, [(c, list(G[c].values()), today * 7 + i) for i, c in enumerate(todo)]):
            room = PER_CLAIM_FIRST if first else 1
            for r, v in out:
                if room <= 0:
                    break
                if recipe_key(r) in tried or r["fit"] < 53 or any(alike(v, u) for u in seen_v.get(c, [])):
                    continue
                r.update(kind=KIND[c], ask=c, born=today)
                seen_v.setdefault(c, []).append(v)
                new.append((r, v))
                room -= 1
        log("the AI wrote %d new (%s)" % (len(new), ", ".join(todo)))
        # every question of every indicator goes through the same test
        work = [(i["v"], q) for i in items for q in i["asks"]] + [(v, r["claim"]) for r, v in old + new]
        res = list(ex.map(_judge, work, chunksize=2))
    for (r, v), j in zip(new, res[-len(new):] if new else []):
        st["tries"].append({"key": recipe_key(r), "claim": r["ask"], "on": today, "late": j["late"] and j["late"]["p"], "recipe": {k: r[k] for k in ("how", "claim", "parts", "from", "kind", "ask", "born", "fit")}})
    nf = sum(len(i["asks"]) for i in items)
    at, jobs = 0, []
    for i in items:
        jobs.append((i["id"], i, i["v"], list(zip(i["asks"], res[at:at + len(i["asks"])]))))
        at += len(i["asks"])
    for (r, v), j in zip(old + new, res[nf:]):
        if T.verdict(j, 0, r["claim"]["dir"]) in ("held", "hint"):
            jobs.append((ai_id(r), r, v, [(r["claim"], j)]))
    tuning(st, jobs, log)
    tn = st["tuned"].values()
    lev = TT.levels(D, Q.dn(T.SPLIT), Q.dn(T.START))                   # his levels: one question each, counted with the rest
    ps = [j["late"] and j["late"]["p"] for j in res[:nf]] + [t["late"] for t in st["tries"]] + [z["late"] and z["late"]["p"] for z in lev] + [z["late"] and z["late"]["p"] for z in tn if z["way"]] + [None] * (GG.SEEN_WHILE_WRITING + copies + sum(z["tried"] - bool(z["way"]) for z in tn))
    cut = T.bar(ps)
    log("%d questions put to the unseen years in all; the bar is p <= %s" % (len(ps), cut))

    k, shown = 0, []
    for i in items:
        rec = []
        for q in i.pop("asks"):
            j = res[k]
            k += 1
            rec.append({"ask": ask_words(q), "claim": q, "verdict": T.verdict(j, cut, q["dir"]), **j})
        rec.sort(key=lambda z: (ORDER[z["verdict"]], (z["late"] or {}).get("p") or 1))
        turned = all(z["early"] and z["late"] and z["early"]["order"] < 45 and z["late"]["order"] < 48 for z in rec)
        shown.append(dict(i, records=rec, verdict=rec[0]["verdict"], **({"turned": True} if turned else {})))
    mine = []
    for n, (r, v) in enumerate(old + new):
        j = res[nf + n]
        ver = T.verdict(j, cut, r["claim"]["dir"])
        nm = " + ".join(short(p["x"]) for p in r["parts"])
        mine.append({"id": ai_id(r), "name": "%s: %s" % (TITLE[r["ask"]], nm), "kind": r["kind"], "how": r["how"], "by": "ai", "born": r["born"], "from": r["from"], "ideas": len(r["from"]),
                     "idea": ("Your AI put together conditions your notes tie to %s: " % SPEAKS[r["ask"]] + "; ".join(A.words(p) for p in r["parts"]) + ". " + ("It counts only when all of them come together." if r["how"] == "all" else "It counts how many of them are there.")),
                     "parts": r["parts"], "n_parts": len(r["parts"]), "v": v, "records": [{"ask": ask_words(r["claim"]), "claim": r["claim"], "verdict": ver, **j}], "verdict": ver, "recipe": r})
    mine = [m for m in mine if m["verdict"] in ("edge", "held", "hint")]
    mine.sort(key=lambda m: (ORDER[m["verdict"]], m["records"][0]["late"]["p"]))
    st["bred"] = [{k2: m["recipe"][k2] for k2 in ("how", "claim", "parts", "from", "kind", "ask", "born", "fit")} for m in mine[:MOST]]
    shown += mine[:MOST]

    # from the third round on (Dec 29 2026) an indicator goes on the chart only when its record shows something; the others are named with their scores
    out = [i for i in shown if i["id"] in GG.LEFT_OUT]
    shown = [i for i in shown if i["id"] not in GG.LEFT_OUT]
    left = [{"name": i["name"], "ask": i["records"][0]["ask"], **{h: (i["records"][0][h] or {}).get("order") for h in ("early", "late")}} for i in out]

    # a tweak that made it: the changed gauge takes the indicator's place, name and tag; the first version goes beside it
    with ProcessPoolExecutor(4) as ex:
        swap = [i for i in shown if st["tuned"].get(i["id"], {}).get("better")]
        for i in swap:
            i["v0"], i["v"] = i["v"], U.make(D, i, i["v"], st["tuned"][i["id"]]["way"])
        got = iter(list(ex.map(_judge, [(i["v"], r["claim"]) for i in swap for r in i["records"]], chunksize=2)))
        for i in swap:
            t = st["tuned"][i["id"]]
            i["first"] = {"records": i["records"], "verdict": i["verdict"], "parts": [dict(p) for p in i["parts"]], "how": i["how"]}
            i["records"] = [dict({"ask": r["ask"], "claim": r["claim"]}, **dict(j, verdict=T.verdict(j, cut, r["claim"]["dir"]))) for r in i["records"] for j in [next(got)]]
            i["verdict"], i["parts"] = i["records"][0]["verdict"], U.parts_for(t["way"], i["parts"])
            i["how"] = t["way"] if t["way"] in ("all", "avg") else i["how"]
            i["tweak"] = {"what": U.WAYS[t["way"]][0], "why": U.WAYS[t["way"]][1], "tried": t["tried"], "on": t["on"], "late": t["late"]}

    doc = {"version": "1.2.0", "as_of": Q.ds(today), "generated_at": stamp, "high": T.HIGH, "split": T.SPLIT, "missing": notes[:12],
           "source": count, "tried": {"questions": len(ps), "ai": len(st["tries"]), "ai_tonight": len(new), "bar": cut,
                                      "ai_kept": len(st["bred"]), "ai_failed": len(st["tries"]) - len(st["bred"]),
                                      "tweaks": sum(z["tried"] for z in tn), "tweaked": sum("tweak" in i for i in shown), "tweaks_picked": sum(bool(z["way"]) for z in tn)}, "left_out": left, "items": []}
    keep = np.flatnonzero(days >= Q.dn(T.START))
    files = {}
    pub = lambda i, v, c: {"id": i, "as_of": Q.ds(today), "d0": int(days[keep[0]]), "gap": [0] + [int(x) for x in np.diff(days[keep])],  # noqa: E731
                           "v": [None if not np.isfinite(x) else round(float(x), 1) for x in v[keep]], "spells": spells_of(v, c, days)}

    def stands(key, v, z, c):
        """what is shown of one version: today's reading, its parts now, its grades on the days since it was first published"""
        said = st["said"].setdefault(key, {})
        ok = np.flatnonzero(np.isfinite(v))
        if not len(ok):
            return False
        if np.isfinite(v[-1]):
            said.setdefault(str(today), round(float(v[-1]), 1))
        yr = v[max(0, ok[-1] - 252)]
        for p in z["parts"]:
            q = {k: p[k] for k in ("x", "op", "want", "n") if k in p}
            a, b = D.value(q)[-1], D.place(q)[-1]
            p.update(words=A.words(q), now=None if not np.isfinite(a) else round(float(a), 2), place=None if not np.isfinite(b) else round(float(b)), unit="%" if q["op"] != "level" and A.unit(q["x"]) == "price" or q["x"] in A_YEARLY else "pts")
        z["today"] = {"d": int(days[ok[-1]]), "v": round(float(v[ok[-1]]), 1), "year": None if not np.isfinite(yr) else round(float(yr), 1)}
        z["live"] = live(said, c, days)
        return True
    for i in shown:
        v, v0 = i.pop("v"), i.pop("v0", None)
        i.pop("recipe", None), i.pop("of", None), i.pop("ask", None), i.pop("from", None)
        i.setdefault("born", st["born"].setdefault(i["id"], today))
        c = i["records"][0]["claim"]
        if not stands(i["id"] + ("~t" if v0 is not None else ""), v, i, c):
            log("no reading:", i["id"])
            continue
        if v0 is not None:
            stands(i["id"], v0, i["first"], c)
            i["first"]["records"] = [{k: x for k, x in r.items() if k != "claim"} for r in i["first"]["records"]]
            files[i["id"] + "-first"] = pub(i["id"], v0, c)
        i["claims"] = [r.pop("claim") for r in i["records"]]
        files[i["id"]] = pub(i["id"], v, c)
        doc["items"].append(i)
    doc["items"].sort(key=lambda i: (ORDER[i["verdict"]], i["claims"][0]["of"] != "spx", i["id"] != "braindanger", ((i.get("first") or i)["records"][0]["late"] or {}).get("p") or 1))      # a tweak doesn't shuffle the list
    for i in doc["items"]:
        r = i["records"][0]
        f = lambda z: "-" if not z else "%s p %s, high %s usual %s, %s times" % (z["order"], z["p"], z["high"], z["usual"], z["times"])
        log("%-12s %-5s | %s | %s | %s" % (i["id"], i["verdict"], r["ask"], f(r["early"]), f(r["late"])))
    spx = ser["px:SPY"]
    files["tops"] = TT.tops_file(spx.t, spx.v, Q.ds)
    for z in lev:
        z["verdict"], z["ask"] = T.verdict(z, cut, z["claim"]["dir"]), ask_words(z.pop("claim"))
        log("level %-10s %-5s | now %s, passed %s, %s times | %s | %s | %s" % (z["id"], z["verdict"], z["now"], z["on"], z["times"], z["ask"], f(z["early"]), f(z["late"])))
    y = [T.outcome(D.raw("spx"), q)[days >= Q.dn(T.START)] for q in (TT.UP, TT.FALL)]
    files["levels"] = {"as_of": Q.ds(today), "usual": {"up": round(float(np.nanmean(y[0])), 2), "fall": round(float(np.nanmean(y[1])) * 100, 1)}, "rows": lev}
    files["links"] = TT.links_file(D, {"chf": 1, "krw": 1, "aud": 1}, Q.dn(T.SPLIT), Q.dn(T.START), Q.ds)
    log("moves with: %d readings, %d weeks, as of %s, record %s" % (len(files["links"]["rows"]), len(files["links"]["weeks"]), files["links"]["as_of"], files["links"]["score"]))
    files["falls"] = TT.falls_file(D, Q.dn(T.SPLIT), Q.dn(T.START), Q.ds)
    log("takes a fall: %d falls, off its high %s%%, record %s" % (len(files["falls"]["falls"]), files["falls"]["off"], files["falls"]["score"]))
    log("tops: " + ", ".join("%s %s%%" % (Q.ds(t["day"]), t["fall"]) for t in files["tops"]["tops"]))
    if not dry:
        for key, f in files.items():
            L.put(L.PUB[1] + key + ".json", f)
        L.put(STATE, st, private=True)
        L.put(L.PUB[0], doc)
    log("%s, %d s" % ("dry run, nothing written" if dry else "written", time.time() - t0))
    return doc, files


A_YEARLY = {"cpi", "corecpi", "permits", "starts", "output", "orders", "sales", "m2", "jobs"}


def ai_id(r):
    return "ai" + format(abs(hash_(recipe_key(r))) % 16 ** 6, "06x")


def hash_(s):
    import hashlib
    return int(hashlib.sha256(s.encode()).hexdigest()[:12], 16)


if __name__ == "__main__":
    main(sys.argv[1:])
