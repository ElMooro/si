#!/usr/bin/env python3
"""daily - one day of the market AI: gather, grade, learn, check, predict, publish.

Order matters. Everything is worked out first and written last, so a run that fails anywhere leaves yesterday's version and
yesterday's predictions exactly as they were. The day's predictions are written once and can't be written again."""
from __future__ import annotations

import multiprocessing
import os
import pickle
import sys
import time
from datetime import datetime, timedelta, timezone

for _k in ("OPENBLAS_NUM_THREADS", "OMP_NUM_THREADS"):
    os.environ[_k] = "1"
import numpy as np  # noqa: E402

import assets as A  # noqa: E402
import attention  # noqa: E402
import brain as B  # noqa: E402
import cross as C  # noqa: E402
import grades as G  # noqa: E402
import health  # noqa: E402
import learn as L  # noqa: E402
import mistakes as E  # noqa: E402
import models as M  # noqa: E402
import progress as D  # noqa: E402
import series as Q  # noqa: E402
import sources  # noqa: E402
import stocks as K  # noqa: E402
import store as S  # noqa: E402
import targets as T  # noqa: E402
import versions as V  # noqa: E402
import web  # noqa: E402

VERSION = "1.3.0"
DOC, CALLS, PCALLS, GRADES = "data/market-ai.json", S.PUB + "calls/%s.json", S.PRIV + "calls/%s.json", S.PRIV + "grades.json"
HIST, STAND, LOG = S.PUB + "history.json", S.PRIV + "standing.json", S.PRIV + "log.json"
ORDER = "each on everything"
STUDIED = {"stocks": ("trees, taught on 1 month", "fwd1", 1), "funds": ("trees, taught on 3 months", "fwd3", 3)}   # picked on 2003-2010
OTHER_TRIES = 14 + 14 + 9 + 24   # orders and odds of the markets, seven rankings each of stocks and funds, nine band widths, corrections, notes and lookups
CLAIMS, ORDERS, HANDED = S.PRIV + "claims/ledger.json", S.PRIV + "school/order.npz", "/tmp/market_ai_gathered.pkl"      # what school.py leaves for this run, and this run for it
T0 = time.time()


def log(*a):
    print("%5.0fs" % (time.time() - T0), *a, flush=True)


def r4(x):
    return None if x is None or not np.isfinite(x) else round(float(x), 4)


def small(j):
    return None if not j else {k: (r4(v) if isinstance(v, float) else v) for k, v in j.items()}


# ---------------------------------------------------------------- risk, liquidity, plumbing
def macro_job(a):
    kind, i, j = a
    P, ts = W["P"], W["ts"]
    if kind == "recipe":
        r = T.compare(P, ts[i], [T.plans()[j]])
        return a, (r[0] if r else None)
    t, (method, inputs) = ts[i], j
    fit = next(f for m, n, f in T.plans() if m == method and (n or "itself") == inputs)
    cols = T.columns(P, t, None if inputs == "itself" else inputs)
    nm = [W["cols"][c] for c in cols]
    raw = W["raw"][i]
    return a, V.teach(P["X"][:, cols], nm, t, P["days"], t["h"], fit, raw, int(P["days"][-1]), max(1, t["h"] // 7))


def order_job(web_too):
    P, ids, vol, fwd = W["P"], W["ids"], W["vol"], W["fwd"]
    cols = T.pick(P, "everything" if web_too else "without the web")
    return A.each(P, ids, vol, fwd[28], 28, L.ridge(10.0), cols)


def order_version(P, ids, vol, fwd, cols, last):
    """one taught weighting a market, live and exam copies."""
    X, days, out = P["X"][:, cols], P["days"], {}
    for part, cut in (("live", last + 1), ("exam", last - V.EXAM - 28)):
        d = {}
        for i, a in enumerate(ids):
            y = np.clip(fwd[i] / (vol[i] * np.sqrt(28 / 365)), -3, 3)
            tr = np.isfinite(y) & (days + 28 < cut)
            if tr.sum() >= 300:
                f = L.ridge(10.0)(X[tr], y[tr])
                d[a] = {"k": "line", "w": M._b(f.w), "mu": M._b(f.mu), "b": f.ym}
        out[part] = {"cut": int(cut), "n": [W["cols"][c] for c in cols], "m": d}
    return out


def order_scores(part, ids, X, ix):
    out = np.full((len(ids), len(X)), np.nan)
    Z = np.nan_to_num(M._take(part, X, ix))
    for i, a in enumerate(ids):
        m = part["m"].get(a)
        if m:
            out[i] = (Z - M._f(m["mu"])) @ M._f(m["w"]) + m["b"]
    return out


def order_exam(part, P, ids, ix, fwd, last):
    te = np.flatnonzero((P["days"] >= last - V.EXAM - 28) & (P["days"] + 28 <= last))
    s, rk, ics = order_scores(part, ids, P["X"][te], ix), lambda z: np.argsort(np.argsort(z)), []
    for c, t in enumerate(te):
        a = np.flatnonzero(np.isfinite(s[:, c]) & np.isfinite(fwd[:, t]))
        if len(a) >= 12:
            ics.append(np.corrcoef(rk(s[a, c]), rk(fwd[a, t]))[0, 1])
    return float(np.mean(ics)) if ics else None


# ---------------------------------------------------------------- stocks and funds
BASE = "its own method"


def ways_of(P, sc, kind, target, k, notes_like, web_kept, last):
    """the ways of picking on trial beside the one in use: every one scored on the same past months and graded on the same live days."""
    z = lambda a: (a - np.nanmean(a, 0)) / (np.nanstd(a, 0) + 1e-9)  # noqa: E731
    out = {BASE: sc, "corrected by its own mistakes": E.corrected(P, sc, target, k, C.fit_trees(leaves=6, rounds=80, child=1500), strength=.5, last=last),
           "corrected by its last two years of mistakes": E.corrected(P, sc, target, k, C.fit_line(0.05), lookback=24, strength=.5, last=last)}
    if kind == "stocks":
        if notes_like:
            his = B.ranking(P, notes_like)
            out["your notes' way alone"] = his
            out["with your notes' way added"] = np.where(np.isfinite(his), z(np.where(np.isfinite(his), sc, np.nan)) + .5 * z(his), z(sc))
        if web_kept and web_kept.get("v"):
            v = attention.features(P, web_kept)["lookups against a year ago"].astype(float)
            out["with company lookups from the web"] = np.where(np.isfinite(v), z(np.where(np.isfinite(v), sc, np.nan)) - .3 * z(v), z(sc))
    return out


def names_part(kind, stand, new, news, notes_like, done, dry, closed=False):
    method, target, k = STUDIED[kind]
    P = K.panel(kind, log=log, late=k)
    fit, n, last = C.METHODS["trees"], P["ok"].shape[1], P["last"]                    # last: the newest finished month
    sc = C.walk(P, target, fit, 2003, k)
    log(kind, "record learned")
    names = list(P["feats"])
    kk = "funds" if kind == "funds" else "stocks"
    groups = {"S&P 500": P["member"] & P["ok"], "all": P["ok"]} if kind == "stocks" else {"all": P["ok"]}
    old = stand.get(kind)
    cur = S.get(old["at"], S.PRIVATE) if old else None

    import lightgbm as lgb
    span = range(max(12, last - 11 - k), last - k + 1)            # the newest twelve months whose outcome is known
    ic = lambda s: float(np.nanmean([_ic(s[:, j], P[target][:, j], P["ok"][:, j]) for j in span]))  # noqa: E731

    def booster(doc):
        b = lgb.Booster(model_str=doc["m"])
        order = [names.index(x) if x in names else None for x in doc["n"]]
        take = lambda X: np.column_stack([X[:, i] if i is not None else np.full(len(X), np.nan) for i in order]).astype(np.float32)  # noqa: E731
        return (lambda X: b.predict(take(X))), (lambda X: b.predict(take(X), pred_contrib=True)[:, :-1])
    f, b, m = C.teach(P, target, fit, k, last, late=True)
    f2, b2, _ = C.teach(P, target, fit, k, span[0] - 1)
    fresh = {"made": news["as_of"], "recipe": [method, "its own prices, statements and insiders"], "lessons": m, "month": P["months"][last], "live": {"n": names, "m": b.model_to_string()},
             "exam": {"n": names, "m": b2.model_to_string()}}
    day1 = D.first_version(kind)
    a_first = ic(C.score(P, booster(day1["exam"])[0], span)) if day1 else None
    a_new = ic(C.score(P, f2, span))
    a_old = ic(C.score(P, booster(cur["exam"])[0], span)) if cur else None
    if closed and cur:                                            # no new closes, so nothing new to learn the ranking from
        use, what = cur, "closed"
    elif a_old is None or a_new >= a_old - 1e-9:
        use, what = fresh, "first" if not cur else "new"
    else:
        use, what = cur, "kept"
    news["diary"].append({"id": kind, "name": "Ranking of stocks" if kind == "stocks" else "Ranking of ETFs", "what": what, "now": r4(a_new if use is fresh else a_old), "tried": r4(a_new), "was": r4(a_old), "first": r4(a_first), "usual": None, "better": "higher",
                          "lessons": m, "since": use["made"]})
    news["learning"].append({"id": kind, "what": what, "exam_new": r4(a_new), "exam_old": r4(a_old), "lessons": m, "in_use": use["made"], "better": "higher"})
    if use is fresh:
        new[kind] = fresh
    score, push = booster(use["live"])
    sc[:, -1] = C.score(P, score, [n - 1])[:, -1]                 # today: by the version in use
    # ---- other ways of picking: his notes, the web, its own mistakes
    web_kept = None
    if kind == "stocks":
        web_kept = S.get(attention.KEPT, S.PRIVATE)
        full = lambda k: sum(len(v) > 24 for v in ((k or {}).get("v") or {}).values())  # noqa: E731
        news["companies"] = [full(web_kept), full(web_kept)]
        try:
            by_size = np.argsort(-np.nan_to_num(P["feats"]["size"][:, -1], nan=-9))         # the largest first: they are asked first
            seen = [P["names"][i] for i in by_size if P["ok"][i, -40:].any()]
            web_kept = attention.load(seen, K.shift(P["as_of"][:7], -1), web_kept, log)
            if not dry:
                S.put(attention.KEPT, web_kept, S.PRIVATE)
        except Exception as ex:  # noqa: BLE001 - the web is a guest here: without it the day goes on
            log("company lookups:", type(ex).__name__)
        news["companies"][1] = full(web_kept)
    ways = ways_of(P, sc, kind, target, k, notes_like, web_kept, last)
    hz = "fwd3" if k == 3 else "fwd1"
    tests = {w: {"dev": E.helped(P, s, sc, hz, P["ok"], "2005", "2010-12"), "unseen": E.helped(P, s, sc, hz, P["ok"])} for w, s in ways.items() if w != BASE}
    live = G.ways(done, kind, 91 if k == 3 else 28)
    way = (old or {}).get("way") or BASE
    nxt = V.challenge_names({w: t["unseen"] for w, t in tests.items()}, live, way)
    if nxt or way not in ways:
        way = nxt or BASE
    news["ways"][kind] = way
    news["helps"] += [{"what": w, "on": "Ranking of stocks" if kind == "stocks" else "Ranking of ETFs"} for w, t in tests.items() if t["unseen"] and t["unseen"]["gain"] > 0 and (t["unseen"]["luck"] or 1) < .05 / len(tests)]
    news["tested_ways"] += len(tests)
    if nxt:
        news["switched"].append({"id": kind, "from": (old or {}).get("way") or BASE, "to": way})
    base, sc = sc, ways[way]
    log(kind, "picks by", way, {w: small(t["unseen"]) for w, t in tests.items()})
    judged, odds, yearly = {}, {}, {}
    mom = P["feats"][C.MOM].astype(float)
    for gn, ok in groups.items():
        judged[gn] = {}
        for tg in ("fwd1", "fwd3"):
            for lab, lo, hi in (("dev", "2003-01", "2010-12"), ("unseen", "2011-01", "9999")):
                judged[gn]["%s_%s" % (tg, lab)] = _judge(C.judge(P, sc, tg, ok, kk, lo, hi), tg)
                judged[gn]["momentum_%s_%s" % (tg, lab)] = _judge(C.judge(P, mom, tg, ok, kk, lo, hi), tg)
        y = C.judge(P, sc, "fwd1", ok, kk, "2003-01", "9999")
        yearly[gn] = y["years"] if y else []
        odds[gn] = {tg: C.beat_odds(P, sc, ok, tg) for tg in ("fwd1", "fwd3")}
    today = sc[:, -1]
    ok = P["ok"][:, -1] & np.isfinite(today)
    row = np.flatnonzero(ok)
    con = push(np.column_stack([P["feats"][x][row, -1] for x in names]).astype(np.float32))
    con = con - con.mean(0)                                           # against the average name of the day
    cn = use["live"]["n"]
    out = {}
    for gn in groups:
        mem = groups[gn][row, -1]
        r = row[mem]
        if not len(r):
            continue
        o = np.argsort(-today[r], kind="mergesort")
        pl = np.empty(len(r))
        pl[o] = 1 - np.arange(len(r)) / max(len(r) - 1, 1)
        cc = con[mem]

        def one(q, up):
            i = r[q]
            od = {tg: 1 / (1 + np.exp(-(a + bb * (pl[q] - .5) / sd))) for tg, (a, bb, sd) in odds[gn].items()}
            w = [cn[z] for z in np.argsort(-cc[q] if up else cc[q])[:3]]
            return {"t": P["names"][i], "name": P["title"][i], "sector": P["sector"][i] if kind == "stocks" else None, "odds1": r4(od["fwd1"]), "odds3": r4(od["fwd3"]), "why": w,
                    "member": bool(P["member"][i, -1])}
        out[gn] = {"n": len(r), "up": [one(q, True) for q in o[:25]], "down": [one(q, False) for q in o[::-1][:25]]}
    lean = sorted(((nm, float(v)) for nm, v in zip(cn, np.abs(con).mean(0))), key=lambda z: -z[1])
    tot = sum(v for _, v in lean) or 1
    main = groups["S&P 500" if kind == "stocks" else "all"]
    wt = E.weights(P, base, target, k, last) or {}
    wrong = {"of": "S&P 500 stocks" if kind == "stocks" else "ETFs", "newest": E.newest(P, sc, hz, main, k), "common": E.common(P, sc, hz, main), "trust": [[a, round(v, 4)] for a, v in sorted(wt.items(), key=lambda z: -abs(z[1]))[:6]],
             "tests": {w: {a: small(v) for a, v in t.items()} for w, t in tests.items()}, "live": {w: [r4(v[0]), v[1]] for w, v in live.items()}, "way": way, "horizon": 3 if k == 3 else 1}
    num = lambda a: [None if not np.isfinite(v) else round(float(v), 5) for v in a[row]]  # noqa: E731
    priv = {"names": [P["names"][i] for i in row], "score": num(today), "momentum": num(mom[:, -1]), "ways": {w: num(s[:, -1]) for w, s in ways.items()},
            "group": ["S&P 500" if P["member"][i, -1] else "others" for i in row] if kind == "stocks" else ["all"] * len(row)}
    if day1:
        priv["ways"][D.FROZEN] = num(C.score(P, booster(day1["live"])[0], [n - 1])[:, -1])
    log(kind, "today", len(row), "names;", what)
    return {"as_of": P["as_of"], "groups": out, "judged": judged, "years": yearly, "leaned": [[a, round(v / tot, 3)] for a, v in lean[:10]], "month": P["months"][last], "wrong": wrong}, priv, (P["bank"], P["as_of"], P["since"])


def _ic(s, f, ok):
    a = np.flatnonzero(ok & np.isfinite(s) & np.isfinite(f))
    if len(a) < 30:
        return np.nan
    rk = lambda z: np.argsort(np.argsort(z))  # noqa: E731
    return np.corrcoef(rk(s[a]), rk(f[a]))[0, 1]


def _judge(j, tg):
    if not j:
        return None
    k = np.sqrt(3) if tg == "fwd3" else 1.0          # three-month outcomes counted monthly tell the same story up to three times
    o = {"months": j["months"], "order": r4(j["ic"]), "order_t": round(j["ic_t"] / k, 1), "beat": r4(j["beat"])}
    if j.get("top"):
        o.update(top=j["top"]["net_ann"], all=j["top"]["base_ann"], t=j["top"]["t"], low=j["low"]["net_ann"], turnover=j["top"]["turnover_m"], top_worst=j["top"]["net_worst"], all_worst=j["top"]["base_worst"])
    return o


W = {}


def main():
    dry, force = "dry" in sys.argv, "force" in sys.argv
    now = datetime.now(timezone.utc)
    spy = sources.bank("risk", "SPY")
    as_of = max(r[0] for r in spy)[:10]
    prev = S.get(DOC) or {}
    day = D.learn_day(now)
    diary = S.get(D.KEPT, S.PRIVATE) or {}
    closed = prev.get("as_of") == as_of                # no new closes since the last lesson: notes and the web are studied, no new version is taught
    if closed and any(e["day"] == day and e.get("studied") for e in diary.get("days") or []) and not (dry or force):
        prev["checked"] = now.isoformat(timespec="seconds")
        S.put(DOC, prev)
        log("the day", day, "is already done, closes of", as_of)
        return 0
    his, notes_doc, kept, note_day = {}, {"ok": False}, S.get(B.KEPT, S.PRIVATE), {}
    was = {"rules": set(((kept or {}).get("rules") or {})), "videos": dict((kept or {}).get("videos") or {}), "read": (kept or {}).get("read") or 0}
    try:                                             # his notes: read, turned into rules, tested; without them the day goes on
        ns, why = B.notes()
        kept, fresh_n = B.read_notes(kept, ns, not why)
        data = B.monthly()
        rules = sorted(kept["rules"].values(), key=lambda r: -r["n"])[:400]
        verdict = B.test(rules, data, now.strftime("%Y-%m"))
        good = [r for r in rules if verdict[B.fingerprint(r)]["verdict"] in ("held", "held_thin")]
        held = (S.get(CLAIMS, S.PRIVATE) or {}).get("held_rules")          # school.py's list: from notes, videos and the web, only what held up on JustHodl's own data
        his = B.readings(good if held is None else held, data)
        count = {}
        for v in verdict.values():
            count[v["verdict"]] = count.get(v["verdict"], 0) + 1
        own_n = sum(not n[2] for n in ns)
        notes_doc = {"ok": own_n > 0, "why": why, "notes": own_n or kept["read"], "new": fresh_n if kept["read"] > fresh_n else 0, "with_rule": kept["with_rule"], "with_trait": kept["with_trait"], "since_review": kept["since_review"], "reviewed_rules": len(B.RL.RULES2),
                     "rules": len(kept["rules"]), "verdicts": count, "held": [dict(words=r["words"], **{k: verdict[B.fingerprint(r)][k] for k in ("verdict", "events", "on", "last")}) for r in good][:12],
                     "like": sorted(([a, b] for a, b in B.leaning(kept["traits"]).items()), key=lambda z: -abs(z[1]))}
        log("notes: %s, %d new, %d rules, %s" % (notes_doc["notes"], fresh_n, len(rules), count))
        said, now_v = kept.get("said") or {}, {f: v["verdict"] for f, v in verdict.items()}
        idea = lambda f: {"words": kept["rules"][f]["words"], "now": now_v[f], "events": verdict[f]["events"]}  # noqa: E731
        vids = kept.get("videos") or {}
        note_day = {"ok": own_n > 0, "total": notes_doc["notes"], "new": fresh_n, "videos": len(vids), "videos_new": len(set(vids) - set(was["videos"])),
                    "words_new": sum(v["words"] for v in vids.values()) - sum(v["words"] for v in was["videos"].values()), "ideas": len(kept["rules"]), "passed": len(good),
                    "found": [idea(f) for f in now_v if f not in was["rules"]][:40], "changed": [dict(idea(f), was=said[f]) for f in now_v if f in said and said[f] != now_v[f]][:40]}
        kept["said"] = now_v
        notes_doc["videos"] = len(vids)
    except Exception as ex:  # noqa: BLE001 - never the words of an error here: it could carry a note
        log("notes left out today:", type(ex).__name__)
    P = T.gather(newest=True, log=lambda *a: None, more=his)
    as_of, last = P["as_of"], int(P["days"][-1])
    W.update(P=P, cols=["%s|%s" % x for x in P["names"]])
    ix = {n: i for i, n in enumerate(W["cols"])}
    log("gathered: %d readings, %d columns, %d days to %s" % (len(P["ser"]), P["X"].shape[1], len(P["days"]), as_of))
    own_n = sum(s.group not in ("brain", "web") for s in P["ser"].values())
    if own_n < 0.8 * (prev.get("own_readings") or 0):
        log("STOP: far fewer readings than last time (%d against %d); nothing is changed" % (own_n, prev["own_readings"]))
        return 1
    with open(HANDED, "wb") as f:                      # for school.py, which runs next on this machine
        pickle.dump({k: v for k, v in P.items() if k not in ("X", "names")}, f, protocol=4)
    if not dry:
        health.keep(P["ser"], P["px"])
    ts = W["ts"] = T.macro_targets(P)
    stand, new = S.get(STAND, S.PRIVATE) or {}, {}
    # ---- grade what has matured
    done = S.get(GRADES, S.PRIVATE) or {}
    keys = sorted(k for k in S.names(S.PRIV + "calls/") if k.endswith(".json"))
    ledger = [d for d in (S.get(k, S.PRIVATE) for k in keys) if d]
    n0 = len(done)
    pub = [d["public"] for d in ledger]
    G.macro(P, pub, done)
    G.markets(P, pub, done)
    _, live = G.summary(done)
    log("graded %d new" % (len(done) - n0))
    news = {"as_of": as_of, "learning": [], "ways": {}, "diary": [], "helps": [], "switched": [], "tested_ways": 0, "companies": [None, None]}
    if closed:
        log("no new closes since", as_of, "- the versions in use stay; notes and the web are studied")
    # ---- risk, liquidity, plumbing: every recipe on every past year
    ids, own, vol, fwd = A.own(P)
    W.update(ids=ids, vol=vol, fwd=fwd)
    plans, recs = T.plans(), {i: {} for i in range(len(ts))}
    ctx = multiprocessing.get_context("fork")
    with ctx.Pool(4) as pool:
        orders = [pool.apply_async(order_job, (w,)) for w in (False, True)]
        for (_, i, j), r in pool.imap_unordered(macro_job, [("recipe", i, j) for i in range(len(ts)) for j in range(len(plans))]):
            if r:
                recs[i][j] = r
        osc, osw = (x.get() for x in orders)
    recs = {i: [r[j] for j in sorted(r)] for i, r in recs.items()}
    log("recipes tested", sum(len(r) for r in recs.values()))
    tries = len(ts) * len(plans) + OTHER_TRIES
    recipe = {}
    for i, t in enumerate(ts):
        cur = (stand.get(t["id"]) or {}).get("recipe")
        nxt = V.challenge(recs[i], cur, t["y"], P["days"], live.get(t["id"], {})) if cur else None
        recipe[i] = nxt or cur or V.first_recipe(recs[i])
        if nxt and not closed:
            news["switched"].append({"id": t["id"], "from": " | ".join(cur), "to": " | ".join(nxt)})
        elif nxt:
            recipe[i] = cur
    pick = lambda i, rc: next(r for r in recs[i] if [r["method"], r["inputs"]] == list(rc))  # noqa: E731
    W["raw"] = {i: pick(i, recipe[i])["raw"] for i in recipe}
    fresh = {i: None for i in recipe}
    if not closed:
        with ctx.Pool(4) as pool:
            fresh = {i: v for (_, i, _), v in pool.imap_unordered(macro_job, [("teach", i, tuple(recipe[i])) for i in recipe])}
        log("new versions taught")
    macro, hist = [], {}
    fri = np.array([(d - Q.dn("1993-01-08")) % 7 == 0 for d in P["days"]])
    for i, t in enumerate(ts):
        rec, v = pick(i, recipe[i]), fresh[i]
        old = stand.get(t["id"])
        cur = S.get(old["at"], S.PRIVATE) if old else None
        a_new, n_ex = V.exam(v, P["X"], ix, t["y"], P["days"], t["h"], last) if v else (None, 0)
        a_old = V.exam(cur, P["X"], ix, t["y"], P["days"], t["h"], last)[0] if cur else None
        if v:
            v.update(id=t["id"], made=as_of, recipe=recipe[i])
        if v and (a_old is None or (a_new is not None and a_new <= a_old + 1e-9)):
            use, what = v, "first" if not cur else "new"
            new[t["id"]] = v
        elif cur:
            use, what = cur, "closed" if closed else "kept"
        else:
            continue
        one = D.first_version(t["id"])
        a_first = V.exam(one, P["X"], ix, t["y"], P["days"], t["h"], last)[0] if one else None
        news["diary"].append({"id": t["id"], "name": t["name"], "what": what, "now": r4(a_new if use is v else a_old), "tried": r4(a_new), "was": r4(a_old), "first": r4(a_first), "usual": r4(V.usual_miss(rec["base"], t["y"], P["days"], t["h"], last)), "better": "lower",
                              "lessons": use["live"]["lessons"], "since": use["made"], "standing": None})
        news["learning"].append({"id": t["id"], "what": what, "exam_new": r4(a_new), "exam_old": r4(a_old), "days": n_ex, "lessons": v["live"]["lessons"] if v else None, "in_use": use["made"], "better": "lower"})
        x = P["X"][-1:]
        p = float(L.to_odds(use["live"]["cal"], M.run(use["live"]["model"], x, ix))[0])
        base = float(np.nanmean(t["y"]))
        rec["unseen"] = L.judge_odds(rec["p"], rec["base"], t["y"], P["days"], L.UNSEEN, 2100, 2 * max(1, t["h"] // 7), 20000)
        st = V.standing(rec["unseen"], len(ts) * len(plans))
        rival = next(r for r in recs[i] if r["method"] == T.OWN)
        best_ai = max((r for r in recs[i] if r["method"] != T.OWN and r["dev"]), key=lambda r: r["dev"]["skill"], default=pick(i, ["both together", "without the web"]))
        trial = {}
        for r in recs[i]:                                          # what each recipe would say today, kept so that they can be graded too
            z = r["p"][-1]
            if np.isfinite(z):
                trial["%s | %s" % (r["method"], r["inputs"])] = r4(z)
        trial["%s | %s" % tuple(recipe[i])] = r4(p)
        if one:                                                    # the copy from the first day, which never learns again, keeps predicting beside it
            trial[D.FROZEN] = r4(float(L.to_odds(one["live"]["cal"], M.run(one["live"]["model"], x, ix))[0]))
        news["diary"][-1]["standing"] = st
        n1 = next((r for r in recs[i] if [r["method"], r["inputs"]] == ["both together", "with his notes"]), None)
        w1, w0 = (next((r for r in recs[i] if [r["method"], r["inputs"]] == ["both together", q]), None) for q in ("everything", "without the web"))
        macro.append({"id": t["id"], "area": t["area"], "name": t["name"], "h": t["h"], "until": Q.ds(last + t["h"]), "now": r4(t["now"]), "odds": r4(p if st != "none" else base), "model": r4(p), "base": r4(base),
                      "rival": r4(rival["p"][-1]), "standing": st, "recipe": recipe[i], "bar": r4((t["words"] or {}).get("bar", np.nan)), "dev": small(rec["dev"]), "unseen": small(rec["unseen"]),
                      "rival_unseen": small(rival["unseen"]), "ai_unseen": dict(small(best_ai["unseen"]) or {}, recipe=[best_ai["method"], best_ai["inputs"]]),
                      "beats_rival": small(L.better(rec["p"], rival["p"], t["y"], P["days"], L.UNSEEN, 2100, 26)) if rec is not rival else None,
                      "web": small(L.better(w1["p"], w0["p"], t["y"], P["days"], L.UNSEEN, 2100, 26)) if w1 and w0 else None,
                      "notes": small(L.better(n1["p"], w0["p"], t["y"], P["days"], L.UNSEEN, 2100, 26)) if n1 and w0 else None,
                      "leaned": M.leaned(M.why(use["live"]["model"], x[0], ix), P["ser"]), "trial": trial, "version": use["made"]})
        k = np.flatnonzero(np.isfinite(rec["p"]) & fri)
        hist[t["id"]] = {"name": t["name"], "d0": int(P["days"][k[0]]), "p": [round(float(z), 3) for z in rec["p"][k]], "b": [round(float(z), 3) for z in rec["base"][k]],
                         "y": [None if not np.isfinite(z) else int(z) for z in t["y"][k]], "step": [int(z) for z in np.diff(P["days"][k], prepend=P["days"][k[0]])]}
    # ---- the asset classes
    cw = {False: osc, True: osw}
    jd = lambda s, lo, hi: A.judge_order(ids, s[:, fri], fwd[28][:, fri], P["days"][fri], 28, lo, hi)  # noqa: E731
    od = {"dev": {}, "unseen": {}}
    for lab, lo, hi in (("dev", 2003, 2010), ("unseen", 2011, 2100)):
        od[lab] = {"ai": small(jd(osc, lo, hi)), "ai_web": small(jd(osw, lo, hi)), "momentum": small(jd(own[:, :, 3], lo, hi))}
    web_order = (od["dev"]["ai_web"] or {}).get("ic", -1) > (od["dev"]["ai"] or {}).get("ic", -1)
    rc = (stand.get("assets") or {}).get("recipe") or [ORDER, "everything" if web_order else "without the web"]
    cols = T.pick(P, rc[1])
    v = order_version(P, ids, vol, fwd[28], cols, last)
    v.update(id="assets", made=as_of, recipe=rc)
    old = stand.get("assets")
    cur = S.get(old["at"], S.PRIVATE) if old else None
    a_new, a_old = order_exam(v["exam"], P, ids, ix, fwd[28], last), order_exam(cur["exam"], P, ids, ix, fwd[28], last) if cur else None
    use, what = (cur, "closed") if closed and cur else (v, "first" if not cur else "new") if a_old is None or (a_new or -1) >= a_old - 1e-9 else (cur, "kept")
    one = D.first_version("assets")
    a_first = order_exam(one["exam"], P, ids, ix, fwd[28], last) if one else None
    cold = order_scores(one["live"], ids, P["X"][-1:], ix)[:, 0] if one else np.full(len(ids), np.nan)
    news["diary"].append({"id": "assets", "name": "Order of the asset classes", "what": what, "now": r4(a_new if use is v else a_old), "tried": r4(a_new), "was": r4(a_old), "first": r4(a_first), "usual": None, "better": "higher", "since": use["made"]})
    if use is v:
        new["assets"] = v
    news["learning"].append({"id": "assets", "what": what, "exam_new": r4(a_new), "exam_old": r4(a_old), "in_use": use["made"], "better": "higher"})
    s = order_scores(use["live"], ids, P["X"][-1:], ix)[:, 0]
    bill = P["ser"]["fred:DTB3"].at(P["days"], 20) / 100
    meta = {a[0]: a for a in sources.ASSETS}
    Xl, assets, held = np.nan_to_num(M._take(use["live"], P["X"][-1:], ix))[0], [], {28: [], 91: []}
    for i, a in enumerate(ids):
        if not np.isfinite(s[i]):
            continue
        m = use["live"]["m"][a]
        push = dict(zip(use["live"]["n"], (Xl - M._f(m["mu"])) * M._f(m["w"])))
        row = {"id": a, "name": meta[a][1], "cls": meta[a][2], "score": r4(s[i]), "frozen": r4(cold[i]), "momentum": r4(own[i, -1, 3]), "vol": r4(vol[i, -1]), "bands": {}, "usual": {}, "leaned": M.leaned(push, P["ser"], 4)}
        for h in (28, 91):
            b = A.ranges(P["px"][a], P["days"], fwd[h][i], h)
            if np.isfinite(b["lo"]) and np.isfinite(b["hi"]):
                row["bands"][str(h)] = [r4(b["lo"]), r4(b["hi"])]
                if b.get("n"):
                    held[h].append((b["held"], b["plain_held"], b["gain"], b["luck"] or 1))
            e = fwd[h][i]
            j = np.isfinite(e)
            if j.sum() > 200:
                row["usual"][str(h)] = r4(np.mean(e[j] > bill[j] * h / 365))
        assets.append(row)
    assets.sort(key=lambda r: -r["score"])
    for k, r in enumerate(assets):
        r["place"] = k + 1
    order_st = V.standing({"skill": od["unseen"]["ai"]["ic"], "luck": od["unseen"]["ai"]["ic_luck"]}, 14) if od["unseen"]["ai"] else "none"
    bands = {str(h): {"markets": len(z), "held": r4(np.mean([x[0] for x in z])), "plain_held": r4(np.mean([x[1] for x in z])), "gain": r4(np.mean([x[2] for x in z])),
                      "better_on": int(sum(x[2] > 0 for x in z)), "clear_on": int(sum(x[2] > 0 and x[3] < .05 for x in z))} for h, z in held.items() if z}
    log("markets ordered:", what, od["unseen"], bands)
    # ---- stocks and funds
    parts, priv = {}, {}
    for kind in ("stocks", "funds"):
        parts[kind], priv[kind], (bank, bank_day, since) = names_part(kind, stand, new, news, B.leaning((kept or {}).get("traits")), done, dry, closed)
        G.names(kind, bank, bank_day, since, [(d["public"]["names_as_of"].get(kind) or d["public"]["as_of"], d.get(kind)) for d in ledger], done)
    # ---- publish: the day's predictions first, once
    call = {"as_of": as_of, "made": now.isoformat(timespec="seconds"), "names_as_of": {k: p["as_of"] for k, p in parts.items()},
            "macro": [{k: m[k] for k in ("id", "name", "area", "h", "until", "odds", "model", "base", "rival", "standing", "recipe", "bar", "trial", "version")} for m in macro],
            "assets": [{k: a[k] for k in ("id", "score", "frozen", "place", "momentum", "bands", "usual")} for a in assets],
            "stocks": {g: {w: [[x["t"], x["odds1"], x["odds3"]] for x in v[w]] for w in ("up", "down")} for g, v in parts["stocks"]["groups"].items()},
            "funds": {g: {w: [[x["t"], x["odds1"], x["odds3"]] for x in v[w]] for w in ("up", "down")} for g, v in parts["funds"]["groups"].items()}}
    graded, _ = G.summary(done)
    book = S.get(LOG, S.PRIVATE) or []
    if not any(x["as_of"] == as_of for x in book):
        book.append({"as_of": as_of, "at": now.isoformat(timespec="seconds"), "learning": news["learning"], "ways": news["ways"], "new": sorted(new), "readings": len(P["ser"])})
    first = min([c["as_of"] for c in pub] + [as_of])
    doc = {"version": VERSION, "at": now.isoformat(timespec="seconds"), "as_of": as_of, "readings": len(P["ser"]), "own_readings": own_n, "notes": notes_doc, "columns": P["X"].shape[1], "lessons_from": Q.ds(P["days"][0]), "days": int(len(P["days"])),
           "groups": sorted(([M.GROUPS.get(g, g), int(n)] for g, n in zip(*np.unique([s.group for s in P["ser"].values()], return_counts=True))), key=lambda z: -z[1]),
           "macro": macro, "assets": assets, "order": dict(od, standing=order_st, recipe=rc, version=use["made"]), "bands": bands, "stocks": parts["stocks"], "funds": parts["funds"],
           "tries": tries, "learning": news["learning"], "log": book[-60:], "web": {"sources": [dict(s, read=sum(k.startswith(s["id"]) for k in P["ser"])) for s in web.SOURCES]},
           "live": {"first": first, "calls": len(set([c["as_of"] for c in pub] + [as_of])), "first_grade": Q.ds(Q.dn(first) + 28), "graded": graded,
                    "groups": {k: v for k, v in sorted(done.items()) if k.startswith(("assets", "stocks", "funds"))}},
           "read": {"files": S.READ[0], "mb": round(S.READ[1] / 1e6, 1)}, "missing": P["notes"][:40], "call_file": "/" + CALLS % as_of}
    # ---- the diary: what this day brought (progress.py)
    got, seen = D.fresh_readings(P["ser"], diary.get("seen") or {})
    names_of = {v["id"]: v["name"] for v in news["diary"]}
    helps = ([{"what": "with the web", "on": m["name"]} for m in macro if m["web"] and m["web"]["gain"] > 0 and (m["web"]["luck"] or 1) < .05 / len(macro)] + news["helps"])        # ideas that held up were picked knowing how the past went, so only live grades can say that they help
    known = diary.get("helps")
    entry = {"day": day, "studied": True, "closed": closed, "as_of": as_of, "runs": [now.isoformat(timespec="seconds")],
             "data": {"readings": len(P["ser"]), "points": sum(got.values()) if diary.get("seen") else None, "groups": {M.GROUPS.get(g, g): n for g, n in got.items()}, "new_series": len([x for x in seen if x not in diary["seen"]]) if diary.get("seen") else None},
             "notes": note_day, "web": {"companies": news["companies"][1], "companies_new": (news["companies"][1] or 0) - (news["companies"][0] or 0), "points": got.get("web", 0) if diary.get("seen") else None},
             "tested": {"recipes": sum(len(r) for r in recs.values()), "ideas": note_day.get("ideas"), "ways": news["tested_ways"]}, "versions": news["diary"], "score": D.score(news["diary"]), "switched": news["switched"],
             "helps": helps, "helps_new": [h for h in helps if known is not None and h not in known], "graded_new": len(done) - n0}
    days = diary.get("days") or D.seed(book, names_of, news["companies"][0])
    entry = D.merge(next((e for e in days if e["day"] == day), None), entry)
    days = sorted([e for e in days if e["day"] != day] + [entry], key=lambda e: e["day"])
    sheet = D.public(days, day, now, {"version": VERSION, "first_grade": doc["live"]["first_grade"], "live": graded, "live_first": D.live_against_first(G.summary(done)[1]), "reviewed": len(B.RL.RULES2)})
    log("diary", day, "closed" if closed else "open", D.state(entry), {k: entry[k] for k in ("data", "web", "tested", "score", "switched", "helps", "helps_new", "graded_new")}, "notes", {k: v if not isinstance(v, list) else len(v) for k, v in note_day.items()}, sheet["totals"])
    for v in news["diary"]:
        log("  %-46s %-6s now %s tried %s was %s first %s usual %s since %s" % (v["name"], v["what"], v["now"], v["tried"], v["was"], v["first"], v["usual"], v["since"]))
    for m in macro:
        log("%-46s %s odds %s model %s usual %s | %s | unseen %s | rival %s | exam %s" % (m["name"], m["standing"], m["odds"], m["model"], m["base"], "/".join(m["recipe"]), m["unseen"] and (m["unseen"]["skill"], m["unseen"]["luck"]),
            m["rival_unseen"] and m["rival_unseen"]["skill"], next(x for x in news["learning"] if x["id"] == m["id"])))
        log("     leaned", m["leaned"]["groups"][:4], m["leaned"]["readings"][:4], "web", m["web"])
    log("order", [(a["id"], a["score"], a["bands"].get("28")) for a in assets])
    for k, p in parts.items():
        log(k, p["as_of"], {g: v for g, v in p["judged"].items()}, p["leaned"][:6])
        for g, v in p["groups"].items():
            log("  ", g, "up", [(x["t"], x["odds1"], x["odds3"], x["why"][:2]) for x in v["up"][:8]], "down", [(x["t"], x["odds1"], x["odds3"], x["why"][:2]) for x in v["down"][:8]])
    if dry:
        log("dry run: nothing written; read", doc["read"])
        return 0
    if S.put(PCALLS % as_of, {"public": call, "stocks": priv["stocks"], "funds": priv["funds"]}, S.PRIVATE, once=True):
        S.put(CALLS % as_of, call, max_age=86400, once=True)
    else:                                            # the day was published before: the page keeps showing what was published
        told = (S.get(PCALLS % as_of, S.PRIVATE) or {}).get("public") or {}
        for part in ("macro", "assets"):
            by = {x["id"]: x for x in told.get(part) or []}
            for x in doc[part]:
                x.update({k: v for k, v in (by.get(x["id"]) or {}).items() if k not in ("name", "area")})
        doc["assets"].sort(key=lambda r: r["place"])
        for part in ("stocks", "funds"):
            if closed and (prev.get(part) or {}).get("groups"):
                doc[part]["groups"] = prev[part]["groups"]
    for k, v in new.items():
        at = S.PRIV + "versions/%s/%s.json" % (k, as_of)
        S.put(at, v, S.PRIVATE, once=True)
        stand[k] = {"at": at, "made": as_of, "recipe": v["recipe"]}
    for k, w in news["ways"].items():
        if k in stand:
            stand[k]["way"] = w
    if kept:
        S.put(B.KEPT, kept, S.PRIVATE)
    S.put_npz(ORDERS, ids=np.array(",".join(ids)), days=P["days"], s=osc)
    S.put(GRADES, done, S.PRIVATE)
    S.put(LOG, book, S.PRIVATE)
    S.put(STAND, stand, S.PRIVATE)
    S.put(D.KEPT, {"days": days, "seen": seen, "helps": helps}, S.PRIVATE)
    S.put(D.DOC, sheet)
    S.put(HIST, {"as_of": as_of, "macro": hist}, max_age=3600)
    S.put(DOC, doc)
    log("read", doc["read"], "published", as_of, "next", (now + timedelta(days=1)).date())
    return 0


if __name__ == "__main__":
    sys.exit(main())
