#!/usr/bin/env python3
"""school - the market AI's day at school, run after daily.py: predictions for a day, a week and a month ahead, their grades, what went
wrong with every miss, changes tested because of it, risk to reward, ways of making money, every claim it read checked against
JustHodl's own data, and its own repairs.

(Khalid, 2026-12-27 17:47 and 17:51 UTC.)

On a day with new closes everything is studied again and the day's predictions are written once, before the next US open; they can't be
written twice or changed. On the other runs of the day it grades what has arrived since, reads and checks, and uses the time left to
test changes nobody has tried yet. A part that fails is named on the page and the others go on. It places no trade and starts no engine."""
from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
import hashlib
import multiprocessing
import os
import pickle
import re
import sys
import time

for _k in ("OPENBLAS_NUM_THREADS", "OMP_NUM_THREADS"):
    os.environ[_k] = "1"
import numpy as np  # noqa: E402

import absorb as AB  # noqa: E402
import assets as A  # noqa: E402
import brain as B  # noqa: E402
import claims as N  # noqa: E402
import features as F  # noqa: E402
import focus as FO  # noqa: E402
import health as HL  # noqa: E402
import learn as L  # noqa: E402
import misses as MS  # noqa: E402
import plain as PL  # noqa: E402
import models as M  # noqa: E402
import quick as K  # noqa: E402
import reward as R  # noqa: E402
import series as Q  # noqa: E402
import sources  # noqa: E402
import store as S  # noqa: E402
import targets as T  # noqa: E402
import versions as V  # noqa: E402
import votes as VT  # noqa: E402
import ways as Y  # noqa: E402
import flow_calendar as FC  # noqa: E402  (aws/shared: the exchange's open days)

VERSION = "1.0.0"
CALLS, OPENED, DOC, HIST = S.PRIV + "school/calls/%s.json", S.PUB + "short/%s.json", S.PUB + "school.json", S.PUB + "school-history.json"
GRADES, STATE, FIRST, PAST = S.PRIV + "school/grades.json", S.PRIV + "school/state.json", S.PRIV + "school/first.json", S.PRIV + "school/past.npz"
ORDER = S.PRIV + "school/order.npz"                       # daily.py leaves the order of the markets here
HANDED = "/tmp/market_ai_gathered.pkl"                    # and today's readings here, on the same machine only
BUDGET = 6 * 60 if "brief" in sys.argv else int(os.environ.get("SCHOOL_MINUTES", "22")) * 60
SETTLE = 6                                                # days in which a grade follows a close that was still being settled
LIVE = 40                                                 # graded days a change needs beside the method in use before it may replace it
AGAIN = 120                                               # days until a change that didn't help may be tried again
T0, W = time.time(), {}


def log(*a):
    print("%5.0fs" % (time.time() - T0), *a, flush=True)


def r4(x, n=4):
    return None if x is None or not np.isfinite(x) else round(float(x), n)


def small(j):
    return None if not j else {k: (r4(v) if isinstance(v, float) else v) for k, v in j.items()}


# ---------------------------------------------------------------- when a prediction may still be made
def next_open(as_of):
    """the first US open after a close -> its moment, UTC."""
    from zoneinfo import ZoneInfo
    d = date.fromisoformat(as_of) + timedelta(days=1)
    while not FC.is_open(d):
        d += timedelta(days=1)
    return datetime(d.year, d.month, d.day, 9, 30, tzinfo=ZoneInfo("America/New_York")).astimezone(timezone.utc)


def until(as_of, h):
    return next_open(as_of).date().isoformat() if h == "day" else (date.fromisoformat(as_of) + timedelta(days=K.H[h])).isoformat()


# ---------------------------------------------------------------- saying why
STEP = {"level": "", "chg1": ", today's move", "chg7": ", its move in a week", "chg28": ", its move in four weeks", "chg91": ", its move in three months"}


def why(push, ser):
    """-> {"groups": [[name, share of the push, direction]], "readings": [[plain name, direction]]}"""
    g, r, tot = {}, {}, sum(abs(v) for v in push.values()) or 1.0
    for n, v in push.items():
        sid, k = n.rsplit("|", 1)
        s = ser.get(sid)
        q = "The calendar" if sid.startswith("cal:") else M.GROUPS.get(s.group if s is not None else "", "Other")
        a = g.setdefault(q, [0.0, 0.0])
        a[0], a[1] = a[0] + abs(v), a[1] + v
        nm = "The calendar: " + sid[4:] if sid.startswith("cal:") else (s.name if s is not None else sid) + STEP.get(k, "")
        r[nm] = r.get(nm, 0) + v
    return {"groups": [[q, round(a / tot, 3), 1 if b > 0 else -1] for q, (a, b) in sorted(g.items(), key=lambda z: -z[1][0])][:6],
            "readings": [[n, 1 if v > 0 else -1] for n, v in sorted(r.items(), key=lambda z: -abs(z[1]))[:8]]}


# ---------------------------------------------------------------- the short predictions
def study_job(a):
    i, rc = a
    r = K.study(W["X"], W["names"], W["ts"][i], W["days"], rc)
    return a, r


def teach_job(a):
    i, rc, raw = a
    return i, K.teach(W["X"], W["names"], W["ts"][i], W["days"], rc, raw, int(W["days"][-1]))


def change_job(a):
    i, what = a
    t = W["ts"][i]
    p = MS.odds_with(what, W["cur"][t["id"]], W["X"], W["names"], W["ser"], t, W["days"], W["recipe"][t["id"]], W["storm"], W.get("links"))
    return i, what, None if p is None else MS.test(p, W["cur"][t["id"]], t, W["days"]), None if p is None or not np.isfinite(p[-1]) else float(p[-1])


def pool():
    return multiprocessing.get_context("fork").Pool(4)


def study(st):
    """every method on every past year -> what is used, its record, and the odds it would have given all along."""
    ts, recs = W["ts"], {}
    with pool() as p:
        for (i, rc), r in p.imap_unordered(study_job, [(i, rc) for i in range(len(ts)) for rc in K.RECIPES]):
            recs.setdefault(i, {})[rc] = r
    cur, rec, raws = {}, {}, {}
    for i, t in enumerate(ts):
        c = st["recipe"].get(t["id"]) or K.choose(recs[i])
        st["recipe"][t["id"]] = c
        r = recs[i][c]
        cur[t["id"]], raws[i] = {"p": r["p"], "base": r["base"]}, r["raw"]
        rec[t["id"]] = record(r["p"], r["base"], t, W["days"], r["unseen"], len(ts) * len(K.RECIPES))
        for rc, z in recs[i].items():                                     # the other methods count as tests already made
            if rc != c:
                k = "%s|%s" % (t["id"], rc)
                st["tests"].setdefault(k, dict(MS.test(z["p"], cur[t["id"]], t, W["days"]) or {"early": None, "late": None, "luck": None}, day=st["day"], by="its first day"))
    return cur, rec, raws


def record(p, base, t, days, unseen, tries):
    """how it did on the years since 2011, none of which its method was chosen on."""
    g = p - base
    m = np.isfinite(p) & np.isfinite(t["y"]) & (L.years(days) >= L.UNSEEN) & (np.abs(g) >= MS.LEAN)
    hit = np.where(g > 0, t["y"], 1 - t["y"])[m]
    use = np.where(g > 0, base, 1 - base)[m]
    return {"standing": V.standing(unseen, tries), "unseen": small(unseen), "leans": int(m.sum()), "right": r4(hit.mean(), 3) if m.any() else None, "usual": r4(use.mean(), 3) if m.any() else None}


def predict(st, cur, rec, raws, first, as_of, now):
    """today's odds, each with what pushed it, the copy from the first day beside it, and the changes on trial."""
    ts, x, ser, out, docs = W["ts"], W["X"][-1], W["ser"], [], {}
    with pool() as p:
        docs = {W["ts"][i]["id"]: d for i, d in p.imap_unordered(teach_job, [(i, st["recipe"][t["id"]], raws[i]) for i, t in enumerate(ts)]) if d}
    for t in ts:
        k = t["id"]
        if k not in docs:
            continue
        p, push = K.say(docs[k], x, W["names"])
        base = docs[k]["cal"]["base"]
        w = st["adopted"].get(k)
        if w and st["said"].get("%s|%s" % (k, w)) is not None:
            p = st["said"]["%s|%s" % (k, w)]
        rests = k in st["rests"]
        sd = t["sd"][-1]
        out.append({"id": k, "subject": t["subject"], "h": t["h"], "name": t["name"], "until": until(as_of, t["h"]), "odds": r4(base if rests else p), "model": r4(p), "base": r4(base), "standing": "none" if rests else rec[k]["standing"], "rests": rests,
                    "recipe": st["recipe"][k], "change": w, "why": why(push, ser), "size": r4(sd, 5), "unit": t["unit"], "lessons": docs[k]["lessons"],
                    "first": r4(K.say(first[k], x, W["names"])[0]) if first and k in first else r4(p), "trial": {c: r4(st["said"].get("%s|%s" % (k, c))) for c in st["trials"].get(k, []) if st["said"].get("%s|%s" % (k, c)) is not None}})
    return out, docs


def grade_all(st, done, day):
    """every open prediction whose day has come, checked against what happened -> the new rows. For a few days a grade is checked again,
    because a close read in the evening (gold, oil, the dollar, Bitcoin) can still be settled a little higher or lower."""
    by = {t["id"]: t for t in W["ts"]}
    fresh = []
    for key in sorted(k for k in S.names(S.PRIV + "school/calls/") if k.endswith(".json")):
        a = key.rsplit("/", 1)[1][:-5]
        again = [k for k, r in done.items() if k.startswith(a + "|") and Q.dn(day) - Q.dn(r["to"]) <= SETTLE]
        if a in st["closed"] and not again:
            continue
        d = S.get(key, S.PRIVATE)
        i = int(np.searchsorted(W["days"], Q.dn(a)))
        if not d or i >= len(W["days"]) or W["days"][i] != Q.dn(a):
            continue
        left = 0
        for c in d["calls"]:
            k = "%s|%s" % (a, c["id"])
            if c["id"] not in by or (k in done and k not in again):
                continue
            g = MS.grade(by[c["id"]], i, c)
            if k in done:
                r = done[k]
                if g and (g["x"] != r["x"] or g["y"] != r["y"]):
                    was = MS.right(r)
                    r.update(y=g["y"], x=g["x"], z=g["z"])
                    if MS.right(r) != was:                         # the settled close is on the other side: its miss goes, or a new one is explained
                        st["misses"] = [m for m in st["misses"] if (m["id"], m["made"]) != (c["id"], a)]
                        fresh.append((c, r))
                    else:
                        for m in st["misses"]:
                            if (m["id"], m["made"]) == (c["id"], a):
                                m.update(x=g["x"], z=g["z"])
                continue
            if g is None:
                left += 1
                continue
            done[k] = dict(g, as_of=a, on=day, h=c["h"], subject=c["subject"], tr=c.get("trial") or {})
            fresh.append((c, done[k]))
        if not left and a not in st["closed"]:
            st["closed"].append(a)
    return fresh


def explain(st, done, fresh, cur, day):
    """a post-mortem for every new miss, and the change each one asks to be tested."""
    by, ask = {t["id"]: t for t in W["ts"]}, []
    for c, r in fresh:
        if MS.right(r) is not False:
            continue
        z = [MS.right(x) for x in done.values() if x["id"] == r["id"]]
        z = [v for v in z if v is not None]
        was = MS.past(cur[r["id"]]["p"], cur[r["id"]]["base"], by[r["id"]]["y"], W["days"], r["p"] - r["base"]) if r["id"] in cur else None
        v, text = MS.verdict(r, was, (len(z), sum(z)))
        bad, good = MS.misled(c, r)
        what = MS.change(v, c, r)
        end = min(Q.dn(r["to"]), int(W["days"][-1]))
        st["misses"].append({"id": r["id"], "name": c["name"], "subject": c["subject"], "h": c["h"], "made": r["as_of"], "until": r["to"], "seen": day, "odds": r["p"], "base": r["base"], "yes": bool(r["y"]), "x": r["x"], "z": r["z"], "unit": c["unit"],
                             "verdict": v, "why": text, "misled": bad, "right": good, "moved": MS.moved(W["P"], Q.dn(r["as_of"]), end, c["h"]), "change": what, "standing": r["st"]})
        ask.append((r["id"], what))
    st["misses"] = st["misses"][-1500:]
    return ask


def try_changes(st, ask, day, stop):
    """changes asked for by today's misses first, then ones nobody has tried, the worst predictions first, until the time is up."""
    ids = {t["id"]: i for i, t in enumerate(W["ts"])}
    links = len(W.get("links") or [])

    def old(k):
        """tested not long ago; the two ways that follow his notes count as new again once his notes have given a quarter more ideas."""
        x = st["tests"].get(k)
        if not x or Q.dn(day) - Q.dn(x["day"]) >= AGAIN:
            return False
        return k.split("|", 1)[1] not in (FO.MORE, FO.ONLY) or links < 1.25 * (x.get("writings") or 0) or (links > 0 and x.get("writings") == links)
    menu = MS.menu(W["names"], W["ser"], W.get("links"))
    worst = sorted(ids, key=lambda k: ((W["rec"].get(k) or {}).get("unseen") or {}).get("skill", 0))
    todo, seen = [], set()
    for k, what, by in [(k, w, "a miss") for k, w in ask] + [(k, w, "spare time") for w in menu for k in worst]:
        key = "%s|%s" % (k, what)
        if k in ids and key not in seen and not old(key) and what != st["recipe"].get(k):
            seen.add(key)
            todo.append((ids[k], what, by))
    live = [(ids[k], w, "trial") for k, ws in st["trials"].items() for w in ws if k in ids] + [(ids[k], w, "trial") for k, w in st["adopted"].items() if k in ids]
    n, new = 0, []
    with pool() as p:
        for part in ([live] if live else []) + [todo[i:i + 24] for i in range(0, len(todo), 24)]:
            if part is not live and time.time() - T0 > stop:
                break
            why_ = {(i, w): b for i, w, b in part}
            for i, w, res, today in p.imap_unordered(change_job, [(i, w) for i, w, _ in part]):
                k = W["ts"][i]["id"]
                if today is not None:
                    st["said"]["%s|%s" % (k, w)] = today
                if part is live:
                    continue
                tries = 1 + sum(x.startswith(k + "|") for x in st["tests"])
                out = MS.decide(res, tries)
                st["tests"]["%s|%s" % (k, w)] = dict(res or {"early": None, "late": None, "luck": None}, day=day, by=why_[(i, w)], out=out, **({"writings": links} if w in (FO.MORE, FO.ONLY) else {}))
                n += 1
                if out == "trial" and w not in st["trials"].setdefault(k, []):
                    st["trials"][k].append(w)
                    new.append([k, w])
    return n, new, len(todo) - n


def adopt(st, done, day):
    """a change replaces the method in use only after 40 graded days beside it on which it came nearer the truth, too clearly for luck."""
    for k, ws in st["trials"].items():
        for w in ws:
            g = [(r["as_of"], (r["p"] - r["y"]) ** 2 - (r["tr"][w] - r["y"]) ** 2) for r in done.values() if r["id"] == k and r.get("tr", {}).get(w) is not None]
            blk = 2 * K.WINDOW[k.rsplit("_", 1)[1]]
            if len(g) < max(LIVE, 6 * blk) or st["adopted"].get(k) == w:
                continue
            d = np.array([x for _, x in sorted(g)])
            u = L.boot(d, blk)
            if d.mean() > 0 and u is not None and u < .1:
                st["adopted"][k] = w
                st["switches"].append({"id": k, "to": w, "day": day, "days": len(d), "luck": r4(u)})


def report(done, days=None):
    """grades so far, by subject and horizon: how often its leans came right, against the usual odds, and against its first-day copy."""
    out = []
    for s in K.SUBJECT:
        for h in K.H:
            z = [r for r in done.values() if r["subject"] == s and r["h"] == h]
            ln = [r for r in z if MS.lean(r)]
            miss = lambda q: sum((q(r) - r["y"]) ** 2 for r in z)  # noqa: E731
            u = miss(lambda r: r["base"])
            out.append({"subject": s, "h": h, "n": len(z), "days": len({r["as_of"] for r in z}), "leans": len(ln), "right": sum(MS.right(r) for r in ln), "usual": r4(np.mean([r["base"] if MS.lean(r) > 0 else 1 - r["base"] for r in ln]), 3) if ln else None,
                        "skill": r4(1 - miss(lambda r: r["p"]) / u) if u else None, "first": r4(1 - miss(lambda r: r["first"] if r["first"] is not None else r["p"]) / u) if u else None})
    return out


def checked(done, names, n=80):
    """the newest checked predictions, each with what it said and what happened; `call` is None where it stayed at the usual odds."""
    z = [r for r in done.values() if r["id"] in names]
    order = {k: i for i, k in enumerate(names)}
    z.sort(key=lambda r: order[r["id"]])
    z.sort(key=lambda r: r["to"], reverse=True)
    return [{"id": r["id"], "name": names[r["id"]][0], "h": r["h"], "made": r["as_of"], "until": r["to"], "odds": r["p"], "base": r["base"], "yes": bool(r["y"]), "x": r["x"], "z": r["z"], "unit": names[r["id"]][1], "call": MS.right(r)} for r in z[:n]]


def against_first(done):
    """is it measurably better than the copy kept from its first day? Only live grades count."""
    z = sorted((r for r in done.values() if r.get("first") is not None and r["first"] != r["p"]), key=lambda r: r["as_of"])
    days = sorted({r["as_of"] for r in z})
    if len(days) < 20:
        return {"days": len(days), "need": LIVE, "answer": "too early"}
    d = np.array([np.mean([(r["first"] - r["y"]) ** 2 - (r["p"] - r["y"]) ** 2 for r in z if r["as_of"] == a]) for a in days])
    u = L.boot(d, 5)
    return {"days": len(days), "need": LIVE, "gain": r4(d.mean(), 6), "luck": r4(u), "answer": "better" if d.mean() > 0 and u is not None and u < .05 and len(days) >= LIVE else "worse" if d.mean() < 0 and (L.boot(-d, 5) or 1) < .05 else "no difference yet"}


# ---------------------------------------------------------------- risk to reward
def rewards(P, st, as_of, day):
    k = S.get_npz(ORDER)
    ids, own, vol, fwd = A.own(P)
    days = P["days"]
    ai = np.full(vol.shape, np.nan)
    if k is not None:
        at, col = {a: i for i, a in enumerate(str(k["ids"]).split(","))}, {int(d): i for i, d in enumerate(k["days"])}
        for j, d in enumerate(days):
            if int(d) in col:
                for i, a in enumerate(ids):
                    if a in at:
                        ai[i, j] = k["s"][at[a], col[int(d)]]
    meta = {a[0]: a for a in sources.ASSETS}
    cls = [meta[a][2] for a in ids]
    fri = (days - Q.dn("1993-01-08")) % 7 == 0
    bill = P["ser"]["fred:DTB3"].at(days, 20) / 100
    pt = R.parts(ids, own[:, fri], vol[:, fri], fwd[28][:, fri], bill[fri], days[fri], cls, ai[:, fri])
    tests = R.study(pt, days[fri])
    way = st.setdefault("reward_way", R.choose(tests))
    q = R.ratio(pt, way, vol[:, fri], bill[fri], days[fri])                # the order shown is tested like the others
    tests[R.SHOWN] = {"dev": R.paper(q, pt["loss"], pt["ret_x"], days[fri], 2003, L.UNSEEN - 1), "unseen": R.paper(q, pt["loss"], pt["ret_x"], days[fri], L.UNSEEN, 2100)}
    spy = ids.index("SPY")
    pt = R.parts(ids, own, vol, fwd[28], bill, days, cls, ai)
    rows = R.board(ids, {a: meta[a][1] for a in ids}, cls, pt, vol, days, way, float(bill[-1]))
    qt = (S.get("data/quant-tools.json") or {})
    tail = {}
    for r in qt.get("board") or qt.get("rows") or []:
        s = r.get("symbol") or r.get("id") or r.get("t")
        if s and r.get("cvar_21d") is not None:
            tail[s] = r["cvar_21d"]
    for r in rows:
        r["meter"] = tail.get(r["id"])
    f4 = lambda x: None if not x else {a: ({b: r4(c) for b, c in v.items()} if isinstance(v, dict) else r4(v)) for a, v in x.items()}  # noqa: E731
    x = pt["ret_x"][spy][fri & (L.years(days) >= L.UNSEEN) & np.isfinite(pt["ret_x"][spy])]
    log("reward tests", {w: None if not t["unseen"] else [round(t["unseen"]["list"]["sharpe"], 2), round(t["unseen"]["all"]["sharpe"], 2), t["unseen"]["luck"], round(t["unseen"]["list"]["y"], 3)] for w, t in tests.items()})
    doc = {"as_of": as_of, "way": way, "shown": R.SHOWN, "rows": rows, "tests": {w: {a: f4(b) for a, b in z.items()} for w, z in tests.items()}, "spy": {"sharpe": r4(x.mean() / x.std() * np.sqrt(13), 2)}}
    book = st["orders"] = [b for b in st["orders"] if b.get("by") == R.SHOWN]       # the first list, of Dec 27, was in another order than the page's
    if not any(b["as_of"] == as_of for b in book):
        book.append({"as_of": as_of, "by": R.SHOWN, "rows": [[r["id"], r["loss"]] for r in rows]})
    for b in book:
        if b.get("list") is None and Q.dn(b["as_of"]) + 28 <= Q.dn(as_of):
            got = {}
            for a, loss in b["rows"]:
                s = Q.Series("p", "", "", "", P["px"][a])
                got[a] = (float(s.at(np.array([Q.dn(b["as_of"]) + 28]), 12)[0] / s.at(np.array([Q.dn(b["as_of"])]), 12)[0] - 1), abs(loss))
            g = lambda z: float(sum(got[a][0] / got[a][1] for a in z) / sum(1 / got[a][1] for a in z))  # noqa: E731
            b["list"], b["all"] = r4(g([a for a, _ in b["rows"]][:R.TOP])), r4(g([a for a, _ in b["rows"]]))
            b["spy"] = r4(got["SPY"][0]) if "SPY" in got else None
    doc["live"] = [{k: b[k] for k in ("as_of", "list", "all", "spy")} for b in book if b.get("list") is not None][-60:]
    doc["next_grade"] = Q.ds(Q.dn(min((b["as_of"] for b in book if b.get("list") is None), default=as_of)) + 28)
    v = S.get("data/tool-verdicts.json") or {}
    doc["engines"] = [{"name": t.get("name"), "page": t.get("page"), "verdict": t.get("verdict")} for t in (v.get("tools") or v.get("rows") or []) if str(t.get("verdict", "")).lower() in ("proven", "edge")][:12]
    return doc


# ---------------------------------------------------------------- claims
def said_on(part):
    """the day a video was published, else the day it was added: its "now" is measured on it."""
    d = str((part.get("about") or {}).get("published") or "")[:10] if isinstance(part.get("about"), dict) else ""
    return d if re.fullmatch(r"\d{4}-\d\d-\d\d", d) else int(part.get("created") or 0)


def read_and_check(today, weak, st, dry):
    """his notes, his videos and the web: every new claim into the list, every rule tested again with the newest month."""
    led = S.get(N.KEPT, S.PRIVATE) or {}
    vids = S.get(N.VIDEOS, S.PRIVATE) or {}
    kept = S.get(B.KEPT, S.PRIVATE) or {}
    ns, why_not = B.raw_notes()
    cs, n = [], {"notes_new": 0, "videos_new": 0, "videos_wait": 0, "web": 0}
    until_, top = led.get("until", 0), led.get("until", 0)
    rules = led.setdefault("rules", {})

    def add(text, when, src):
        d = min(datetime.fromtimestamp(when / 1000, timezone.utc).strftime("%Y-%m-%d"), today) if isinstance(when, (int, float)) else min(when, today)
        cs.extend((c, src) for c in N.facts(text, d, src["type"] == "note"))      # a note may be an old article pasted in, so its "now" has no date
        for r in N.rules_in(text):
            put(r, src)

    def put(r, src):
        z = rules.setdefault(B.fingerprint(r), {"rule": {a: r[a] for a in ("expr", "target", "dir", "words", "lag", "idea", "key") if r.get(a) is not None}, "src": []})
        z["rule"]["words"] = r["words"]
        if src not in z["src"] and len(z["src"]) < 6:
            z["src"].append(src)
    seen_v, unsure = {}, set()
    for x in ns:
        t = int(x.get("created") or 0)
        v = B.video_of(x)
        if v:
            seen_v.setdefault(v, []).append(x)
        elif t > until_:
            add(str(x.get("text") or ""), t, {"type": "note"})
            n["notes_new"] += 1
            top = max(top, t)
    for v, parts in seen_v.items():
        if any("doubt" not in p for p in parts):                         # its accuracy check hasn't finished: nothing in it counts yet
            n["videos_wait"] += 1
            continue
        h = hashlib.sha1("|".join(sorted(str(p.get("text")) + str(p.get("doubt")) + str(p.get("compared")) for p in parts)).encode()).hexdigest()[:16]
        if vids.get(v) == h:
            continue
        for led_c in list(led.get("claims", {}).values()) + list(rules.values()):    # a corrected transcript replaces what was read before
            led_c["src"] = [s for s in led_c["src"] if s.get("v") != v]
        src = {"type": "video", "v": v}
        if not all(p.get("compared") is True for p in parts):             # not yet held against the sound: a number in it may be misheard
            unsure.add(v)
        add(" ".join(N.without_doubt(str(p.get("text") or ""), p.get("doubt")) for p in sorted(parts, key=lambda p: int(re.sub(r"\D", "", str(p.get("id") or "0").rsplit("-", 1)[-1]) or 0))), said_on(parts[0]), src)
        vids[v] = h
        n["videos_new"] += 1
    if not why_not:
        for v in [v for v in vids if v not in seen_v]:                     # a video he took out of his brain is forgotten
            vids.pop(v)
            for x in list(led.get("claims", {}).values()) + list(rules.values()):
                x["src"] = [s for s in x["src"] if s.get("v") != v]
    if not dry or "web" in sys.argv:
        texts, notes = N.read_web(led, today, weak, log=lambda *a: None)
        for src, when, text in texts:
            add(text, when, src)
        n["web"], n["web_refused"] = len(texts), notes
    for r in B.RL.RULES2:                                                 # the rules read out of his notes by hand
        put(dict(r, words=PL.say(r) or "Part of an idea: " + str(r.get("idea") or "")), {"type": "note"})      # what was tested, not the larger idea around it
    for r in (kept.get("rules") or {}).values():
        put(r, {"type": "note"})
    links = S.get(AB.LINKS, S.PRIVATE) or {}
    for z in rules.values():
        z.pop("n", None)
    for a in links.get("links", []):                                      # what the reader understood, note by note (absorb.py)
        if a["rule"]:
            for kind in ("note",) * bool(a["n"]) + ("video",) * bool(a["videos"]):
                put(a["rule"], {"type": kind})
            z = rules[B.fingerprint(a["rule"])]
            z["n"] = z.get("n", 0) + FO.voice(a)
    log("claims read:", n, "%d facts, %d rules" % (len(cs), len(rules)), "from the reader %d ideas" % len(links.get("links", [])))
    N.prefetch([c for c, _ in cs])
    for c, src in cs:
        s, w = N.verify(c)
        if s == N.FAILED and src.get("v") in unsure:
            s, w = N.OPEN, "the transcript's numbers haven't been held against the sound yet, so the video may not have said it"
        N.note(led, c, s, w, src, today)
    rs = [z["rule"] for z in rules.values() if z["src"]]
    verdicts, data, tg = N.test_rules(rs)
    for f, (s, w) in N.settle(rs, verdicts, data, tg).items():
        for src in rules[f]["src"]:
            N.note(led, {"id": "rule|" + f, "kind": "rule", "words": rules[f]["rule"]["words"]}, s, w, src, today)
        led["claims"]["rule|" + f].update(events=verdicts[f]["events"], p=verdicts[f].get("p"), gain=verdicts[f].get("gain"), on=verdicts[f].get("on"), n=rules[f].get("n") or 1)
    for k in [k for k, c in led["claims"].items() if not c["src"]]:
        led["claims"].pop(k)
    led["until"], led["day"] = top, today
    led["read"] = {"notes": sum(1 for x in ns if not B.video_of(x)), "videos": len(vids), "videos_wait": n["videos_wait"], "pages": len(led.get("pages", []))}
    led["held_rules"] = [z["rule"] for f, z in rules.items() if led["claims"].get("rule|" + f, {}).get("status") == N.HELD]      # the only ones daily.py lets into its lessons
    if not dry:
        S.put(N.KEPT, led, S.PRIVATE)
        S.put(N.VIDEOS, vids, S.PRIVATE)
    doc = N.public(led, today)
    doc.update(today_read=dict(n, why=why_not or None), used=len(led["held_rules"]))
    if links.get("links"):
        doc["brain"] = AB.public(links, led["claims"], weighed(st), chicago_day())
        doc["brain"]["now"] = VT.board(links["links"], data, tg, datetime.now(timezone.utc).strftime("%Y-%m"))
    return doc


def chicago_day():
    from zoneinfo import ZoneInfo
    return datetime.now(timezone.utc).astimezone(ZoneInfo("America/Chicago")).strftime("%Y-%m-%d")


def weighed(st):
    """did giving his notes more weight make the short predictions better? -> each of the two ways: tried, better in both parts of history, on trial, in use."""
    out = []
    for w in (FO.MORE, FO.ONLY):
        t = {k.split("|", 1)[0]: v for k, v in (st.get("tests") or {}).items() if k.endswith("|" + w) and v.get("late") is not None}
        both = [k for k, v in t.items() if (v["early"] or 0) > 0 and v["late"] > 0]
        out.append({"what": w, "tried": len(t), "better": len(both), "trial": [k for k, ws in (st.get("trials") or {}).items() if w in ws], "used": [k for k, x in (st.get("adopted") or {}).items() if x == w],
                    "best": sorted(([k, r4(t[k]["early"]), r4(t[k]["late"]), t[k]["luck"]] for k in both), key=lambda z: z[3])[:5]})
    return out


# ---------------------------------------------------------------- the day
def gathered():
    """daily.py's own gathering of this run when it made one; otherwise a new one."""
    try:
        if time.time() - os.path.getmtime(HANDED) < 5400:
            with open(HANDED, "rb") as f:                                # written minutes ago by our own step on this machine
                return pickle.load(f)
    except OSError:
        pass
    return T.gather(newest=True, log=lambda *a: None)


def main():
    dry = "dry" in sys.argv
    now = datetime.now(timezone.utc)
    today = now.date().isoformat()
    broken, tries = [], int(os.environ.get("TRIES") or 1)
    if not dry:
        HL.book({"t": int(now.timestamp()), "at": now.isoformat(timespec="seconds"), "ok": None, "tries": tries, "daily": os.environ.get("DAILY") or None})

    def part(name, f, *a):
        try:
            v = f(*a)
            log("done:", name)
            return v
        except Exception as ex:  # noqa: BLE001 - one broken part never stops the others; its kind of error is shown, never its text (it could hold a note)
            tb, at = ex.__traceback__, ""
            while tb:
                at, tb = "%s:%d" % (os.path.basename(tb.tb_frame.f_code.co_filename), tb.tb_lineno), tb.tb_next
            broken.append({"what": name, "error": type(ex).__name__})
            log("FAILED:", name, type(ex).__name__, at)
            return None
    P = gathered()
    as_of = P["as_of"]
    log("gathered", len(P["ser"]), as_of)
    prev = S.get(DOC) or {}
    st = S.get(STATE, S.PRIVATE) or {}
    for k, v in (("recipe", {}), ("tests", {}), ("trials", {}), ("adopted", {}), ("said", {}), ("misses", []), ("switches", []), ("rests", {}), ("closed", []), ("orders", []), ("tested", [])):
        st.setdefault(k, v)
    st["day"] = today
    done = S.get(GRADES, S.PRIVATE) or {}
    doc = {"version": VERSION, "at": now.isoformat(timespec="seconds"), "as_of": as_of}
    fresh_close = st.get("as_of") != as_of or "again" in sys.argv

    def short():
        days = K.rows(P)
        X, names = K.table(P, days)
        W.update(P=P, ser=P["ser"], days=days, X=X, names=names, ts=K.targets(P, days), storm=MS.storms(P, days), links=(S.get(AB.LINKS, S.PRIVATE) or {}).get("links"))
        kept = None if fresh_close else S.get_npz(PAST)
        if kept is not None and len(kept["days"]) == len(days):
            cur, rec, raws = {t["id"]: {"p": kept["p|" + t["id"]], "base": kept["b|" + t["id"]]} for t in W["ts"] if "p|" + t["id"] in kept}, st.get("rec") or {}, None
        else:
            cur, rec, raws = study(st)
        W.update(cur=cur, rec=rec, recipe=st["recipe"])
        log("studied" if raws else "nothing new to study", len(W["ts"]))
        fresh = grade_all(st, done, today)
        ask = explain(st, done, fresh, cur, today)
        adopt(st, done, today)
        rec_ = {}
        for r in sorted(done.values(), key=lambda r: r["as_of"]):
            rec_.setdefault(r["id"], []).append(((r["p"] - r["y"]) ** 2, (r["base"] - r["y"]) ** 2))
        bad = HL.bad(rec_)
        st["rests"] = {k: st["rests"].get(k, today) for k in bad}
        n, new, left = try_changes(st, ask, today, (BUDGET * .45 if raws else BUDGET * .7))
        st["tested"] = (st["tested"] + [{"day": today, "n": n, "asked": len(ask), "new": new}])[-400:]
        log("graded %d, misses %d, changes tested %d, on trial %s, left %d" % (len(fresh), len(ask), n, new, left))
        first, calls = S.get(FIRST, S.PRIVATE), None
        told = S.get(CALLS % as_of, S.PRIVATE)
        late = now >= next_open(as_of)
        if not told and raws and not late:
            calls, docs = predict(st, cur, rec, raws, first, as_of, now)
            before = S.get(CALLS % (prev.get("as_of") or "none"), S.PRIVATE) or {}
            odd = HL.wild([dict(c, odds=c["model"]) for c in calls], [dict(c, odds=c["model"]) for c in before.get("calls", [])])
            for c in calls:
                if c["id"] in odd:
                    c.update(odds=c["base"], standing="none", odd=True)
            told = {"as_of": as_of, "made": now.isoformat(timespec="seconds"), "calls": calls}
            if not dry:
                S.put(CALLS % as_of, told, S.PRIVATE, once=True)
                S.put(OPENED % as_of, told, max_age=86400, once=True)
                if not first:
                    S.put(FIRST, docs, S.PRIVATE, once=True)
                    st["first"] = as_of
        elif not told:
            told = {"as_of": prev.get("as_of"), "made": (prev.get("short") or {}).get("made"), "calls": (prev.get("short") or {}).get("calls") or []}
            log("no predictions made:", "too late, the market has opened" if late else "nothing new")
        live = {}
        for r in done.values():
            z = live.setdefault(r["id"], [0, 0, 0])
            z[0] += 1
            if MS.lean(r):
                z[1], z[2] = z[1] + 1, z[2] + MS.right(r)
        for c in told["calls"]:
            c["record"], c["live"] = rec.get(c["id"]), live.get(c["id"], [0, 0, 0])
        if raws:
            st["rec"] = rec
            fri = np.flatnonzero((days - Q.dn("1993-01-08")) % 7 == 0)
            i5 = np.append(fri[days[fri] >= Q.dn("2002-01-04")], len(days) - 1)
            g3 = lambda a: [r4(v, 3) for v in a[i5]]  # noqa: E731
            hist = {"as_of": as_of, "days": [int(d) for d in days[i5]], "of": {t["id"]: {"name": t["name"], "p": g3(cur[t["id"]]["p"]), "b": g3(cur[t["id"]]["base"]), "y": [None if not np.isfinite(v) else int(v) for v in t["y"][i5]]} for t in W["ts"]}}
            if not dry:
                S.put_npz(PAST, days=days, **{"p|" + k: v["p"] for k, v in cur.items()}, **{"b|" + k: v["base"] for k, v in cur.items()})
                S.put(HIST, hist, max_age=3600)
            for c in told["calls"]:
                p = cur.get(c["id"], {}).get("p")
                a = int(np.searchsorted(days, days[-1] - 364, "right") - 1)
                c["year_ago"] = r4(p[a]) if p is not None else None
        ms = [dict(m, tested=(st["tests"].get("%s|%s" % (m["id"], m["change"])) or {}).get("out")) for m in st["misses"][::-1]]
        t_ = st["tests"].values()
        opened = sorted({(c["until"]) for c in told["calls"]})
        return {"made": told["made"], "for": told["as_of"], "calls": told["calls"], "report": report(done), "checked": checked(done, {t["id"]: (t["name"], t["unit"]) for t in W["ts"]}), "graded": len(done), "graded_today": len(fresh), "first": st.get("first"), "against_first": against_first(done), "next_grade": opened[0] if opened else None,
                "misses": ms[:60], "miss_count": {v: sum(m["verdict"] == v for m in ms) for v in (MS.UNLUCKY, MS.WRONG, MS.RARE, MS.GUESS)}, "changes": {"tested": len(st["tests"]), "today": sum(d["n"] for d in st["tested"] if d["day"] == today), "left": left,
                "helped_history": sum(x.get("out") == "trial" for x in t_), "hints": sum(x.get("out") == "hint" for x in t_), "trials": [{"id": k, "what": w, **{a: st["tests"].get("%s|%s" % (k, w), {}).get(a) for a in ("early", "late", "luck", "day")}, "live": sum(1 for r in done.values() if r["id"] == k and w in (r.get("tr") or {}))} for k, ws in st["trials"].items() for w in ws],
                "adopted": st["adopted"], "switches": st["switches"][-20:]}, "tries": len(W["ts"]) * len(K.RECIPES)}
    doc["short"] = part("short predictions", short) or prev.get("short")
    weak = sorted(K.SUBJECT, key=lambda s: np.mean([(c.get("record") or {}).get("unseen", {}).get("skill", 0) if (c.get("record") or {}).get("unseen") else 0 for c in (doc["short"] or {}).get("calls", []) if c["subject"] == s] or [0]))
    turn = int(Q.dn(today)) % 4
    doc["reward"] = (part("risk to reward", rewards, P, st, as_of, today) if fresh_close or not (prev.get("reward") or {}).get("shown") else None) or prev.get("reward")
    doc["ways"] = (part("ways of making money", lambda: {"as_of": as_of, "rows": Y.learn(P), "cant": Y.CANT}) if fresh_close or not prev.get("ways") else None) or prev.get("ways")
    doc["claims"] = part("claims", read_and_check, today, [weak[0], weak[turn]], st, dry) or prev.get("claims")
    late, ended = HL.late(P["ser"], as_of)
    b = [] if dry else HL.book(last={"ok": not broken, "why": ", ".join(x["what"] for x in broken) or None, "took": int(time.time() - T0)})
    doc["health"] = {"runs": HL.runs(b, now.timestamp()) if b else None, "broken": broken, "late": late[:40], "late_n": len(late), "ended": ended, "mended": P.get("mended") or [], "missing": P["notes"][:12], "rests": st["rests"],
                     "odd": [c["id"] for c in (doc["short"] or {}).get("calls", []) if c.get("odd")], "daily": os.environ.get("DAILY") or None, "tries": tries, "where": HL.machine(), "took": int(time.time() - T0)}
    st["as_of"] = as_of if not any(x["what"] == "short predictions" for x in broken) else st.get("as_of")
    summary(doc)
    if dry:
        log("dry run: nothing written")
        return 0
    S.put(GRADES, done, S.PRIVATE)
    S.put(STATE, st, S.PRIVATE)
    S.put(DOC, doc)
    log("published", as_of)
    return 1 if broken else 0


def summary(doc):
    """what the run's log says: numbers and our own words only."""
    s = doc["short"] or {}
    for c in s.get("calls", []):
        u = c.get("record") or {}
        log("  %-16s %-5s odds %.2f usual %.2f a year ago %s | since 2011 leans %s right %s usual %s" % (c["id"], c["standing"], c["odds"], c["base"], c.get("year_ago"), u.get("leans"), u.get("right"), u.get("usual")))
    log("changes", {k: v for k, v in (s.get("changes") or {}).items() if k != "trials"}, (s.get("changes") or {}).get("trials"))
    log("reward", [(r["id"], r["gain"], r["loss"], r["ratio"]) for r in (doc["reward"] or {}).get("rows", [])[:6]], (doc["reward"] or {}).get("engines"))
    log("ways", [(r["id"], r["verdict"]) for r in (doc["ways"] or {}).get("rows", [])])
    c = doc["claims"] or {}
    log("claims", c.get("total"), c.get("by"), c.get("today_read"), "used", c.get("used"), "trust", len(c.get("trust") or []))
    log("health", {k: v for k, v in doc["health"].items() if k != "late"}, [(r["name"], r["last"]) for r in doc["health"]["late"][:12]])


if __name__ == "__main__":
    sys.exit(main())
