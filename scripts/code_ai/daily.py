"""One night of the coding AI, in three parts that never share a machine:
  plan   (has the keys, runs no code of the model): reads what it knows and writes tonight's work, split over a few machines
  work   (no keys, code runs without network): answers, runs, repairs, writes down lessons
  keep   (has the keys, runs no code of the model): adds up the night, decides what to use from now on, publishes the page's file
Kinds of night work: practice (try, read the error, try again, note the lesson), trial (does a way of using what it learned help?),
exam (its score; the answers are never shown to it and never decide anything)."""
import argparse
import glob
import gzip
import json
import math
import os
import re
import sys
import time
from datetime import date, datetime, timedelta, timezone
from zoneinfo import ZoneInfo

import memory as K
import model as M
import tasks as T

CHI = ZoneInfo("America/Chicago")
PRIVATE, LIVE = "justhodl-ai-857687956942", "justhodl-dashboard-live"
STATE, LIB, HARD, PUBLIC = "code-ai/state.json.gz", "code-ai/library.json.gz", "code-ai/hard.json.gz", "data/code-ai.json"
VERSION = "1.0.0"
TRIES = 3                                                                     # the first try and two repairs
MOST = {"web": 1100, "hard": 1000, "read": 420, "tests": 600}
SECS = 26                                                                     # one answer, all told, on GitHub's machine
REVISIT = 6                                                                   # days until a problem it failed comes back


def learn_day(now=None):
    """a learning day runs from noon to noon in Chicago, as for the market AI"""
    return ((now or datetime.now(timezone.utc)).astimezone(CHI) - timedelta(hours=12)).date().isoformat()


# ------------------------------------------------------------------ storage (plan and keep only)
def s3():
    import boto3
    return boto3.client("s3", region_name="us-east-1")


def get(key, default, bucket=PRIVATE):
    c = s3()
    try:
        b = c.get_object(Bucket=bucket, Key=key)["Body"].read()
    except c.exceptions.NoSuchKey:
        return default
    return json.loads(gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b)


def put(key, doc, bucket=PRIVATE):
    assert (bucket == PRIVATE and key.startswith("code-ai/")) or (bucket == LIVE and key in (PUBLIC, "data/code-ai-loop.json")), key
    s3().put_object(Bucket=bucket, Key=key, Body=gzip.compress(json.dumps(doc, separators=(",", ":"), allow_nan=False).encode(), 6), ContentType="application/json", ContentEncoding="gzip", CacheControl="max-age=300")


def fresh_state():
    return {"version": VERSION, "start": None, "days": [], "ways": {}, "trials": {}, "exam": {"first": {}, "helper": {}, "now": {}, "sittings": []}, "seen": {}, "taught": {}, "models": {}}


# ------------------------------------------------------------------ plan
def due(kind, shelf, seen, day, known=()):
    """What to practise in a kind: problems it failed that are due again, then new ones. Solved ones don't come back."""
    back, new = [], []
    for t in shelf:
        s = seen.get(t["id"])
        if not s:
            if t["id"] not in known:
                new.append(t)
        elif not s["ok"] and s["day"] <= (date.fromisoformat(day) - timedelta(days=REVISIT)).isoformat() and s.get("times", 1) < 4:
            back.append(t)
    return back, new


def shares(state, kinds, total):
    """More practice where it fails more; every kind gets some."""
    w = {}
    for k in kinds:
        r = [s for i, s in state["seen"].items() if s["kind"] == k][-60:]
        rate = (sum(s.get("first", False) for s in r) + 2) / (len(r) + 4)
        w[k] = 1.1 - rate
    z = sum(w.values())
    return {k: max(1, round(total * v / z)) for k, v in w.items()}


def student_way(state, k):
    w = way_of(state, k)
    return K.PLAIN if w.get("helper") else w


def at_home(state):
    """His own computers do the practising now: enough answers came from them in the last day."""
    return (state.get("desk") or {}).get("day", 0) >= 150


def plan(state, lib, D, day, practice, trials, exam, shards, only=None, teach=0):
    """-> [(who answers, work list)], one per machine: the two models never share one"""
    kinds = [k for k in T.KINDS if D["practice"][k] and (not only or k in only)]
    practice = 0 if at_home(state) else practice
    known = {s["id"] for s in lib["solved"] if s.get("by") == "september"}          # it solved these in September
    items, sh = [], shares(state, kinds, practice) if practice else {}
    for k in kinds if practice else []:
        back, new = due(k, D["practice"][k], state["seen"], day, known)
        take = back[: max(1, sh[k] // 3)]
        for t in take + new[: sh[k] - len(take)]:
            items.append({"do": "practice", "task": t, "way": student_way(state, k)})
    for k in kinds if trials else []:
        tr = state["trials"].get(k, {})
        H = not tr.get("H", {}).get("verdict")
        if at_home(state):                                                    # his computers do the first model's trials; here only the helper is set against what it did there
            items += [{"do": "trial", "task": t, "ways": ["H"], "who": "helper"} for t in [t for t in D["trial"][k] if t["id"] in tr.get("plain", {}) and t["id"] not in K.done_with(tr, "H")][:trials] if H]
            continue
        W = K.open_arms(state, lib, k)
        for t in [t for t in D["trial"][k] if t["id"] not in tr.get("plain", {})][:trials] if W or H else []:
            items.append({"do": "trial", "task": t, "ways": W})
            if H:
                items.append({"do": "trial", "task": t, "ways": ["H"], "who": "helper"})
    if teach:
        left = {}
        for i, x in state["seen"].items():
            if not x["ok"] and i not in state["taught"]:
                left.setdefault(x["kind"], []).append(i)
        where = {t["id"]: t for k in kinds for t in D["practice"][k]}
        for r in range(teach):                                                # turn by turn, so that every kind gets some
            for k in kinds:
                if sum(x["do"] == "teach" for x in items) < teach and len(left.get(k, [])) > r and left[k][r] in where:
                    items.append({"do": "teach", "task": where[left[k][r]], "who": "helper"})
    for sit in filter(None, exam.split("+")):
        for k in kinds:
            if sit == "now" and (k not in state["ways"] or state["ways"][k].get("helper")):   # still the first-day copy, or the helper, whose exam is known
                continue
            for t in paper(D, k) if sit == "now" else missing(state, D, sit, k):
                items.append({"do": "exam", "task": t, "way": way_of(state, k) if sit == "now" else K.PLAIN, "sitting": sit, "who": "helper" if sit == "helper" else "own"})
    for x in items:
        x.setdefault("who", "own")
    out = []
    for who in ("own", "helper"):
        mine = [x for x in items if x["who"] == who]
        load = sum(map(weigh, items)) or 1
        out += [(who, w) for w in split(mine, max(1, round(shards * sum(map(weigh, mine)) / load))) if w]
    return out


def split(items, shards):
    items.sort(key=lambda x: (T.KINDS.index(x["task"]["kind"]), x["do"]))
    shards = max(1, min(shards, math.ceil(sum(map(weigh, items)) * SECS / 4200)))   # no more machines than the night needs: about 70 minutes each
    out, cost, groups = [[] for _ in range(shards)], [0.0] * shards, {}
    for x in items:                                                          # a kind stays on as few machines as fits: its shared beginning is then read once
        groups.setdefault((x["do"], x["task"]["kind"]), []).append(x)
    size = max(1.0, sum(map(weigh, items)) / shards)
    for g in sorted(groups.values(), key=lambda g: -sum(map(weigh, g))):
        part, c = [], 0.0
        for x in g + [None]:
            if x is None or (c + weigh(x) > size * .6 and part):
                i = cost.index(min(cost))
                out[i] += part
                cost[i] += c
                part, c = [], 0.0
            if x:
                part.append(x)
                c += weigh(x)
    return out


def weigh(x):
    k = x["task"]["kind"]
    return {"web": 2.2, "hard": 2.4, "tests": 1.3, "read": 1.2}.get(k, 1.0) * (1.6 if x["do"] in ("practice", "teach") else len(x["ways"]) + (x["who"] == "own") if x["do"] == "trial" else 1)


def way_of(state, k):
    return state["ways"].get(k) or K.PLAIN


def paper(D, k):
    """The exam problems of a kind: always the same ones."""
    return D["exam"][k][: T.EXAM_N[k] + (8 if k in ("debug", "tests", "read") else 0)]


def missing(state, D, sit, k):
    have = (state["exam"][sit].get(k) or {}).get("r", {})
    return [t for t in paper(D, k) if t["id"] not in have and t["id"] not in state.get("no_exam", [])]


def which_exam(state, D, day):
    """The first sitting of both models once, until every problem was answered; after that what it learned is examined every Sunday."""
    left = [sit for sit in ("first", "helper") if any(missing(state, D, sit, k) for k in T.KINDS)]
    if left:
        return "+".join(left)
    if date.fromisoformat(day).weekday() == 6 and any(not w.get("helper") for w in state["ways"].values()) and not any(s["day"] == day and s.get("sat") for s in state["exam"]["sittings"]):
        return "now"
    return ""


def cmd_plan(a):
    state, lib = get(STATE, None) or fresh_state(), get(LIB, {"solved": [], "lessons": []})
    hard = (get(HARD, {"tasks": []}) or {}).get("tasks", [])
    import invent as V
    D = T.shelves(os.environ["CODE_AI_DATA"], T.LANGS, hard + V.sure(sys.modules[__name__]))
    day = a.day or learn_day()
    if a.once and any(d["day"] == day and d.get("nightly") for d in state["days"]):
        work = []
        print("this day is already done")
    else:
        work = plan(state, lib, D, day, a.practice, a.trials, which_exam(state, D, day) if a.exam == "auto" else a.exam, a.shards, a.only.split(",") if a.only else None, a.teach)
    os.makedirs(a.out, exist_ok=True)
    for i, w in enumerate(work):
        json.dump({"day": day, "shard": i, "who": w[0], "nightly": a.once, "tr": {k: {"W": v["W"]} for k, v in state["trials"].items() if "W" in v}, "items": w[1]}, open("%s/plan-%d.json" % (a.out, i), "w"))
    json.dump(lib, gzip.open(a.out + "/library.json.gz", "wt"))
    go = list(range(len(work)))
    print("day", day, "work", [(who, len(w)) for who, w in work])
    if os.environ.get("GITHUB_OUTPUT"):
        open(os.environ["GITHUB_OUTPUT"], "a").write("shards=%s\nday=%s\n" % (json.dumps(go), day))


# ------------------------------------------------------------------ work
def ready_task(t, run):
    return T.derive(t["kind"], t["row"], t["shelf"], run, t.get("v", 0)) if "row" in t else t


def cmd_work(a):
    import judge as J
    P = json.load(open("%s/plan-%d.json" % (a.dir, a.shard)))
    a.model = M.OWN if P["who"] == "own" else M.HELPER
    lib = json.load(gzip.open(a.dir + "/library.json.gz", "rt"))
    path, sha, _ = M.fetch(a.model, os.environ.get("CODE_AI_MODELS", "/tmp/models"))
    m, t0, out = M.Model(a.model, path), time.time(), []
    run = lambda c: J.run_program("python", c, 8)[:2]                        # noqa: E731
    can = set(J.ready())
    for x in P["items"]:
        if time.time() - t0 > a.minutes * 60:
            break
        t = x["task"]
        if t.get("lang") in T.LANGS and t["lang"] not in can:
            continue
        s = time.time()
        try:
            t = ready_task(t, run)
        except Exception as ex:  # noqa: BLE001 - a row that can't be made into a problem is passed over
            print("passed over", x["task"]["id"], type(ex).__name__)
            t = None
        if not t:
            out.append({"do": x["do"], "id": x["task"]["id"], "kind": x["task"]["kind"], "skip": 1})
            continue
        ask, most = T.ask_of(t), MOST.get(t["kind"], 700)
        r = {"do": x["do"], "id": t["id"], "kind": t["kind"]}
        if x["do"] == "practice":
            r.update(practise(m, J, t, ask, most, x["way"], lib))
        elif x["do"] == "trial":
            if P["who"] == "own":
                r["plain"] = J.judge(t, m.say(K.turns(M.SYSTEM, ask, t, K.PLAIN, lib), most))["ok"]
            r["ways"] = {str(i): J.judge(t, m.say(K.turns(M.SYSTEM, ask, t, K.arm(i, P.get("tr", {}).get(t["kind"])), lib), most))["ok"] for i in x["ways"]}
        elif x["do"] == "teach":
            r.update(practise(m, J, t, ask, most, K.PLAIN, lib, 2))
            r.pop("lesson", None)
        else:
            v = J.judge(t, m.say(K.turns(M.SYSTEM, ask, t, x["way"], lib), most))
            r.update(ok=v["ok"], sitting=x["sitting"], way=x["way"])
        r["secs"] = round(time.time() - s, 1)
        out.append(r)
        print(r["do"], r["id"], "ok" if r.get("ok") or r.get("plain") or any(r.get("ways", {}).values()) else "no", r["secs"], flush=True)
    os.makedirs(a.out, exist_ok=True)
    json.dump({"day": P["day"], "shard": a.shard, "who": P["who"], "nightly": bool(P.get("nightly")), "model": a.model, "sha256": sha, "minutes": round((time.time() - t0) / 60, 1), "planned": len(P["items"]), "tokens": m.tokens_out, "rows": out}, open("%s/result-%d.json" % (a.out, a.shard), "w"))


def repair_ask(said):
    return "It failed when it was run:\n%s\n\nFind the cause and give the whole corrected answer in one code block." % said[:900]


def lesson_ask(said, kind):
    return "That passes. Your earlier answer failed with:\n%s\n\nIn one sentence of at most 25 words, write the general rule that avoids this mistake in future %s work. No code block, no mention of this problem." % (said[:400], T.NAMES[kind])


def practise(m, J, t, ask, most, way, lib, tries=TRIES):
    """Try; when it fails read what the machine said and try again; when a repair works, write down the rule."""
    turns = K.turns(M.SYSTEM, ask, t, way, lib)
    said = []
    for k in range(tries):
        a = m.say(turns, most)
        v = J.judge(t, a)
        if v["ok"]:
            r = {"ok": True, "tries": k + 1, "words": t["words"], "ask": ask, "answer": shown(J, t, a)}
            if k:
                r["said"] = said[-1][:300]
                les = m.say(turns + [("assistant", a), ("user", lesson_ask(said[-1], t["kind"]))], 60)
                r["lesson"] = K.tidy(les)
            return r
        said.append(v["said"])
        turns = turns + [("assistant", a[:4000]), ("user", repair_ask(v["said"]))]
        if t["kind"] == "read":                                               # the answer would be given away by the error
            break
    return {"ok": False, "tries": len(said), "said": said[-1][:300]}


def shown(J, t, a):
    """The answer as it is kept for looking up: the code only (or the few steps, for reading code)."""
    if t["kind"] == "read":
        return a.strip()[:900]
    lang = {"cpp": "cpp", "csharp": "csharp"}.get(t["lang"], t["lang"])
    return "```%s\n%s```" % (lang, J.code_of(a)[:3500])


# ------------------------------------------------------------------ keep
def cmd_keep(a):
    state, lib = get(STATE, None) or fresh_state(), get(LIB, {"solved": [], "lessons": []})
    R = [json.load(open(p)) for p in sorted(glob.glob(a.dir + "/result-*.json"))]
    if not R:
        sys.exit("no machine finished its part")
    keep(state, lib, R)
    if a.dry:
        print(json.dumps(public(state, lib))[:3000])
        return
    put(LIB, lib)
    put(STATE, state)
    put(PUBLIC, public(state, lib), LIVE)
    print("kept", state["days"][-1]["day"], json.dumps(state["days"][-1])[:1500])


def clean(s, n):
    return re.sub(r"[\x00-\x08\x0b-\x1f]", "", s)[:n] if isinstance(s, str) else ""


def keep(state, lib, R):
    """Adds one night's results. Whatever comes from the machines that ran the model's code is only read as data."""
    day = R[0]["day"]
    state["version"] = VERSION
    state["start"] = state["start"] or day
    for r in R:
        m = state["models"].setdefault(r["who"], {"name": r["model"], "sha256": r["sha256"]})
        if m["sha256"] != r["sha256"]:
            raise SystemExit("another model than the one it has learned with: start a new record on purpose")
    e = next((d for d in state["days"] if d["day"] == day), None)
    if not e:
        e = {"day": day, "runs": [], "practice": {}, "kinds": {}, "lessons": [], "adopted": [], "dropped": [], "trials": 0}
        state["days"].append(e)
        state["days"].sort(key=lambda d: d["day"])
    e["runs"].append(datetime.now(timezone.utc).isoformat(timespec="seconds"))
    e["minutes"] = round(e.get("minutes", 0) + sum(r["minutes"] for r in R), 1)
    if any(r.get("nightly") for r in R):
        e["nightly"] = True
    for q in (r["desk"] for r in R if r.get("desk")):
        z = e.setdefault("desk", {"answers": 0, "right": 0, "tokens": 0, "ms": 0, "by": {}})
        for f in ("answers", "right", "tokens", "ms"):
            z[f] += int(q.get(f) or 0)
        for n, c in (q.get("by") or {}).items():
            z["by"][clean(n, 40)] = z["by"].get(clean(n, 40), 0) + int(c)
    P = e["practice"]
    have = {s["id"]: s for s in lib["solved"]}
    rows = [x for r in R for x in r["rows"] if x.get("kind") in T.KINDS and not x.get("skip")]
    for x in rows:
        if x["do"] != "practice":
            continue
        assert not x["id"].startswith("he/"), "an exam problem was practised"
        k, tries = x["kind"], int(x.get("tries", 1))
        kk = e["kinds"].setdefault(k, {"asked": 0, "first": 0, "fixed": 0})
        first, back = bool(x["ok"] and tries == 1), x["id"] in state["seen"]
        for b in (P, kk):
            b["asked"] = b.get("asked", 0) + 1
            b["first"] = b.get("first", 0) + first
            b["fixed"] = b.get("fixed", 0) + bool(x["ok"] and tries > 1)
        P["again"] = P.get("again", 0) + back
        P["again_ok"] = P.get("again_ok", 0) + bool(back and x["ok"])
        old = state["seen"].get(x["id"], {})
        state["seen"][x["id"]] = {"kind": k, "ok": bool(x["ok"]), "first": first, "day": day, "times": old.get("times", 0) + 1}
        if x["ok"] and x["id"] not in have:
            s = {"id": x["id"], "kind": k, "words": clean(x["words"], 400), "ask": clean(x["ask"], 4000), "answer": clean(x["answer"], 4000), "tries": tries, "day": day}
            lib["solved"].append(s)
            have[x["id"]] = s
        if x.get("lesson"):
            if K.add_lesson(lib["lessons"], k, clean(x["lesson"], 220), day):
                e["lessons"].append({"kind": k, "text": clean(x["lesson"], 220)})
    for x in rows:
        if x["do"] == "lesson" and x.get("lesson") and K.add_lesson(lib["lessons"], x["kind"], clean(x["lesson"], 220), day):
            e["lessons"].append({"kind": x["kind"], "text": clean(x["lesson"], 220)})
        if x["do"] == "web" and x.get("text") and K.add_lesson(lib.setdefault("web", []), x["kind"], clean(x["text"], 220), day):
            lib["web"][-1].update({q: clean(x[q], 300) for q in ("source", "url", "licence")})
            e.setdefault("web", []).append({"kind": x["kind"], "text": clean(x["text"], 220), "source": clean(x["source"], 120), "url": clean(x["url"], 300)})
        if x["do"] == "teach":
            assert not x["id"].startswith("he/"), "an exam problem was taught"
            state["taught"][x["id"]] = day
            z = e.setdefault("taught", {"asked": 0, "ok": 0})
            z["asked"] += 1
            z["ok"] += bool(x["ok"])
            if x["ok"] and x["id"] not in have:
                lib["solved"].append({"id": x["id"], "kind": x["kind"], "words": clean(x["words"], 400), "ask": clean(x["ask"], 4000), "answer": clean(x["answer"], 4000), "tries": 2, "day": day, "by": "helper"})
                have[x["id"]] = lib["solved"][-1]
    for x in sorted((x for x in rows if x["do"] == "trial"), key=lambda x: "plain" not in x):
        tr = state["trials"].setdefault(x["kind"], {})
        if "plain" in x:
            e["trials"] += 1
            tr["used"] = tr.get("used", 0) + 1
            tr.setdefault("plain", {})[x["id"]] = bool(x["plain"])
        elif x["id"] in tr.get("plain", {}):                                 # the helper is set against what the first model did on the same problem
            x["plain"] = tr["plain"][x["id"]]
        else:
            continue
        for i, ok in x["ways"].items():
            tr.setdefault("done", {}).setdefault(i, sorted(K.done_with(tr, i) - {x["id"]})).append(x["id"])
            w = tr.setdefault(i, {"asked": 0, "win": 0, "loss": 0})
            w["asked"] += 1
            w["win"] += bool(ok and not x["plain"])
            w["loss"] += bool(x["plain"] and not ok)
    for k, tr in state["trials"].items():
        for i in K.ARMS:
            w = tr.get(i)
            if not w or w.get("verdict") == "drop":
                continue
            v = K.decide(w["win"], w["loss"], w["asked"]) if not w.get("verdict") else "use" if i == "H" or K.stands(w["win"], w["loss"], w["asked"]) else "drop"
            if v != "wait":
                w["verdict"], w["size"] = v, K.size(lib, k, i)
            if v == "drop":
                e["dropped"].append({"kind": k, "way": K.arm(i, tr), "win": w["win"], "loss": w["loss"], "asked": w["asked"]})
        won = [i for i in K.ARMS if tr.get(i, {}).get("verdict") == "use"]
        if won:                                                               # of the ways that proved themselves, the one that gained most per problem
            i = max(won, key=lambda i: ((tr[i]["win"] - tr[i]["loss"]) / tr[i]["asked"], i != "H"))
            if state["ways"].get(k) != K.arm(i, tr):
                state["ways"][k] = K.arm(i, tr)
                e["adopted"].append({"kind": k, "way": K.arm(i, tr), "win": tr[i]["win"], "loss": tr[i]["loss"], "asked": tr[i]["asked"]})
        else:
            state["ways"].pop(k, None)                                        # what was in use lost its place: the plain model answers again
    K.again(state, lib)
    state["no_exam"] = sorted({*state.get("no_exam", []), *(x["id"] for r in R for x in r["rows"] if x["do"] == "exam" and x.get("skip"))})
    exams(state, rows, day, e)


def exams(state, rows, day, e):
    X, was = state["exam"], json.dumps(state["exam"]["now"])
    for sit in ("first", "helper", "now"):
        got = [x for x in rows if x["do"] == "exam" and x["sitting"] == sit]
        if not got:
            continue
        for k in T.KINDS:
            z = {x["id"]: bool(x["ok"]) for x in got if x["kind"] == k}
            if not z:
                continue
            if sit != "now":
                r = X[sit].setdefault(k, {"day": day, "r": {}})["r"]
                r.update({i: v for i, v in z.items() if i not in r})           # what a machine had no time for is added later; what stands stays
            else:
                X["now"][k] = {"day": day, "r": z, "way": next(x["way"] for x in got if x["kind"] == k)}
    for k, v in X["first"].items():
        if k not in state["ways"] or k not in X["now"]:                       # nothing it learned is in use there: it is still the first-day copy
            X["now"][k] = {"day": v["day"], "r": dict(v["r"]), "way": K.PLAIN}
    for k, w in state["ways"].items():
        if w.get("helper") and X["helper"].get(k):                            # there the helper answers now, and its exam is known
            X["now"][k] = {"day": X["helper"][k]["day"], "r": dict(X["helper"][k]["r"]), "way": w}
    if X["first"] and (json.dumps(X["now"]) != was or any(x["do"] == "exam" for x in rows)):
        c = compare(X)
        X["sittings"] = [s for s in X["sittings"] if s["day"] != day] + [dict(day=day, sat=any(x["do"] == "exam" and x["sitting"] == "now" for x in rows), **{q: c[q] for q in ("n", "first", "now", "win", "loss", "p")})]
        e["exam"] = {q: c[q] for q in ("n", "first", "now", "win", "loss", "p")}


def compare(X):
    """Today's AI against the copy from its first day, problem by problem."""
    n = f = w = win = loss = 0
    by = {}
    for k in T.KINDS:
        a, b = (X["first"].get(k) or {}).get("r", {}), (X["now"].get(k) or {}).get("r", {})
        ids = [i for i in a if i in b]
        if not ids:
            continue
        x = {"n": len(ids), "first": sum(a[i] for i in ids), "now": sum(b[i] for i in ids), "win": sum(b[i] and not a[i] for i in ids), "loss": sum(a[i] and not b[i] for i in ids)}
        by[k] = x
        n, f, w, win, loss = n + x["n"], f + x["first"], w + x["now"], win + x["win"], loss + x["loss"]
    return {"n": n, "first": f, "now": w, "win": win, "loss": loss, "p": round(K.sign_p(win, loss), 4), "by": by}


def verdict(c):
    """better only when a coin would do as well less than once in a hundred: the exam is looked at every week"""
    if not c["n"]:
        return "none"
    if c["win"] > c["loss"] and c["p"] < .01:
        return "better"
    if c["loss"] > c["win"] and K.sign_p(c["loss"], c["win"]) < .01:
        return "worse"
    return "same"


def asked(words):
    """The question as a person would read it: without the label it is looked up by, and without a bit of broken markup in the public set."""
    return re.sub(r"^(?:sql|pandas|shell|web page|python|javascript|what a program gives): ", "", re.sub(r"(?:\[link text\]\(https://\s*)+\)*\s*", "", words)).strip()[:260]


def home(state):
    """How his own computers do, without their names."""
    d = state.get("desk")
    return d and {"day": d.get("day", 0), "open": d.get("open", 0), "on": sum(bool(c.get("on")) for c in d.get("computers", [])), "computers": len(d.get("computers", [])), "speed": round(sum(c.get("speed") or 0 for c in d.get("computers", []) if c.get("on")), 1)}


def public(state, lib):
    """data/code-ai.json: scores, counts and rules in the AI's own words; no key, no note, nothing licensed."""
    c = compare(state["exam"])
    st = [d for d in state["days"] if d["practice"].get("asked")]
    days, by, a = [], {d["day"]: d for d in state["days"]}, date.fromisoformat(state["start"])
    today = max(learn_day(), state["days"][-1]["day"])
    while a.isoformat() <= today:
        d = by.get(a.isoformat())
        if d and d.get("desk"):                                               # the names of his computers stay out of the page's file
            d = dict(d, desk=dict({q: v for q, v in d["desk"].items() if q != "by"}, computers=len(d["desk"].get("by", {}))))
        days.append(d or {"day": a.isoformat(), "missed": True})
        a += timedelta(days=1)
    solved = {}
    for s in lib["solved"]:
        solved[s["kind"]] = solved.get(s["kind"], 0) + 1
    seen = {}
    for s in state["seen"].values():
        z = seen.setdefault(s["kind"], [0, 0])
        z[0] += 1
        z[1] += s["ok"]
    kinds = [dict(id=k, name=T.NAMES[k], group="language" if k in T.LANGS else "work", exam=c["by"].get(k), practised=seen.get(k, [0, 0])[0], solved=seen.get(k, [0, 0])[1], lessons=sum(x["kind"] == k for x in lib["lessons"]),
                  way=state["ways"].get(k), web=sum(x["kind"] == k for x in lib.get("web", [])), trial={i: w for i, w in state["trials"].get(k, {}).items() if i in K.ARMS}, helper=sum(state["exam"]["helper"].get(k, {}).get("r", {}).values()) if state["exam"]["helper"].get(k) else None) for k in T.KINDS]
    fixed = [s for s in lib["solved"] if s.get("tries", 1) > 1 and s["kind"] != "read" and not s.get("by")]
    H = [k for k in T.KINDS if state["exam"]["helper"].get(k)]
    sample = [{"kind": s["kind"], "day": s["day"], "ask": asked(s["words"]), "answer": s["answer"][:1500], "tries": s["tries"]} for s in fixed[-6:]][::-1]
    return {"version": state["version"], "updated": datetime.now(timezone.utc).isoformat(timespec="seconds"), "start": state["start"], "models": {w: dict(m, label=M.LABEL.get(m["name"], m["name"])) for w, m in state["models"].items()}, "helper_exam": {"n": sum(len(state["exam"]["helper"][k]["r"]) for k in H), "now": sum(sum(state["exam"]["helper"][k]["r"].values()) for k in H)} if H else None, "exam": {q: c[q] for q in ("n", "first", "now", "win", "loss", "p")}, "verdict": verdict(c),
            "sittings": state["exam"]["sittings"][-60:], "kinds": kinds, "days": days[-150:], "lessons": [{"kind": x["kind"], "text": x["text"], "day": x["day"], "seen": x.get("seen", 1), "used": bool((state["ways"].get(x["kind"]) or {}).get("lessons"))} for x in lib["lessons"]][-400:][::-1], "samples": sample,
            "web": [{"kind": x["kind"], "text": x["text"], "source": x.get("source", ""), "url": x.get("url", ""), "licence": x.get("licence", ""), "day": x["day"], "used": bool((state["ways"].get(x["kind"]) or {}).get("web"))} for x in lib.get("web", [])][-120:][::-1], "news": (state.get("web") or {}).get("news", [])[-12:][::-1], "reading": (state.get("web") or {}).get("log", [])[-40:][::-1], "desk": home(state),
            "totals": {"days": len(days), "studied": len(st), "asked": sum(d["practice"]["asked"] for d in st), "first": sum(d["practice"]["first"] for d in st), "fixed": sum(d["practice"]["fixed"] for d in st), "solved": sum(not s.get("by") for s in lib["solved"]), "september": sum(s.get("by") == "september" for s in lib["solved"]), "taught": sum(s.get("by") == "helper" for s in lib["solved"]), "lessons": len(lib["lessons"]), "web": len(lib.get("web", [])), "home": sum((d.get("desk") or {}).get("answers", 0) for d in state["days"]), "home_hours": round(sum((d.get("desk") or {}).get("ms", 0) for d in state["days"]) / 3.6e6, 1),
                       "again": sum(d["practice"].get("again", 0) for d in st), "again_ok": sum(d["practice"].get("again_ok", 0) for d in st), "adopted": sum(not w.get("helper") for w in state["ways"].values()), "helped": sum(bool(w.get("helper")) for w in state["ways"].values()), "machine_hours": round(sum(d.get("minutes", 0) for d in state["days"]) / 60, 1)}}


def main():
    p = argparse.ArgumentParser()
    s = p.add_subparsers(dest="cmd", required=True)
    q = s.add_parser("plan")
    q.add_argument("--out", required=True)
    q.add_argument("--day")
    q.add_argument("--practice", type=int, default=0)
    q.add_argument("--trials", type=int, default=0)
    q.add_argument("--exam", default="", help="first, helper, now, two of them with a + between, or auto")
    q.add_argument("--teach", type=int, default=0)
    q.add_argument("--shards", type=int, default=6)
    q.add_argument("--only", default="")
    q.add_argument("--once", action="store_true")
    q = s.add_parser("work")
    q.add_argument("--dir", required=True)
    q.add_argument("--shard", type=int, required=True)
    q.add_argument("--minutes", type=float, default=50)
    q.add_argument("--out", required=True)
    q = s.add_parser("keep")
    q.add_argument("--dir", required=True)
    q.add_argument("--dry", action="store_true")
    a = p.parse_args()
    {"plan": cmd_plan, "work": cmd_work, "keep": cmd_keep}[a.cmd](a)


if __name__ == "__main__":
    main()
