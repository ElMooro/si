"""Lessons for training his own AI again (Khalid, Dec 28: "Yes start with $45 teaching mine again in coding ... teach mine how to self evolve and
self improve on its own non stop"). A lesson is a problem from the practice shelf and an answer that was RUN and passed. The rented model
(rent.py) writes answers; only what passes behind the wall is kept. Trial and exam problems can never get in: take() refuses them.

  plan   (AWS)               picks practice problems without a lesson, one file per machine
  ready  (no key, walled)    makes the problems that have to be made
  ask    (AWS + rented key)  asks the teacher; runs no code of any model; stops at the money limit in rent.py
  check  (no key, walled)    runs every answer
  keep   (AWS)               stores the lessons, private: code-ai/lessons.json.gz

What goes to the rented model: public practice problems (MBPP in many languages, APPS) and problems made by our own code. No notes, no data of his."""
import argparse
import concurrent.futures as cf
import glob
import json
import os
import sys
import time
from datetime import datetime, timezone

import rent as R
import tasks as T

BOOK = "code-ai/lessons.json.gz"                                              # {"rows": {id: {kind, ask, answer, by, day}}, "miss": {id: {n, answer, said}}}
TRIES = 3                                                                     # a problem the teacher failed three times is left alone


def ask_turns(t, miss=None):
    import model as M
    q = [("system", M.SYSTEM), ("user", T.ask_of(t))]
    if miss and miss.get("answer"):
        q += [("assistant", miss["answer"]), ("user", "That was run and it failed:\n%s\n\nGive the whole corrected answer in the same form." % miss["said"][:900])]
    return q


def practice(D):
    """every problem that may be learned from, mixed"""
    out = [t for k in T.KINDS for t in D["practice"][k]]
    assert all(t["shelf"] == "practice" for t in out)
    return sorted(out, key=lambda t: T.h("lesson", t["id"]))


def fresh():
    return {"rows": {}, "miss": {}}


def more(D, book, n):
    """When the shelf runs low: other bugs, other questions and other made-up worlds from what it knows (tasks.py)."""
    out, each = [], max(1, n // 8)
    for k in ("debug", "tests", "read", "sql", "data", "shell", "web", "justhodl"):
        out += T.variations(k, D["practice"][k], each, {**book["rows"], **{i: 1 for i, m in book["miss"].items() if m["n"] >= TRIES}}, ())
    assert all(t["shelf"] == "practice" for t in out)
    return out[:n]


def own(book, lib, D, tasks=()):
    """What his AI (or its free helper) solved itself, checked by running it, is a lesson too: this goes on when the rented teacher's money is gone."""
    ok, n = {t["id"]: t["kind"] for k in T.KINDS for t in D["practice"][k]}, 0
    ok.update({t["id"]: t["kind"] for t in tasks if t["shelf"] == "practice"})
    for s in lib["solved"]:
        i = s["id"]
        if i in book["rows"] or not s.get("ask") or not s.get("answer") or max(len(s["ask"]), len(s["answer"])) >= 3990 or ok.get(i.split("~")[0]) != s["kind"]:
            continue
        book["rows"][i] = {"kind": s["kind"], "ask": s["ask"], "answer": s["answer"].strip(), "by": s.get("by") or "self", "day": s.get("day", "")}
        book["miss"].pop(i, None)
        n += 1
    return n


def cmd_plan(a):
    import daily as N
    import invent as V
    D = T.shelves(os.environ["CODE_AI_DATA"], T.LANGS, (N.get(N.HARD, {"tasks": []}) or {}).get("tasks", []))
    book, made = N.get(BOOK, None) or fresh(), (N.get(V.SHELF, None) or {"tasks": []})["tasks"]
    n = own(book, N.get(N.LIB, {"solved": []}), D, made)
    if n:
        N.put(BOOK, book)
    print("lessons from its own right answers", n)
    todo = [t for t in [*made, *practice(D)] if t["id"] not in book["rows"] and book["miss"].get(t["id"], {}).get("n", 0) < TRIES][: a.n]
    if len(todo) < a.n:
        todo += more(D, book, (a.n - len(todo)) // 2)
    seen = (N.get(N.STATE, None) or {}).get("seen", {})
    right = {k: [sum(bool(x.get("ok")) for x in seen.values() if x.get("kind") == k), sum(x.get("kind") == k for x in seen.values())] for k in [*T.LANGS, "hard"]}
    R.save(a.dir + "/invent.json.gz", {"day": datetime.now(timezone.utc).date().isoformat(), "n": a.invent, "kinds": sorted(right, key=lambda k: (right[k][0] + 1) / (right[k][1] + 2)),
                                       "keep_off": [T.ask_of(t) if "ask" in t or "stub" in t else t["row"].get("description") or t["row"]["prompt"] for s in ("trial", "exam") for k in T.KINDS for t in D[s][k]]})
    for i in range(a.shards):
        R.save("%s/part-%d.json.gz" % (a.dir, i), [{"task": t, "miss": book["miss"].get(t["id"])} for t in todo[i:: a.shards]])
    print("practice problems", len(practice(D)), "with a lesson", len(book["rows"]), "asked now", len(todo))


def cmd_ready(a):
    import daily as N
    import judge as J
    P = R.load("%s/part-%d.json.gz" % (a.dir, a.part))
    run = lambda c: J.run_program("python", c, 8)[:2]                        # noqa: E731
    can = set(J.ready())
    with cf.ThreadPoolExecutor(4) as pool:
        ready = list(pool.map(lambda x: N.ready_task(x["task"], run), P))
    out = [{"task": t, "miss": x["miss"]} for x, t in zip(P, ready) if t and (t["kind"] not in T.LANGS or t["lang"] in can)]
    R.save("%s/ready-%d.json.gz" % (a.out, a.part), out)
    print("ready", len(out), "of", len(P))


def cmd_ask(a):
    files = sorted(glob.glob(a.dir + "/ready-*.json.gz"))
    P = {f: R.load(f) for f in files}
    jobs = [("lesson/" + x["task"]["id"], ask_turns(x["task"], x["miss"])) for f in files for x in P[f]]
    if a.pretend:
        purse, send = R.Purse(lambda: None, lambda d: None), lambda doc: (200, {"choices": [{"message": {"content": "```python\nprint(1)\n```"}}], "usage": {"cost": .0001}})
    else:
        import boto3
        import daily as N
        key = boto3.client("ssm", region_name="us-east-1").get_parameter(Name=R.KEY, WithDecryption=True)["Parameter"]["Value"].strip()
        purse, send = R.ledger(N), lambda doc: R.post(key, doc, 600)
    import invent as V
    W = R.load(a.plan + "/invent.json.gz") if os.path.exists(a.plan + "/invent.json.gz") else {"n": 0, "kinds": [], "day": ""}
    new = V.wants(W["kinds"], W["n"], W["day"]) if W["n"] else []
    jobs += [("invent/" + i, V.turns(k, about, level)) for i, k, about, level in new]
    was, t0 = purse.spent("lessons"), time.time()
    got, why = R.flow(purse, send, jobs, "lessons", a.minutes)
    fresh_ones = [t for t in (V.parts(got.get("invent/" + i), i, k) for i, k, _, _ in new) if t]
    for n in range(len(files)):
        R.save("%s/invented-%d.json.gz" % (a.out, n), fresh_ones[n:: len(files)])
    for f in files:
        for x in P[f]:
            x["answer"] = got.get("lesson/" + x["task"]["id"])
        R.save("%s/%s" % (a.out, os.path.basename(f).replace("ready", "asked")), [x for x in P[f] if x["answer"] is not None])
    print("asked", len(jobs), "answers", len(got), "empty", sum(not v.strip() for v in got.values()), "minutes", round((time.time() - t0) / 60, 1), "spent $%.4f, in all $%.4f of $%.2f" % (purse.spent("lessons") - was, purse.spent("lessons"), purse.limit("lessons")), why)


def cmd_check(a):
    import judge as J
    P, t0, out = R.load("%s/asked-%d.json.gz" % (a.dir, a.part)), time.time(), []

    def look(x):
        if time.time() - t0 > a.minutes * 60:
            return None
        return J.judge(x["task"], x["answer"]) if x["answer"].strip() else {"ok": False, "said": "no answer"}
    with cf.ThreadPoolExecutor(3) as pool:
        for x, v in zip(P, pool.map(look, P)):
            if v:
                out.append({"id": x["task"]["id"], "kind": x["task"]["kind"], "shelf": x["task"]["shelf"], "ask": T.ask_of(x["task"]), "answer": x["answer"], "ok": bool(v["ok"]), "said": str(v["said"])[:1200], "again": bool(x["miss"])})
    R.save("%s/checked-%d.json.gz" % (a.out, a.part), out)
    import invent as V
    F = R.load("%s/invented-%d.json.gz" % (a.dir, a.part)) if os.path.exists("%s/invented-%d.json.gz" % (a.dir, a.part)) else []
    off = [V.grams(x) for x in R.load(a.plan + "/invent.json.gz")["keep_off"]] if F else []
    with cf.ThreadPoolExecutor(3) as pool:
        good = [t for t in pool.map(lambda t: None if V.close(t, off) else V.settle(t, lambda lang, code, i: J.run_program(lang, code, 8, stdin=i)), F) if t]
    R.save("%s/made-%d.json.gz" % (a.out, a.part), good)
    print("made-up problems", len(F), "good", len(good))
    print("checked", len(out), "right", sum(x["ok"] for x in out), "minutes", round((time.time() - t0) / 60, 1))


def take(book, rows, day, by="teacher"):
    """Puts what was checked into the book."""
    for x in rows:
        if x["shelf"] != "practice":
            raise SystemExit("a trial or exam problem among the lessons")
        if x["ok"]:
            book["rows"][x["id"]] = {"kind": x["kind"], "ask": x["ask"], "answer": x["answer"].strip(), "by": by, "day": day}
            book["miss"].pop(x["id"], None)
        elif x["id"] not in book["rows"]:
            m = book["miss"].setdefault(x["id"], {"n": 0})
            m.update(n=m["n"] + 1, answer=x["answer"][:6000], said=x["said"])
    return book


def cmd_keep(a):
    import daily as N
    rows = [x for f in sorted(glob.glob(a.dir + "/checked-*.json.gz")) for x in R.load(f)]
    book = take(N.get(BOOK, None) or fresh(), rows, datetime.now(timezone.utc).date().isoformat())
    N.put(BOOK, book)
    import invent as V
    made = [t for f in sorted(glob.glob(a.dir + "/made-*.json.gz")) for t in R.load(f)]
    shelf = N.get(V.SHELF, None) or {"tasks": []}
    have = {t["id"] for t in shelf["tasks"]}
    shelf["tasks"] = [t for t in shelf["tasks"] if t["id"] in book["rows"] or book["miss"].get(t["id"], {}).get("n", 0) < TRIES] + [t for t in made if t["id"] not in have and t["shelf"] == "practice"]
    for t in shelf["tasks"]:
        t["sure"] = t["id"] in book["rows"]
    if made or any(x["id"].startswith("new/") for x in rows):
        N.put(V.SHELF, shelf)
    kinds = {k: [sum(x["ok"] for x in rows if x["kind"] == k), sum(x["kind"] == k for x in rows)] for k in T.KINDS}
    print(json.dumps({"new_problems": len(made), "made_up": len(shelf["tasks"]), "checked": len(rows), "right": sum(x["ok"] for x in rows), "second_try": [sum(x["ok"] for x in rows if x["again"]), sum(x["again"] for x in rows)], "kinds": kinds, "lessons": len(book["rows"]), "still_missing": len(book["miss"]),
                      "characters": sum(len(x["ask"]) + len(x["answer"]) for x in book["rows"].values())}))


def main():
    p = argparse.ArgumentParser()
    p.add_argument("cmd", choices=["plan", "ready", "ask", "check", "keep"])
    p.add_argument("--dir", default="/tmp/lessons")
    p.add_argument("--out", default="/tmp/lessons-out")
    p.add_argument("--n", type=int, default=400)
    p.add_argument("--shards", type=int, default=2)
    p.add_argument("--part", type=int, default=0)
    p.add_argument("--minutes", type=float, default=80)
    p.add_argument("--plan", default="/tmp/lessons-plan")
    p.add_argument("--invent", type=int, default=0)
    p.add_argument("--pretend", action="store_true")
    a = p.parse_args()
    globals()["cmd_" + a.cmd](a)


if __name__ == "__main__":
    sys.exit(main())
