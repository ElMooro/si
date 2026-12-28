"""The desk between the coding AI's record and his computers (Khalid, 2026-12-27: "24 hours a day non stop", "just have it run hard i have
a few laptops"). His computers only WRITE answers; they are run and checked here, a few times a day, in the same three parts as a night:
  pull   (keys, runs nothing): fetches the answers his computers left, picks what to work on next
  check  (no keys, no network for the code): runs the answers, prepares questions that need a program run first
  push   (keys, runs nothing): adds up what came of it and leaves the next problems for his computers
One problem's way: a first answer; when it fails, up to two repairs with what the machine said; then three fresh tries at once; when one of
the repairs worked, the rule behind it in one sentence. Ways of using what it learned are tried on trial problems, never on the exam."""
import argparse
import concurrent.futures as cf
import gzip
import json
import os
import time
import urllib.error
import urllib.request

import daily as N
import invent as V
import memory as K
import model as M
import tasks as T
import web as W

DESK, URL = "code-ai/desk.json.gz", "https://justhodl-data-proxy.raafouis.workers.dev/owner-api/ai-practice"
LEAST, MOST_OPEN, OLD_DAYS, FRESH = 500, 2400, 5, 3
READS, READS_DAY = 12, 40                                                      # passages it reads per round and per day
STYLE = M.MODELS[M.OWN][5]
FIRST = {"lesson": 0, "again": 1, "fresh": 2, "read": 3, "trial": 4, "try": 5}    # what his computers do first


def empty():
    return {"n": 0, "open": {}, "tasks": {}, "chains": {}, "trials": {}, "log": [], "auto": False, "pcs": {}}


def service(method, body=None, q=""):
    import boto3
    import jh_pass
    tok = boto3.client("ssm", region_name="us-east-1").get_parameter(Name="/justhodl/api-admin/token", WithDecryption=True)["Parameter"]["Value"]
    r = urllib.request.Request(URL + q, method=method, data=json.dumps(body, separators=(",", ":")).encode() if body is not None else None,
                               headers={"X-JH-Service-Token": tok, "Content-Type": "application/json", "User-Agent": "justhodl-code-ai", **jh_pass.headers(URL)})
    for i in range(4):
        try:
            with urllib.request.urlopen(r, timeout=120) as x:
                return json.loads(x.read())
        except urllib.error.HTTPError as e:
            print("desk says", e.code, e.read()[:200])
            if e.code < 500 or i == 3:
                raise
        time.sleep(5 * (i + 1))


# ------------------------------------------------------------------ pull
def matched(desk, deliveries, sha):
    """{unit: text} for the open units, the first answer to each; answers of another model file are left out."""
    got, tokens, ms, by, tested = {}, 0, 0, {}, 0
    for d in sorted(deliveries, key=lambda d: d.get("at", 0)):
        if d.get("sha256") != sha:
            continue
        for a in d.get("answers", []):
            if a.get("u") in desk["open"] and a["u"] not in got:
                got[a["u"]] = str(a.get("text", ""))
                tokens, ms = tokens + int(a.get("tokens") or 0), ms + int(a.get("ms") or 0)
                by[d.get("name") or "A computer"] = by.get(d.get("name") or "A computer", 0) + 1
                tested += str(d.get("pc", "")).startswith("ffffffff")           # our own test computer: never counted as one of his
    return got, {"tokens": tokens, "ms": ms, "by": by, "tested": tested}


def room(desk, answered, now):
    """How many problems his computers should have waiting: two days at the speed they showed, within limits."""
    day = sum(n for t, n in desk["log"] if now - t < 86400) + answered
    return max(LEAST, min(MOST_OPEN, 2 * day)) - (len(desk["open"]) - answered)


def choose(state, lib, desk, D, day, n):
    """The next problems: about two thirds practice, more of it where it is weak, and one third trials of what it learned."""
    out, kinds = [], [k for k in T.KINDS if D["practice"][k]]
    if n <= 0:
        return out
    busy = {c for c in desk["chains"]} | {c for c in desk["trials"]}
    known = {s["id"] for s in lib["solved"] if s.get("by") == "september"}
    ways = {k: K.open_arms(state, lib, k) for k in kinds}
    live = [k for k in kinds if ways[k]]
    each = max(1, n // 3 // max(1, len(live))) if live else 0
    for k in live:
        for t, arms, plain in K.trial_problems(state, k, D["trial"][k], ways[k], busy, each):
            out.append({"do": "trial", "task": t, "arms": arms, "plain": plain})
    left = n - sum(len(x["arms"]) + x["plain"] for x in out)
    sh = N.shares(state, kinds, max(1, left))
    for k in kinds:
        back, new = N.due(k, [t for t in D["practice"][k] if t["id"] not in busy], state["seen"], day, known)
        take = back[: max(1, sh[k] // 3)]
        mine = take + new[: sh[k] - len(take)]
        if len(mine) < sh[k]:                                                 # everything of this kind was practised: it makes itself new variations
            mine += T.variations(k, D["practice"][k], sh[k] - len(mine), state["seen"], busy)
        out += [{"do": "try", "task": t} for t in mine]
    return out[: n + 60]


def cmd_pull(a):
    state, lib, desk = N.get(N.STATE, None) or N.fresh_state(), N.get(N.LIB, {"solved": [], "lessons": []}), N.get(DESK, None) or empty()
    box, now = service("GET", q="?answers=1"), time.time()
    got, stats = matched(desk, box["answers"], M.MODELS[M.OWN][3])
    need, day = room(desk, len(got), now), N.learn_day()
    print("answers", len(got), "open", len(desk["open"]), "room", need, "computers", [(bool(c.get("on")), c.get("stage"), c.get("why"), c.get("today"), c.get("speed"), str(c.get("app")), round((now * 1000 - (c.get("seen") or 0)) / 60000), "memory", c.get("gb"), "card", c.get("cardGb")) for c in box["computers"]])   # the last is minutes since it was heard; this log is public: no names
    print("packet", {k: v for k, v in service("GET").items() if k != "computers"})
    go = bool(got) or need > 60 or any(c.get("on") for c in box["computers"]) or [bool(c.get("on")) for c in box["computers"]] != [bool(c.get("on")) for c in desk["pcs"] or []] or a.auto is not None and bool(a.auto) != desk["auto"] or any(c.get("on") for c in desk["pcs"] or [])
    os.makedirs(a.out, exist_ok=True)
    if go:
        D = T.shelves(os.environ["CODE_AI_DATA"], T.LANGS, (N.get(N.HARD, {"tasks": []}) or {}).get("tasks", []) + V.sure(N))
        new = choose(state, lib, desk, D, day, need)
        web = state.get("web") or {}
        left = READS_DAY - sum(x["day"] == day for x in web.get("log", []))
        weak = sorted({x[0] for x in W.SOURCES}, key=lambda k: (sum(x["kind"] == k for x in lib.get("web", [])) >= 24, -N.shares(state, T.KINDS, 1000)[k]))
        json.dump({"web": {"read": web.get("read", []), "versions": web.get("versions", {}), "kinds": weak, "n": max(0, min(READS, left))}, "day": day, "judge": [{"u": u, "do": desk["open"][u]["do"], "task": desk["tasks"][desk["open"][u]["id"]], "text": x} for u, x in got.items() if desk["open"][u]["do"] in ("try", "again", "fresh", "trial")],
                   "words": {u: x for u, x in got.items() if desk["open"][u]["do"] in ("lesson", "read")}, "new": new, "stats": stats, "taken": [d["key"] for d in box["answers"]], "computers": box["computers"], "at": now},
                  gzip.open(a.out + "/desk-in.json.gz", "wt"))
    if os.environ.get("GITHUB_OUTPUT"):
        open(os.environ["GITHUB_OUTPUT"], "a").write("go=%s\n" % str(go).lower())


# ------------------------------------------------------------------ check
def cmd_check(a):
    import judge as J
    P = json.load(gzip.open(a.dir + "/desk-in.json.gz", "rt"))
    can, run, end = set(J.ready()), lambda c: J.run_program("python", c, 8)[:2], time.time() + a.minutes * 60

    def one(x):
        t = x["task"]
        if time.time() > end or t.get("lang") in T.LANGS and t["lang"] not in can:
            return x["u"], None                                               # not looked at: it stays open and is checked next time
        v = J.judge(t, x["text"]) if x["text"].strip() else {"ok": False, "said": "no answer"}
        return x["u"], {"ok": bool(v["ok"]), "said": (v["said"] or "")[:900], **({"shown": N.shown(J, t, x["text"])} if v["ok"] else {})}

    def make(x):
        try:
            return dict(x, task=N.ready_task(x["task"], run))
        except Exception as e:  # noqa: BLE001 - a row that can't be made into a problem is passed over
            print("passed over", x["task"]["id"], type(e).__name__)
            return dict(x, task=None)

    t0 = time.time()
    with cf.ThreadPoolExecutor(3) as pool:
        said = dict(pool.map(one, P["judge"]))
        new = list(pool.map(make, P["new"]))
    try:
        read = W.pick(P["web"], P["web"]["kinds"], P["web"]["n"], day=P["day"]) if P["web"]["n"] else {}
    except Exception as e:  # noqa: BLE001 - no reading today is no reason to lose the answers
        print("no reading", type(e).__name__, e)
        read = {}
    print("passages to read", [(x["kind"], x["title"]) for x in read.get("passages", [])])
    os.makedirs(a.out, exist_ok=True)
    json.dump({"web": read, "said": said, "new": [x for x in new if x["task"]], "no": [x["task"]["id"] for x, y in zip(P["new"], new) if not y["task"]]}, gzip.open(a.out + "/desk-out.json.gz", "wt"))
    print("checked", sum(v is not None for v in said.values()), "right", sum(bool(v and v["ok"]) for v in said.values()), "in", round(time.time() - t0), "s; new questions", len(new))


# ------------------------------------------------------------------ push
def unit(desk, do, task_id, kind, turns, most, day, temp=0.0, seed=1, **k):
    desk["n"] += 1
    u = "k%d" % desk["n"]
    desk["open"][u] = dict({"do": do, "id": task_id, "kind": kind, "turns": turns, "most": most, "temp": temp, "seed": seed, "day": day}, **k)
    return u


def asks(t):
    return T.ask_of(t), N.MOST.get(t["kind"], 700)


def begin(state, lib, desk, x, day):
    t = x["task"]
    ask, most = asks(t)
    desk["tasks"][t["id"]] = t
    if x["do"] == "try":
        turns = K.turns(M.SYSTEM, ask, t, N.student_way(state, t["kind"]), lib)
        desk["chains"][t["id"]] = {"step": 0, "said": "", "left": 0, "base": turns}
        unit(desk, "try", t["id"], t["kind"], turns, most, day)
    else:
        desk["trials"][t["id"]] = {"kind": t["kind"], "need": ([] if not x["plain"] else ["plain"]) + x["arms"], "got": {}}
        for i in desk["trials"][t["id"]]["need"]:
            unit(desk, "trial", t["id"], t["kind"], K.turns(M.SYSTEM, ask, t, K.PLAIN if i == "plain" else K.arm(i, state["trials"].get(t["kind"])), lib), most, day, arm=i)


def settle(desk, said, words, day):
    """What came of the checked answers -> rows for the record (daily.keep); the next step of each problem goes back on the desk."""
    rows = []

    def close(i, ok, tries, answer="", why=""):
        t, c = desk["tasks"][i], desk["chains"].pop(i)
        rows.append({"do": "practice", "id": i, "kind": t["kind"], "ok": ok, "tries": tries, "words": t["words"], "ask": T.ask_of(t), "answer": answer, "said": why})
        for u in [u for u, x in desk["open"].items() if x["id"] == i and x["do"] in ("again", "fresh")]:
            del desk["open"][u]                                               # another try is no longer needed
        return c

    for u, v in said.items():
        x = desk["open"].get(u)
        if not x or v is None:
            continue
        del desk["open"][u]
        i, kind = x["id"], x["kind"]
        if x["do"] == "trial":
            tr = desk["trials"].get(i)
            if tr:
                tr["got"][x["arm"]] = v["ok"]
                if all(q in tr["got"] for q in tr["need"]):
                    del desk["trials"][i]
                    rows.append({"do": "trial", "id": i, "kind": kind, "ways": {q: ok for q, ok in tr["got"].items() if q != "plain"}, **({"plain": tr["got"]["plain"]} if "plain" in tr["got"] else {})})
            continue
        c = desk["chains"].get(i)
        if not c:
            continue
        if v["ok"]:
            step = c["step"]
            close(i, True, step + 1 if x["do"] != "fresh" else 4, v.get("shown", ""), c["said"])
            if step and x["do"] == "again":
                unit(desk, "lesson", i, kind, x["turns"] + [["assistant", v.get("shown", "")[:4000]], ["user", N.lesson_ask(c["said"], kind)]], 60, day)
            continue
        if x["do"] == "fresh":
            c["left"] -= 1
            if c["left"] <= 0:
                close(i, False, 3, why=c["said"])
            continue
        c["said"], c["step"] = v["said"], c["step"] + 1
        if kind == "read":                                                    # the answer would be given away by the error
            close(i, False, 1, why=v["said"])
        elif c["step"] < N.TRIES:
            unit(desk, "again", i, kind, x["turns"] + [["assistant", words.get(u, "")[:4000]], ["user", N.repair_ask(v["said"])]], x["most"], day)
        else:
            c["left"] = FRESH
            for s in range(FRESH):
                unit(desk, "fresh", i, kind, c["base"], x["most"], day, temp=0.8, seed=100 + s)
    return rows


def reading(state, desk, got, day):
    """Passages to read go on the desk like problems do; what was read and which versions are out is remembered."""
    web = state.setdefault("web", {})
    web["versions"] = {**web.get("versions", {}), **got.get("versions", {})}
    web["news"] = (web.get("news", []) + got.get("news", []))[-60:]
    for p in got.get("passages", []):
        web["read"] = (web.get("read", []) + [p["key"]])[-6000:]
        web["log"] = (web.get("log", []) + [{"day": day, "kind": p["kind"], "source": p["source"], "title": p["title"], "url": p["url"]}])[-400:]
        unit(desk, "read", "web/" + p["key"], p["kind"], W.turns(p, T.NAMES[p["kind"]]), 220, day, source=p["source"], url=p["url"], licence=p["licence"])


def tidy_up(desk, day, D=N.date):
    """Problems nobody answered for days go back on the pile; tasks no open problem needs are let go."""
    old = (D.fromisoformat(day) - N.timedelta(days=OLD_DAYS)).isoformat()
    for u in [u for u, x in desk["open"].items() if x["day"] < old]:
        x = desk["open"].pop(u)
        for q in ("chains", "trials"):
            desk[q].pop(x["id"], None)
    live = {x["id"] for x in desk["open"].values()}
    for q in ("chains", "trials", "tasks"):
        for i in [i for i in desk[q] if i not in live]:
            del desk[q][i]
    for u in [u for u, x in desk["open"].items() if x["do"] in ("try", "again", "fresh") and x["id"] not in desk["chains"] or x["do"] == "trial" and x["id"] not in desk["trials"]]:
        del desk["open"][u]


def version():
    """The newest version of itself that won its comparison (loop.py), with an address that opens for two days; None = the model as it is."""
    c = (N.get("code-ai/loop.json.gz", None) or {}).get("current")
    return c and {"name": c["name"], "sha256": c["sha256"], "size": c["bytes"], "url": N.s3().generate_presigned_url("get_object", Params={"Bucket": N.PRIVATE, "Key": c["key"]}, ExpiresIn=2 * 86400)}


def packet(desk, day, ver=None):
    rows = sorted(desk["open"].items(), key=lambda x: (FIRST[x[1]["do"]], int(x[0][1:])))
    return {"id": "%s-%d" % (day, desk["n"]), "auto": desk["auto"], "version": ver, "units": [{"u": u, "kind": x["kind"], "what": x["do"], "prompt": M.render(STYLE, x["turns"]), "most": x["most"], **({"temp": x["temp"], "seed": x["seed"]} if x["temp"] else {})} for u, x in rows]}


def cmd_push(a):
    state, lib, desk = N.get(N.STATE, None) or N.fresh_state(), N.get(N.LIB, {"solved": [], "lessons": []}), N.get(DESK, None) or empty()
    P, R = json.load(gzip.open(a.dir + "/desk-in.json.gz", "rt")), json.load(gzip.open(a.dir + "/desk-out.json.gz", "rt"))
    day, text = P["day"], {x["u"]: x["text"] for x in P["judge"]}
    said = {u: v for u, v in R["said"].items() if u in text}
    rows = settle(desk, said, text, day)
    for u, x in P["words"].items():
        o = desk["open"].pop(u, None)
        if o and o["do"] == "read":
            rows += [{"do": "web", "id": o["id"], "kind": o["kind"], "text": q, "source": o["source"], "url": o["url"], "licence": o["licence"]} for q in W.rules(x, K.tidy)]
        if o and o["do"] == "lesson" and K.tidy(x):
            rows.append({"do": "lesson", "id": o["id"], "kind": o["kind"], "lesson": K.tidy(x)})
    done = sum(v is not None for v in said.values()) + len(P["words"])
    if done:
        N.keep(state, lib, [{"day": day, "who": "own", "model": M.OWN, "sha256": M.MODELS[M.OWN][3], "minutes": 0, "rows": rows, "desk": dict(P["stats"], answers=done, right=sum(bool(v and v["ok"]) for v in said.values()))}])
        desk["log"].append([round(P["at"]), max(0, done - P["stats"].get("tested", 0))])
    desk["log"] = [x for x in desk["log"] if P["at"] - x[0] < 8 * 86400 and x[0] > 1798396500]   # what came before that moment were our own test's
    if a.auto is not None:
        desk["auto"] = bool(a.auto)
    desk["pcs"] = P["computers"]
    state["desk"] = {"open": len(desk["open"]), "computers": [{q: c.get(q) for q in ("name", "seen", "on", "speed", "today", "total", "cores", "gb", "card", "cardGb")} for c in P["computers"]], "day": sum(n for t, n in desk["log"] if P["at"] - t < 86400)}
    for i in R["no"]:
        state["seen"].setdefault(i, {"kind": i.split("/")[1] if "/" in i else "", "ok": False, "first": False, "day": day, "times": 9}) if i.count("/") == 2 else None
    for x in R["new"]:
        if x["task"]["id"] not in desk["chains"] and x["task"]["id"] not in desk["trials"]:
            begin(state, lib, desk, x, day)
    reading(state, desk, R.get("web") or {}, day)
    tidy_up(desk, day)
    left = {u for u, v in R["said"].items() if v is None and u in desk["open"]}           # not looked at this time: the paper they came on stays in the box
    pk = packet(desk, day, version())
    print("rows", len(rows), "open", len(pk["units"]), "size", len(json.dumps(pk)), "unchecked", len(left))
    if a.dry:
        return
    N.put(N.LIB, lib)
    N.put(DESK, desk)
    N.put(N.STATE, state)
    if state["days"]:
        N.put(N.PUBLIC, N.public(state, lib), N.LIVE)
    service("PUT", {"packet": pk})
    if not left:
        service("PUT", {"taken": P["taken"]})


def main():
    p = argparse.ArgumentParser()
    s = p.add_subparsers(dest="cmd", required=True)
    q = s.add_parser("pull")
    q.add_argument("--out", required=True)
    q.add_argument("--auto", type=int)
    q = s.add_parser("check")
    q.add_argument("--dir", required=True)
    q.add_argument("--out", required=True)
    q.add_argument("--minutes", type=float, default=60)
    q = s.add_parser("push")
    q.add_argument("--dir", required=True)
    q.add_argument("--auto", type=int)
    q.add_argument("--dry", action="store_true")
    a = p.parse_args()
    {"pull": cmd_pull, "check": cmd_check, "push": cmd_push}[a.cmd](a)


if __name__ == "__main__":
    main()
