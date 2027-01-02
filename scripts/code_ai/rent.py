"""A stronger open model, rented by use at OpenRouter (Khalid, 2026-12-28 18:36 UTC: "Send me the steps"; he opens the account, pays in $10 once
and saves the key in AWS as /justhodl/openrouter/api-key). First a test: the same exam as his own model sat, and whole programs (build.py).
  plan   (keys of AWS, runs nothing): writes the test's paper
  ready  (no key, behind the wall): makes the exam problems that have to be made
  ask    (the key, runs nothing a model wrote): sends the questions, keeps the answers and what each one cost
  run    (no key, behind the wall): runs the answers; what failed goes into the next round's questions
  report (keys of AWS): keeps the result and prints the counts
WHAT IT MAY SPEND. Before a batch of calls goes out, the most it could cost (every token allowed, at the highest price allowed) is written into
the ledger as spent; afterwards it is replaced by what OpenRouter says it cost. A batch that could pass a limit is not sent. So a machine that
stops halfway leaves the ledger too high, never too low. Limits: TEST for the test; after it nothing at all until he names a monthly ceiling.
WHAT IT MAY SEND. Only texts from this folder and the public exams, and only to hosts that promise not to keep or train on them
(data_collection: deny). Never a note, a figure of a data provider, a key, or anything about him. The key is read in memory, sent to one
address, and appears in no message, file or error."""
import argparse
import concurrent.futures as cf
import gzip
import json
import os
import sys
import time
import urllib.error
import urllib.request
from datetime import datetime, timezone

import build as B
import tasks as T

URL = "https://openrouter.ai/api/v1/chat/completions"
KEY = "/justhodl/openrouter/api-key"
MODEL = "deepseek/deepseek-v4.1-flash-1214"                                   # MIT licence, open weights; read 2026-12-28: Terminal-Bench 4.1 about 54 of 100, twice the September version
PRICE = {"prompt": .15, "completion": .60}                                    # dollars a million tokens, the highest a host may ask
TEST = {"exam": .50, "programs": .50}                                         # dollars: together the $1 he was told
LESSONS = {"lessons": 10.00}                                                 # his yes of Dec 28, 21:52 UTC ("Yes start with $45 teaching mine again in coding"): of that, $10 for the rented teacher. Once, not every month
POTS = {**TEST, **LESSONS}                                                    # each is spent once and never fills up again
MOST = {"lessons": 12000, "exam": 8000, "programs": 80000}                                      # tokens an answer may have, its thinking included (32,000 cut half of the first programs off while it was still thinking, Dec 28)
EFFORT = {"lessons": "medium", "exam": "medium", "programs": "medium"}
HEAT = {"lessons": {"temperature": 1.0, "top_p": .95}, "exam": {"temperature": 0}, "programs": {"temperature": 1.0, "top_p": .95}}   # the maker's own setting: at 0 it went round in circles on long work (Dec 28)
LOOPS = ["Ionstream"]                                                        # this host cut 22 of 24 programs off inside the thinking, the others 8 of 18: not asked again
AT_ONCE = {"lessons": 64, "exam": 16, "programs": 12}
LEDGER, RESULT = "code-ai/rent-ledger.json.gz", "code-ai/rent.json.gz"


class Stop(Exception):
    """nothing more may be sent; the reason is safe to print"""


def month(now=None):
    return (now or datetime.now(timezone.utc)).strftime("%Y-%m")


def worst(turns, most):
    """the most a call can cost: a token has at least two bytes in what is sent here, counted generously"""
    return (sum(len(t.encode()) for _, t in turns) / 2 + 300) * PRICE["prompt"] / 1e6 + most * PRICE["completion"] / 1e6


class Purse:
    """The ledger. load/save: where it is kept (S3, or a list in the tests)."""

    def __init__(self, load, save):
        self.d, self.save = load() or {"calls": [], "held": {}, "ceiling": 0}, save

    def spent(self, what):
        rows = [c for c in self.d["calls"] if c["for"] == what] if what in POTS else [c for c in self.d["calls"] if c["for"] not in POTS and c["at"][:7] == month()]
        return sum(c["usd"] for c in rows) + self.d["held"].get(what, 0)

    def limit(self, what):
        return POTS[what] if what in POTS else self.d["ceiling"]              # later work: his monthly ceiling, and that is 0 until he names one

    def fits(self, what, costs):
        """how many of the next calls can go out together"""
        room, n = self.limit(what) - self.spent(what), 0
        for c in costs:
            if c > room + 1e-12:
                break
            room, n = room - c, n + 1
        return n

    def hold(self, what, usd):
        self.d["held"][what] = self.d["held"].get(what, 0) + usd
        self.save(self.d)

    def settle(self, what, usd, calls):
        self.d["held"][what] = max(0, self.d["held"].get(what, 0) - usd)
        if self.d["held"][what] < 1e-9:
            self.d["held"].pop(what)
        self.d["calls"] += calls
        self.save(self.d)


def body(turns, what):
    return {"model": MODEL, "messages": [{"role": r, "content": t} for r, t in turns], "max_tokens": MOST[what], "reasoning": {"effort": EFFORT[what]}, **HEAT[what], "seed": 1,
            "provider": {"data_collection": "deny", "max_price": PRICE, "quantizations": ["fp8", "mxfp8", "fp16", "bf16", "fp32", "unknown"], "sort": "price", "ignore": LOOPS}}


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *a):
        return None


def post(key, doc, seconds=1500):
    """-> (status, answer or None). No error of this function carries the key."""
    req = urllib.request.Request(URL, data=json.dumps(doc).encode(), method="POST", headers={"Authorization": "Bearer " + key, "Content-Type": "application/json", "User-Agent": "code-ai"})
    try:
        with urllib.request.build_opener(NoRedirect).open(req, timeout=seconds) as r:
            return r.status, json.loads(r.read())
    except urllib.error.HTTPError as e:
        return e.code, None
    except Exception:  # noqa: BLE001 - cut off, or no answer: it may have been charged
        return 0, None


def one(send, turns, what):
    """One question. -> (text, what is known about it, dollars). An answer whose cost is unknown counts as the dearest it can be."""
    top, t0 = worst(turns, MOST[what]), time.time()
    status, d = send(body(turns, what))
    info = {"at": datetime.now(timezone.utc).isoformat(timespec="seconds"), "for": what, "model": MODEL, "status": status, "secs": round(time.time() - t0, 1)}
    if status == 0:
        return None, dict(info, usd=top, guess=True)
    if d is None or status != 200:
        return None, dict(info, usd=0.0)
    u, c = d.get("usage") or {}, (d.get("choices") or [{}])[0]
    usd = u.get("cost")
    known = isinstance(usd, (int, float)) and not isinstance(usd, bool) and usd >= 0
    info.update(usd=float(usd) if known else top, tokens_in=int(u.get("prompt_tokens") or 0), tokens_out=int(u.get("completion_tokens") or 0), thought=int((u.get("completion_tokens_details") or {}).get("reasoning_tokens") or 0),
                host=str(d.get("provider") or "")[:40], end=str(c.get("finish_reason") or "")[:20], **({} if known else {"guess": True}))
    return str((c.get("message") or {}).get("content") or ""), info


def batch(purse, send, jobs, what, again=2):
    """jobs: [(name, turns)] -> {name: text}. Stops before a limit could be passed."""
    out, left, tries, why = {}, list(jobs), {}, ""
    while left:
        costs = [worst(t, MOST[what]) for _, t in left[:AT_ONCE[what]]]
        n = purse.fits(what, costs)
        if not n:
            why = "the limit of $%.2f for %s is reached" % (purse.limit(what), what)
            break
        now, left, held = left[:n], left[n:], sum(costs[:n])
        purse.hold(what, held)
        with cf.ThreadPoolExecutor(n) as pool:
            got = list(pool.map(lambda j: one(send, j[1], what), now))
        purse.settle(what, held, [dict(i, id=j[0]) for j, (_, i) in zip(now, got)])
        for j, (text, i) in zip(now, got):
            if i["usd"] > worst(j[1], MOST[what]) * 1.05:
                raise Stop("a call cost more than the price limit allows: nothing more is sent")
            if text is None and i["status"] in (401, 402, 403):
                raise Stop({401: "OpenRouter refuses the key", 402: "the prepaid money, or the key's own limit, is used up", 403: "OpenRouter refuses this use"}[i["status"]])
            if text is None and i["status"] in (400, 404):
                raise Stop("no host fits the model, the price and the privacy rule (code %d)" % i["status"])
            if text is None and tries.get(j[0], 0) < again:
                tries[j[0]] = tries.get(j[0], 0) + 1
                left.append(j)
            else:
                out[j[0]] = text or ""
        if any(i["status"] == 429 for _, i in got):
            time.sleep(20)
    return out, why


def flow(purse, send, jobs, what, minutes=80, again=2, every=60):
    """Like batch, for thousands of small questions: as soon as one is answered the next goes out. The money for all that can be under way
    is held first and stays held until the end, so a crash leaves the ledger too high. -> ({name: text}, why it stopped)"""
    out, left, tries, why, t0, bad = {}, list(jobs)[::-1], {}, "", time.time(), None
    if not left:
        return out, why
    dear = max(worst(t, MOST[what]) for _, t in left)
    n = purse.fits(what, [dear] * min(AT_ONCE[what], len(left)))
    if not n:
        return out, "the limit of $%.2f for %s is reached" % (purse.limit(what), what)
    purse.hold(what, dear * n)
    room, done, saved = purse.limit(what) - purse.spent(what), [], time.time()   # beyond what is held
    with cf.ThreadPoolExecutor(n) as pool:
        going = {}
        while going or left:
            while left and len(going) < n and not why:
                j = left.pop()
                going[pool.submit(one, send, j[1], what)] = j
            if not going:
                break
            for f in cf.wait(going, return_when=cf.FIRST_COMPLETED)[0]:
                j, (text, i) = going.pop(f), f.result()
                done.append(dict(i, id=j[0]))
                room -= i["usd"]
                if i["usd"] > worst(j[1], MOST[what]) * 1.05:
                    why = "a call cost more than the price limit allows: nothing more is sent"
                elif text is None and i["status"] in (400, 401, 402, 403, 404):
                    why = "OpenRouter answered with code %d: nothing more is sent" % i["status"]
                elif text is None and tries.get(j[0], 0) < again:
                    tries[j[0]] = tries.get(j[0], 0) + 1
                    left.append(j)
                    bad = time.time()
                else:
                    out[j[0]] = text or ""
                if room < 0:                                                  # what is under way is covered by what is held; nothing new goes out
                    why = why or "the limit of $%.2f for %s is reached" % (purse.limit(what), what)
            if time.time() - t0 > minutes * 60:
                why = why or "time"
            if bad and time.time() - bad < 1:
                time.sleep(1)
            if len(done) >= every or time.time() - saved > 60:
                purse.settle(what, 0, done)
                done, saved = [], time.time()
    purse.settle(what, dear * n, done)
    return out, why


# ------------------------------------------------------------------ the parts
def load(p):
    return json.load(gzip.open(p, "rt"))


def save(p, d):
    os.makedirs(os.path.dirname(p) or ".", exist_ok=True)
    json.dump(d, gzip.open(p, "wt"), separators=(",", ":"))


def out(**k):
    if os.environ.get("GITHUB_OUTPUT"):
        open(os.environ["GITHUB_OUTPUT"], "a").write("".join("%s=%s\n" % x for x in k.items()))


def cmd_plan(a):
    import daily as N
    state = N.get(N.STATE, None) or N.fresh_state()
    D = T.shelves(os.environ["CODE_AI_DATA"], T.LANGS, (N.get(N.HARD, {"tasks": []}) or {}).get("tasks", []))
    skip = set(state.get("no_exam", []))
    own, helper = ({i: v for k in state["exam"][s].values() for i, v in k["r"].items()} for s in ("first", "helper"))
    exam = [t for k in T.KINDS for t in N.paper(D, k) if t["id"] not in skip and t["id"] in own and t["id"] in helper]
    exam.sort(key=lambda t: T.h("rent", t["id"]))                             # mixed, so that a test cut short still speaks for every kind
    save(a.file, {"exam": [{"task": t} for t in exam][: a.exam], "own": {t["id"]: own[t["id"]] for t in exam}, "helper": {t["id"]: helper[t["id"]] for t in exam}, "programs": B.fresh(a.ids.split(",") if a.ids else None), "round": 0, "stopped": ""})
    print("exam problems", len(exam), "own", sum(own[t["id"]] for t in exam), "helper", sum(helper[t["id"]] for t in exam), "programs", len(B.IDS))


def cmd_ready(a):
    import daily as N
    import judge as J
    S = load(a.file)
    run = lambda c: J.run_program("python", c, 8)[:2]                        # noqa: E731
    with cf.ThreadPoolExecutor(4) as pool:
        ready = list(pool.map(lambda x: N.ready_task(x["task"], run), S["exam"]))
    lost = [x["task"]["id"] for x, t in zip(S["exam"], ready) if not t]
    S["exam"] = [{"task": t} for t in ready if t]
    save(a.file, S)
    chars = sum(len(T.ask_of(x["task"])) for x in S["exam"])
    print("ready", len(S["exam"]), "lost", lost, "characters", chars)


def questions(S):
    import model as M
    E = [("exam/" + x["task"]["id"], [("system", M.SYSTEM), ("user", T.ask_of(x["task"]))]) for x in S["exam"] if "answer" not in x and "ok" not in x]
    P = [("program/%s/%d/%d" % (x["id"], x["step"], x["tries"]), B.turns(x["id"], x["step"], x["files"], x["said"])) for x in S["programs"] if not x["over"] and "answer" not in x]
    return {"programs": P, "exam": E}


def asking(S, purse, send):
    """One round of questions; the answers are put into S."""
    for what, jobs in questions(S).items():
        try:
            got, why = batch(purse, send, jobs, what)
        except Stop as e:
            got, why = {}, str(e)
        for x in S["programs"] if what == "programs" else []:
            n = "program/%s/%d/%d" % (x["id"], x["step"], x["tries"])
            if n in got:
                x["answer"] = got[n]
        for x in S["exam"] if what == "exam" else []:
            if "exam/" + x["task"]["id"] in got:
                x["answer"] = got["exam/" + x["task"]["id"]]
        if why:
            S["stopped"] = why
            print(what, "stopped:", why)
    S["round"] += 1
    return S


def ledger(N):
    return Purse(lambda: N.get(LEDGER, None), lambda d: N.put(LEDGER, d))


def cmd_ask(a):
    S = load(a.file)
    if a.pretend:                                                             # the whole way without a key or a cent: ref solutions, the first one broken
        purse = Purse(lambda: None, lambda d: None)
        send = pretender(S)
    else:
        import boto3
        import daily as N
        purse = ledger(N)
        try:
            key = boto3.client("ssm", region_name="us-east-1").get_parameter(Name=KEY, WithDecryption=True)["Parameter"]["Value"].strip()
        except Exception as e:  # noqa: BLE001
            print("the key is not there yet:", type(e).__name__)
            raise SystemExit(3)
        send = lambda doc: post(key, doc)                                     # noqa: E731
    was = {w: purse.spent(w) for w in TEST}
    asking(S, purse, send)
    S["spent"] = {w: round(purse.spent(w), 5) for w in TEST}
    S["calls"] = S.get("calls", 0) + len(purse.d["calls"]) if a.pretend else len([c for c in purse.d["calls"] if c["for"] in TEST])
    save(a.file, S)
    print("round", S["round"], "spent", {w: round(purse.spent(w) - was[w], 4) for w in TEST}, "so far", S["spent"], "answers", sum("answer" in x for x in S["exam"]), "programs", sum("answer" in x for x in S["programs"]))


def pretender(S):
    by = {json.dumps(b["messages"]): n for w, L in questions(S).items() for n, t in L for b in [body(t, w)]}

    def send(doc):
        n, text = by[json.dumps(doc["messages"])].split("/"), "no answer"
        if n[0] == "program":
            f = B.ref(n[1], int(n[2]))
            text = B.listing({k: (v if n[3] != "0" else v[: len(v) // 2]) for k, v in f.items()})
        return 200, {"choices": [{"message": {"content": text}, "finish_reason": "stop"}], "usage": {"cost": .0004, "prompt_tokens": 100, "completion_tokens": 100}}
    return send


def cmd_run(a):
    import judge as J
    S, t0 = load(a.file), time.time()
    E = [x for x in S["exam"] if "answer" in x]
    with cf.ThreadPoolExecutor(3) as pool:
        for x, v in zip(E, pool.map(lambda x: J.judge(x["task"], x["answer"]) if x["answer"].strip() else {"ok": False, "said": "no answer"}, E)):
            x["ok"] = bool(v["ok"])
            x.pop("answer")
    for x in S["programs"]:
        if "answer" in x:
            B.take(x, x.pop("answer"))
            print(x["id"], x["log"][-1], flush=True)
    go = any(not x["over"] for x in S["programs"]) and not S["stopped"]
    save(a.file, S)
    out(go=str(go).lower())
    print("exam", sum(x.get("ok", False) for x in S["exam"]), "of", sum("ok" in x for x in S["exam"]), "programs", B.score(S["programs"]), "go on", go, round(time.time() - t0), "s")


def verdict(S, helper=None):
    """The rule written down in build.py before anything ran."""
    import memory as K
    s = B.score(S["programs"])
    done = {x["task"]["id"]: x["ok"] for x in S["exam"] if "ok" in x}
    r = {"model": MODEL, "exam": {"n": len(done), "right": sum(done.values())}, "programs": s, "spent": S.get("spent"), "stopped": S["stopped"]}
    for who in ("own", "helper"):
        w, z = sum(done[i] and not S[who][i] for i in done), sum(S[who][i] and not done[i] for i in done)
        r["exam"][who] = {"right": sum(S[who][i] for i in done), "win": w, "loss": z, "p": round(K.sign_p(w, z), 5)}
    r["can_build"] = s["programs"] == 12 and s["built"] >= 9 and s["changed"] >= 4
    if helper:
        r["helper_programs"] = helper
        r["beats_helper"] = beats(r)
    return r


def beats(r):
    s, h, helper = r["programs"], r["exam"]["helper"], r["helper_programs"]
    return s["built"] + s["changed"] > helper["built"] + helper["changed"] and h["win"] > h["loss"] and h["p"] < .01


def cmd_report(a):
    import daily as N
    S, P = load(a.file), N.get("code-ai/programs.json.gz", {}) or {}
    helper = (P.get("gptoss20b") or {}).get("score")
    r = verdict(S, helper)
    r["kinds"] = {k: [sum(x.get("ok", False) for x in S["exam"] if x["task"]["kind"] == k), sum("ok" in x for x in S["exam"] if x["task"]["kind"] == k)] for k in T.KINDS}
    old = {} if a.pretend else N.get(RESULT, {}) or {}
    if not S["exam"] and (old.get("exam") or {}).get("n"):                    # only programs this time: the exam it sat before stands
        r["exam"], r["kinds"] = old["exam"], old["kinds"]
        if helper:
            r["beats_helper"] = beats(r)
    r["log"] = {x["id"]: {"built": x["built"], "changed": x["changed"], "log": x["log"]} for x in S["programs"]}
    r["at"] = datetime.now(timezone.utc).isoformat(timespec="seconds")
    if not a.pretend:
        N.put(RESULT, dict(r, files={x["id"]: x["files"] for x in S["programs"]}))
    print(json.dumps(r))


def cmd_sit(a):
    """The same exam for a free model that could be the next body of his own AI, on GitHub's machine: one share of the problems, mixed kinds."""
    import judge as J
    import model as M
    S, t0 = load(a.file), time.time()
    path, sha, size = M.fetch(a.model, os.environ.get("CODE_AI_MODELS", "/tmp/models"))
    m, rows = M.Model(a.model, path), {}
    print("model file", sha, size, flush=True)
    for x in S["exam"][: a.exam][a.part - 1:: a.parts]:
        t = x["task"]
        v = J.judge(t, m.say([("system", M.SYSTEM), ("user", T.ask_of(t))]))
        rows[t["id"]] = bool(v["ok"])
        print(t["id"], "ok" if v["ok"] else "NO", round(time.time() - t0), flush=True)
        if time.time() - t0 > a.minutes * 60:
            break
    os.makedirs(a.out, exist_ok=True)
    json.dump({"model": a.model, "sha256": sha, "bytes": size, "tokens_out": m.tokens_out, "seconds": m.seconds, "rows": rows}, open(os.path.join(a.out, "sat-%s-%d.json" % (a.model, a.part)), "w"))


def cmd_sat(a):
    import glob
    import memory as K
    S, by = load(a.file), {}
    kind = {x["task"]["id"]: x["task"]["kind"] for x in S["exam"]}
    for f in sorted(glob.glob(os.path.join(a.out, "sat-*.json"))):
        d = json.load(open(f))
        b = by.setdefault(d["model"], {"sha256": d["sha256"], "bytes": d["bytes"], "tokens_out": 0, "seconds": 0, "rows": {}})
        b["rows"].update(d["rows"])
        b["tokens_out"] += d["tokens_out"]
        b["seconds"] += d["seconds"]
    for name, b in by.items():
        r = b.pop("rows")
        b.update(model=name, n=len(r), right=sum(r.values()), tok_per_s=round(b["tokens_out"] / max(1, b.pop("seconds")), 1))
        for who in ("own", "helper"):
            w, z = sum(r[i] and not S[who][i] for i in r), sum(S[who][i] and not r[i] for i in r)
            b[who] = {"right": sum(S[who][i] for i in r), "win": w, "loss": z, "p": round(K.sign_p(w, z), 6)}
        b["kinds"] = {k: "%d/%d own %d" % (sum(r[i] for i in r if kind[i] == k), sum(kind[i] == k for i in r), sum(S["own"][i] for i in r if kind[i] == k)) for k in T.KINDS}
        print(json.dumps(b))


def cmd_look(a):
    """What each call of the test was: numbers only, no text."""
    import daily as N
    for c in ledger(N).d["calls"]:
        if c["for"] == "programs" or c.get("end") not in ("stop", None) or c["status"] != 200:
            print(json.dumps({k: c.get(k) for k in ("at", "for", "id", "status", "secs", "tokens_in", "tokens_out", "thought", "end", "host", "usd", "guess")}))
    state = N.get(N.STATE, None) or {}
    print("ways", json.dumps(state.get("ways", {})))
    for i in "012WH":
        print("trials", i, json.dumps({k: tr[i] for k, tr in state.get("trials", {}).items() if i in tr}))


def cmd_ceiling(a):
    import daily as N
    p = ledger(N)
    if a.usd is not None:
        assert 0 <= a.usd <= 200, "between $0 and $200 a month"
        p.d["ceiling"] = a.usd
        p.save(p.d)
    print("ceiling a month $%.2f, this month outside the test $%.4f, test %s" % (p.d["ceiling"], p.spent("work"), {w: round(p.spent(w), 4) for w in TEST}))


def main():
    p = argparse.ArgumentParser()
    s = p.add_subparsers(dest="cmd", required=True)
    for n in ("plan", "ready", "ask", "run", "report", "sit", "sat"):
        q = s.add_parser(n)
        q.add_argument("--file", required=True)
        q.add_argument("--pretend", action="store_true")
        if n == "plan":
            q.add_argument("--exam", type=int, default=9999)
            q.add_argument("--ids", default="")
        if n in ("sit", "sat"):
            q.add_argument("--out", required=True)
        if n == "sit":
            q.add_argument("--model", required=True)
            q.add_argument("--exam", type=int, default=9999)
            q.add_argument("--part", type=int, default=1)
            q.add_argument("--parts", type=int, default=1)
            q.add_argument("--minutes", type=float, default=100)
    s.add_parser("look")
    s.add_parser("ceiling").add_argument("--usd", type=float)
    a = p.parse_args()
    globals()["cmd_" + a.cmd](a)


if __name__ == "__main__":
    sys.exit(main())
