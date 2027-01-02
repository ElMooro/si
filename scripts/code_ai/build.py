"""Whole programs, built from a plain request (Khalid, 2026-12-28: "as long as it can build programs and develops on its own").
The model writes every file, the judge's walled machine runs the checks, what failed goes back, and the model repairs it by itself.
FIXED BEFORE ANY RUN (2026-12-28), and not changed afterwards:
  - every program has shown checks, whose failures are told to the model, and hidden checks, which it never hears of. Both only ask for
    what the request says. A program counts as built when all shown and all hidden checks pass.
  - it gets the first try and at most 5 repairs. Half of the programs then get a change request ("add this, keep the rest working"),
    judged in the same way, with at most 3 repairs. A changed program counts only when the old checks still pass, too.
  - the rented model "can build programs" when at least 9 of the 12 are built and at least 4 of the 6 changes, and "clearly beats the free
    helper" when it has more programs and changes than the helper and scores more than the helper's 268 of 324 in the exam (sign test, p < 0.01).
Programs live in programs/<id>/: ask.txt, change.txt, check.py (command line, runs behind kit.py) or page.js (web page, runs in Chrome),
ref/ and ref2/ (an own solution, only used to prove that the checks can be passed; never shown to a model)."""
import json
import os
import re
import sys
import time

import judge as J

HERE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "programs")
IDS = ["budget", "backtest", "mini", "stock", "logs", "markdown", "sheet", "cron", "site", "board", "chart", "game"]
REPAIRS = {1: 5, 2: 3}
SYSTEM = ("You are a careful programmer who builds whole programs. Your program is run and checked at once, so it has to be complete, correct and exactly as asked. "
          "Give every file as a line === path === followed by one fenced code block with the whole file. No other text is needed.")
FILE = re.compile(r"^[ \t#*`]*===[ \t]*`?([\w./-]+)`?[ \t]*===[ \t*`]*\n+[ \t]*(`{3,})[^\n]*\n(.*?)^[ \t]*\2[ \t]*$", re.S | re.M)


def read(pid, name):
    p = os.path.join(HERE, pid, name)
    return open(p, encoding="utf-8").read() if os.path.isfile(p) else ""


def web(pid):
    return os.path.exists(os.path.join(HERE, pid, "page.js"))


def steps(pid):
    return 2 if read(pid, "change.txt") else 1


def main_file(pid):
    return "index.html" if web(pid) else sorted(os.listdir(os.path.join(HERE, pid, "ref")))[0]


def ref(pid, step=1):
    out = {}
    for d in ("ref", "ref2")[:step]:
        f = os.path.join(HERE, pid, d)
        for n in os.listdir(f) if os.path.isdir(f) else []:
            out[n] = open(os.path.join(f, n), encoding="utf-8").read()
    return out


def files_of(text, pid):
    """The files in an answer. A single block without a name is taken for the program's one file."""
    text = (text or "").replace("\r\n", "\n")
    out = {}
    for name, _, body in FILE.findall(text):
        name = os.path.normpath(name)
        if name.startswith(("/", "..")) or len(out) >= 20:
            continue
        out[name] = body
    if not out:
        blocks = [b for _, b in J.FENCE.findall(text)]
        if blocks:
            out[main_file(pid)] = max(blocks, key=len)
    return {n: s for n, s in out.items() if len(s) < 200000}


def listing(files):
    return "\n\n".join("=== %s ===\n{0}\n%s\n{0}".replace("{0}", "````" if "```" in s else "```") % (n, s.rstrip("\n")) for n, s in sorted(files.items()))


def turns(pid, step, files, said):
    """What the model reads: the request, its program as it stands, and what failed. Not the whole talk so far: that keeps every call small."""
    ask = read(pid, "ask.txt").strip()
    if step == 1 and not files:
        return [("system", SYSTEM), ("user", ask)]
    body = "The request was:\n%s\n\nYour program now:\n%s\n\n" % (ask, listing(files))
    if step == 2:
        body += ("It works. Now this change is wanted:\n%s\n\n" if not said else "Then this change was wanted:\n%s\n\n") % read(pid, "change.txt").strip()
    if said:
        body += "It was run and checked. This failed:\n%s\n\nFind the causes and repair them. " % said
    return [("system", SYSTEM), ("user", body + "Give each file that changes, whole, as === path === and a code block. Files you leave out stay as they are.")]


def sections(js):
    """page.js: parts that start with a line // shown 1, // hidden 1, // shown 2 ... (a last word 'only' = not once the change is in)"""
    out = []
    for m in re.finditer(r"^// (shown|hidden) (\d)( only)?[^\n]*\n(.*?)(?=^// (?:shown|hidden) \d|\Z)", js, re.S | re.M):
        out.append((m.group(1) == "shown", int(m.group(2)), bool(m.group(3)), m.group(4)))
    return out


def check(pid, step, files):
    """-> {shown: [what failed], hidden: how many hidden checks failed, n: checks, built: bool}"""
    if web(pid):
        from kinds import web_judge
        page, rows = files.get("index.html", ""), []
        for vis, st, only, body in sections(read(pid, "page.js")):
            if st > step or only and step > st:
                continue
            v = web_judge({"test": body, "size": "1200,800"}, page) if page.strip() else {"ok": False, "said": "there is no file index.html"}
            rows.append([len(rows), vis, v["ok"], v["said"]])
    else:
        code = open(os.path.join(HERE, "kit.py"), encoding="utf-8").read() + "\n\n" + read(pid, "check.py") + "\n\nmain(%d)\n" % step
        mine = {n: s for n, s in files.items() if n not in ("a.py", "kit.py")}
        good, said, out = J.run_program("python", code, 100, files=mine)
        m = re.search(r"RESULT(\[.*\])END", out)
        rows = json.loads(m.group(1)) if m else [["run", True, False, "the checks could not finish: " + (said or "no result")[:300]], ["run", False, False, ""]]
    return {"shown": [r[3] for r in rows if r[1] and not r[2]], "hidden": sum(not r[1] and not r[2] for r in rows), "n": len(rows), "names": [r[0] for r in rows if not r[2]],
            "built": all(r[2] for r in rows)}


def said_of(v):
    return "\n".join("- " + s for s in v["shown"])[:2400]


def fresh(ids=None):
    return [{"id": p, "step": 1, "tries": 0, "files": {}, "said": "", "over": False, "log": [], "built": False, "changed": None} for p in ids or IDS]


def take(x, text):
    """One answer of the model for program x, checked: the next state of x. The model is told only about shown checks; when those pass, this step
    is over and the hidden checks decide."""
    new = files_of(text, x["id"])
    x["tries"] += 1
    if new:
        x["files"] = {**x["files"], **new}
    v = check(x["id"], x["step"], x["files"]) if new else {"shown": ["your answer held no file (or was cut off before its end): give each file as === path === and one code block"], "hidden": 0, "n": 0, "names": ["no file"], "built": False}
    x["log"].append({"step": x["step"], "try": x["tries"], "shown_failed": len(v["shown"]), "hidden_failed": v["hidden"], "checks": v["n"], "failed": [str(n) for n in v["names"]], "size": sum(map(len, x["files"].values()))})
    x["said"] = said_of(v)
    if v["shown"] and x["tries"] <= REPAIRS[x["step"]]:
        return x
    if x["step"] == 1:
        x["built"] = v["built"]
        if v["built"] and steps(x["id"]) == 2:                                # a change is only asked of a program that works
            x.update(step=2, tries=0, said="", changed=False)
            return x
        if steps(x["id"]) == 2:
            x["changed"] = False
    else:
        x["changed"] = v["built"]
    x["over"] = True
    return x


def score(X):
    return {"programs": len(X), "built": sum(x["built"] for x in X), "changes": sum(steps(x["id"]) == 2 for x in X), "changed": sum(bool(x["changed"]) for x in X),
            "first_try": sum(x["built"] and next(i for i, r in enumerate(x["log"]) if not r["shown_failed"]) == 0 for x in X)}


def work(model, ids, minutes, out):
    """A free model on this machine builds the programs, with the same rules (for comparison). No key here."""
    import model as M
    path, sha, _ = M.fetch(model, os.environ.get("CODE_AI_MODELS", "/tmp/models"))
    m, X = M.Model(model, path, ctx=16384), fresh(ids)
    for x in X:
        t0 = time.time()
        while not x["over"]:
            if time.time() - t0 > minutes * 60:
                x["over"] = x["late"] = True
                break
            T, text = turns(x["id"], x["step"], x["files"], x["said"]), ""
            for k in range(3):                                                # a small model sometimes stops before it wrote a file: that is no try at the program
                text = m.say(T, 3200, temperature=.5 if k else 0.0, seed=k + 1)
                if files_of(text, x["id"]) or time.time() - t0 > minutes * 60:
                    break
                print(x["id"], "no file in", repr(m.raw[:160]), "...", repr(m.raw[-160:]), flush=True)
            take(x, text)
            print(x["id"], round(time.time() - t0), "s", x["log"][-1], flush=True)
        x["secs"] = round(time.time() - t0)
    os.makedirs(out, exist_ok=True)
    json.dump({"model": model, "sha256": sha, "programs": X}, open("%s/build-%s-%s.json" % (out, model, "-".join(ids)), "w"))


def keep(folder):
    """Adds the results of the free models to the record (keys of AWS, runs nothing)."""
    import glob

    import daily as N
    P = N.get("code-ai/programs.json.gz", {}) or {}
    for f in sorted(glob.glob(folder + "/build-*.json")):
        d = json.load(open(f))
        e = P.setdefault(d["model"], {"programs": {}})
        e["sha256"] = d["sha256"]
        e["programs"].update({x["id"]: x for x in d["programs"]})
    for n, e in P.items():
        e["score"] = score(list(e["programs"].values()))
        print(n, e["score"], {i: [x["built"], x["changed"], len(x["log"]), x.get("secs"), bool(x.get("late"))] for i, x in e["programs"].items()})
    N.put("code-ai/programs.json.gz", P)


def prove(ids):
    """That every program can be built, and that nothing passes for free."""
    bad = 0
    for p in ids or IDS:
        for s in range(1, steps(p) + 1):
            v = check(p, s, ref(p, s))
            n = check(p, s, {}) if s == 1 else None
            bad += not v["built"] or bool(n and n["built"])
            print(p, s, v["n"], "ok" if v["built"] else "NO %s %s" % (v["names"], v["shown"]), "" if not n or not n["built"] else "PASSES WITH NOTHING", flush=True)
    raise SystemExit(bool(bad))


if __name__ == "__main__":                                                   # build.py [ids] proves; build.py work <model> <ids> <minutes> <out>; build.py keep <folder>
    A = sys.argv[1:]
    if A[:1] == ["work"]:
        work(A[1], A[2].split(","), float(A[3]), A[4])
    elif A[:1] == ["keep"]:
        keep(A[1])
    else:
        prove(A)
