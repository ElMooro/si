"""Judges for the kinds of work that are more than one function: database questions, web pages, and tests the AI writes itself.
They all run through judge.run_program, so the same walls hold."""
import json
import os
import re
import shutil

import judge as J

SQL = r'''
import json, sqlite3, sys
T = json.loads(sys.stdin.read())
def rows(q):
    c = sqlite3.connect(":memory:"); c.executescript(T["setup"])
    cur = c.execute(q); return [[round(x, 4) if isinstance(x, float) else x for x in r] for r in cur.fetchall()]
want = rows(T["ref"])
try: got = rows(T["q"])
except Exception as e: print("the database said: %s" % e); sys.exit(1)
key = lambda r: json.dumps([float(x) if isinstance(x, (int, float)) else x for x in r])
a, b = [key(r) for r in want], [key(r) for r in got]
if not T["ordered"]: a.sort(); b.sort()
if a != b: print("it should give %d rows such as %s; it gave %d rows such as %s" % (len(want), json.dumps(want[:3]), len(got), json.dumps(got[:3]))); sys.exit(1)
'''


def sql_judge(task, code):
    q = "\n".join(x for x in code.splitlines() if not x.strip().startswith("--")).strip().rstrip(";")
    ok, said, out = J.run_program("python", SQL, 10, stdin=json.dumps({"setup": task["setup"], "ref": task["ref"], "q": q, "ordered": bool(task.get("ordered"))}))
    return {"ok": ok, "said": "" if ok else (out.strip() or said)[:900]}


PAGE = """<script>
(async()=>{const fail=[];const ok=(c,m)=>{if(!c)fail.push(m)};const $=s=>document.querySelector(s),$$=s=>[...document.querySelectorAll(s)];
const txt=e=>e?(e.innerText||e.textContent||'').replace(/\\s+/g,' ').trim():'';const wait=t=>new Promise(r=>setTimeout(r,t));
const type=(e,v)=>{e.value=v;e.dispatchEvent(new Event('input',{bubbles:true}));e.dispatchEvent(new Event('change',{bubbles:true}));};
const errs=window.__errs||[];
try{await wait(60);%s}catch(e){fail.push('the check stopped: '+e.message)}
if(errs.length&&fail.length)fail.push('script error: '+errs[0]);
document.documentElement.innerHTML='<body><pre id=r>RESULT'+btoa(unescape(encodeURIComponent(JSON.stringify(fail))))+'END</pre></body>';})();
</script>"""


def chrome():
    for n in ("google-chrome", "google-chrome-stable", "chromium", "chromium-browser", "chrome-headless-shell"):
        if shutil.which(n):
            return shutil.which(n)
    return os.environ.get("CODE_AI_CHROME")


def web_judge(task, code):
    import base64
    head = "<script>window.__errs=[];addEventListener('error',e=>__errs.push(e.message))</script>"
    page = (re.sub(r"(<head[^>]*>)", lambda m: m.group(1) + head, code, count=1) if re.search(r"<head[^>]*>", code) else head + code) + PAGE % task["test"]
    sh = "exec %s --headless=new --no-sandbox --disable-gpu --disable-dev-shm-usage --no-first-run --user-data-dir=$PWD/u --window-size=%s --virtual-time-budget=6000 --dump-dom file://$PWD/page.html" % (chrome(), task.get("size", "1200,800"))
    ok, said, out = J.run_program("bash", sh, 25, files={"page.html": page})
    m = re.search(r"RESULT([A-Za-z0-9+/=]+)END", out)
    if not m:
        return {"ok": False, "said": "the page did not finish loading" + ((": " + said[:200]) if said else "")}
    fail = json.loads(base64.b64decode(m.group(1)).decode("utf-8", "replace"))
    return {"ok": not fail, "said": "\n".join(fail)[:700]}


TESTS = r'''
import json, sys, signal
T = json.loads(sys.stdin.read())
def run(src):
    ns = {}
    signal.alarm(3)
    try:
        exec("from typing import *\nimport math, re, itertools, collections\n" + src, ns); exec(T["tests"], ns)
        fs = [v for k, v in list(ns.items()) if k.startswith("test") and callable(v)]
        for f in fs: f()
        return None
    except BaseException as e: return type(e).__name__ + ": " + str(e)[:160]
    finally: signal.alarm(0)
signal.signal(signal.SIGALRM, lambda *a: (_ for _ in ()).throw(TimeoutError("too slow")))
if "assert" not in T["tests"]: print("there is no assert in it"); sys.exit(1)
r = run(T["right"])
if r: print("the tests fail on the correct code: " + r); sys.exit(1)
left = [m for m in T["wrong"] if run(m[1]) is None]
if len(left) > T["may_miss"]: print("the tests pass although this line was broken: " + left[0][0]); sys.exit(1)
'''


def tests_judge(task, code):
    code = "\n".join(x for x in code.splitlines() if not re.match(r"\s*(?:from\s+(?:your_module|solution|module|main|my_module)\b|import\s+(?:pytest|your_module|solution)\b)", x))
    code = re.split(r"^if\s+__name__\s*==", code, flags=re.M)[0]
    ok, said, out = J.run_program("python", TESTS, 20, stdin=json.dumps({"tests": code, "right": task["right"], "wrong": task["wrong"], "may_miss": task.get("may_miss", 1)}))
    return {"ok": ok, "said": "" if ok else (out.strip() or said)[:900]}
