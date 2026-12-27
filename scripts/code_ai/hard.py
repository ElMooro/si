"""The shelf of hard algorithm problems, made once: APPS (MIT licence), interview level, answered by a whole program that reads its input
and prints its output. A problem is kept only when a published answer passes all its cases in our own judge. Problems of APPS's own test
part go to the exam, those of its training part to practice and trials. python3 hard.py <out.json.gz>"""
import gzip
import json
import sys
import tarfile
import urllib.request
from concurrent.futures import ThreadPoolExecutor

import judge as J
import tasks as T

TARBALL = "https://people.eecs.berkeley.edu/~hendrycks/APPS.tar.gz"
WANT = {"train": 420, "test": 60}


def text(x):
    if isinstance(x, list):
        return "\n".join(map(str, x)) + "\n"
    return x if isinstance(x, str) else str(x) + "\n"


def rows():
    """Reads the archive as it comes in; stops when both shelves are full enough."""
    have, n = {}, {"train": 0, "test": 0}
    req = urllib.request.Request(TARBALL, headers={"User-Agent": "code-ai"})
    with urllib.request.urlopen(req, timeout=120) as r, tarfile.open(fileobj=r, mode="r|gz") as tar:
        for m in tar:
            p = m.name.strip("/").split("/")
            if len(p) < 4 or p[-3] not in WANT or not m.isfile() or m.size > 400000:
                continue
            k = (p[-3], p[-2])
            if n[p[-3]] >= WANT[p[-3]] * 2:
                if all(n[s] >= WANT[s] * 2 for s in WANT):
                    return
                continue
            d = have.setdefault(k, {})
            d[p[-1]] = tar.extractfile(m).read().decode("utf-8", "replace")
            if len([f for f in ("question.txt", "solutions.json", "input_output.json", "metadata.json") if f in d]) < 4:
                continue
            have.pop(k)
            try:
                meta, io, sols = json.loads(d["metadata.json"]), json.loads(d["input_output.json"]), json.loads(d["solutions.json"])
            except ValueError:
                continue
            q = d["question.txt"].strip()
            cases = [[text(a), text(b)] for a, b in zip(io.get("inputs") or [], io.get("outputs") or [])]
            cases = [c for c in cases if len(c[0]) < 1500 and len(c[1]) < 800][:6]
            if meta.get("difficulty") not in ("interview", "introductory") or io.get("fn_name") or len(cases) < 2 or not 200 < len(q) < 2600 or not sols or "<image>" in q:
                continue
            n[k[0]] += 1
            yield {"id": "apps/hard/%s%s" % ("t" if k[0] == "test" else "", k[1]), "part": k[0], "q": q, "cases": cases, "sols": [s for s in sols if "print " not in s and "raw_input" not in s][:3], "level": meta["difficulty"]}


def check(x):
    t = {"id": x["id"], "kind": "hard", "lang": "python", "judge": "stdio", "cases": x["cases"], "seconds": 6}
    for s in x["sols"]:
        if J.judge(t, "```python\n%s\n```" % s)["ok"]:
            n = T.h("apps", x["id"])
            shelf = "exam" if x["part"] == "test" else "trial" if n % 8 == 0 else "practice"
            return {**t, "shelf": shelf, "level": x["level"], "words": x["q"][:400],
                    "ask": "Solve this problem with a Python 3 program that reads from standard input and prints to standard output.\n\n%s\n\nGive the whole program in one code block." % x["q"]}
    return None


def main():
    with ThreadPoolExecutor(4) as ex:
        out = [t for t in ex.map(check, list(rows())) if t]
    n = {s: sum(t["shelf"] == s for t in out) for s in ("practice", "trial", "exam")}
    print(len(out), n)
    gzip.open(sys.argv[1], "wt").write(json.dumps({"source": "APPS, MIT licence, " + TARBALL, "tasks": out}))
    if n["exam"] < 16 or n["practice"] < 100:
        sys.exit(1)


if __name__ == "__main__":
    main()
