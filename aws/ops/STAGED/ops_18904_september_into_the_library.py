#!/usr/bin/env python3
"""ops 18904 - the coding AI goes on from September: every public MBPP and APPS problem with an answer checked then by running it (its
model's own answer where there is one, the published answer otherwise), goes into the library it looks things up in (Khalid Dec 27 14:44 UTC: "we can also add it to my ai coding and keep building on
it"). Problems that are on a trial or exam shelf now stay out. Writes only private code-ai/library.json.gz; running it twice changes nothing."""
import collections
import json
import os
import re
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "scripts" / "code_ai"))
P = "factory/curriculum/code/verified/"


def plain(s):
    return re.sub(r"[^a-z0-9]+", "", s.lower())


def main():
    from ops_report import report
    import daily as N
    import tasks as T
    subprocess.run(["bash", str(ROOT / "scripts/code_ai/data.sh"), "/tmp/code-ai-data"], check=True)
    with report("ops_18904_september_into_the_library") as r:
        s3 = N.s3()
        keys = [o["Key"] for p in s3.get_paginator("list_objects_v2").paginate(Bucket=N.PRIVATE, Prefix=P) for o in p.get("Contents", [])]
        with ThreadPoolExecutor(24) as ex:
            rows = list(ex.map(lambda k: json.loads(s3.get_object(Bucket=N.PRIVATE, Key=k)["Body"].read()), keys))
        hard = N.get(N.HARD, {"tasks": []})["tasks"]
        D = T.shelves("/tmp/code-ai-data", ["python"], hard)
        asks = {t["id"]: T.ask_of(t) for t in D["practice"]["python"]}
        kept_out = [plain(t["words"])[:160] for s in ("trial", "exam") for t in D[s]["hard"]]
        he = {plain(t["words"])[:90] for t in D["exam"]["python"]}
        best, why = {}, collections.Counter()
        for x in rows:
            fam, n = x["family"].split("-")[0], int(re.sub(r"\D", "", x["task_id"]) or -1)
            sol, q = (x.get("solution") or "").strip(), x["prompt"].strip()
            own = x.get("kind") == "self_trace"
            if not x.get("passed") or not sol or len(sol) > 3000:
                why["not checked, or too long"] += 1
                continue
            if fam == "mbpp":
                if T.shelf_of(n) != "practice" or plain(q)[:90] in he:
                    why["on a trial or exam shelf"] += 1
                    continue
                i, kind = "mb/python/%d" % n, "python"
                ask = asks.get(i) or "%s\n\nGive the whole function in one Python code block, without examples." % q
                words = q.split("\n")[0]
            else:
                z = plain(q.replace("=====Problem Statement=====", ""))
                if any(k in z or z[:160] in k for k in kept_out):
                    why["on a trial or exam shelf"] += 1
                    continue
                i, kind, words = "sept/hard/%d" % n, "hard", q[:400]
                ask = "Solve this problem with a Python 3 program that reads from standard input and prints to standard output.\n\n%s\n\nGive the whole program in one code block." % q[:3000]
            if i not in best or (own, -len(sol)) > (best[i]["own"], -len(best[i]["sol"])):
                best[i] = {"sol": sol, "own": own, "e": {"id": i, "kind": kind, "words": words[:400], "ask": ask[:4000], "answer": "```python\n%s\n```" % sol, "tries": 1, "day": "2026-09-21", "by": "september", "own": own}}
        lib = N.get(N.LIB, {"solved": [], "lessons": []})
        have = {s["id"] for s in lib["solved"]}
        new = [b["e"] for i, b in sorted(best.items()) if i not in have]
        r.log("%d rows, left out: %s" % (len(rows), dict(why)))
        r.log("problems: %s" % dict(collections.Counter("%s, %s answer" % (b["e"]["kind"], "its own" if b["own"] else "a published") for b in best.values())))
        lib["solved"] += new
        if os.environ.get("DRY") != "1" and new:
            N.put(N.LIB, lib)
        r.kv(added=len(new), library=len(lib["solved"]))
        r.log(json.dumps(new[:1])[:1500])


if __name__ == "__main__":
    main()
