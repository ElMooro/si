"""Which free model to use: every candidate gets the same practice problems, answers once, and is timed. python3 bench.py <model> <per kind> <out>"""
import json
import os
import resource
import sys
import time

import judge as J
import model as M
import tasks as T


def pick(folder, n, shelf="trial"):
    D = T.shelves(folder, J.ready())
    out = []
    run = lambda code: J.run_program("python", code, 8)[:2]                  # noqa: E731
    for k in T.KINDS:
        got = []
        for t in D[shelf][k]:
            if "row" in t:
                t = T.derive(k, t["row"], shelf, run)
            if t:
                got.append(t)
            if len(got) >= n:
                break
        out += got
    return out


def main():
    name, n, out = sys.argv[1], int(sys.argv[2]), sys.argv[3]
    path, sha, size = M.fetch(name, os.environ.get("CODE_AI_MODELS", "/tmp/models"))
    P = pick(os.environ["CODE_AI_DATA"], n)
    t0 = time.time()
    m = M.Model(name, path)
    load, rows, t0 = time.time() - t0, [], time.time()
    for t in P:
        s = time.time()
        a = m.say([("system", M.SYSTEM), ("user", T.ask_of(t))])
        v = J.judge(t, a)
        rows.append({"id": t["id"], "kind": t["kind"], "ok": v["ok"], "said": v["said"][:300], "secs": round(time.time() - s, 1), "answer": a[:2500]})
        print(t["id"], "ok" if v["ok"] else "NO", rows[-1]["secs"], flush=True)
        if time.time() - t0 > 50 * 60:
            break
    json.dump({"model": name, "sha256": sha, "bytes": size, "load_s": round(load), "asked": len(rows), "right": sum(r["ok"] for r in rows), "minutes": round((time.time() - t0) / 60, 1), "tokens_out": m.tokens_out, "tokens_in": m.tokens_in,
               "tok_per_s": round(m.tokens_out / max(1, m.seconds), 2), "peak_gb": round(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1e6, 1), "cpu": next((x.split(":")[1].strip() for x in open("/proc/cpuinfo") if "model name" in x), ""), "rows": rows}, open(out, "w"), indent=1)


if __name__ == "__main__":
    main()
