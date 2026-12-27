"""Before anything counts: the judge must pass right answers and refuse junk, in every language and kind this machine runs.
python3 selftest.py <data folder> <out.json> [per language]"""
import collections
import json
import sys
from concurrent.futures import ThreadPoolExecutor

import gen
import judge as J
import own
import tasks as T


RUST = {   # nobody publishes right Rust answers for these problems, so three of our own
    300: "fn count_binary_seq(n: i64) -> f64 {\n    let (mut c, mut r) = (1.0f64, 1.0f64);\n    for i in 1..=n { c = c * ((n - i + 1) as f64) / (i as f64); r += c * c; }\n    r\n}",
    960: "fn get_noofways(n: i64) -> i64 {\n    if n <= 2 { return n; }\n    let (mut a, mut b) = (1i64, 2i64);\n    for _ in 3..n { let c = a + b; a = b; b = c; }\n    b\n}",
    360: "fn get_carol(n: i64) -> i64 { let r = (1i64 << n) - 1; r * r - 2 }"}


def main():
    n = int(sys.argv[3]) if len(sys.argv) > 3 else 10
    D, jobs = T.load(sys.argv[1]), []
    for lang in J.ready():
        R = [r for r in D.get(("practice", lang), {}).values() if r.get("canonical_solution")]
        jobs += [(T.fn_task("practice", lang, r, "practice"), "```\n%s%s\n```" % (r["prompt"], r["canonical_solution"])) for r in R[:: max(1, len(R) // n)][:n]]
        if not R:                                                             # no right answers published: at least the machine must start and refuse
            R = list(D.get(("practice", lang), {}).values())[:3]
            jobs += [(T.fn_task("practice", lang, r, "practice"), None) for r in R]
    if "rust" in J.ready():
        jobs += [(T.rust_task("practice", D[("practice", "python")][k], D[("practice", "java")][k], "practice"), "```rust\n%s\n```" % v) for k, v in RUST.items()]
    jobs += [(t, t["right"]) for t in [*own.tasks(), *gen.tasks()]]
    out, bad = collections.defaultdict(lambda: [0, 0]), []

    def one(x):
        t, a = x
        return t, J.judge(t, a or "```\nx\n```"), a
    with ThreadPoolExecutor(3) as ex:
        for t, v, a in ex.map(one, jobs):
            k = t["kind"] + ("" if a else " (junk refused)")
            good = v["ok"] if a else not v["ok"]
            out[k][0] += good
            out[k][1] += 1
            if not good or not a:
                bad.append([t["id"], v["said"][:300]])
    json.dump({"ready": J.ready(), "scope": J.SCOPE, "right": out, "bad": bad}, open(sys.argv[2], "w"), indent=1)
    print(json.dumps({"ready": J.ready(), "right": out}))
    print("\n".join(map(str, bad)))
    if any(a != b for k, (a, b) in out.items() if k in T.WORK or k == "rust"):
        sys.exit(1)


if __name__ == "__main__":
    main()
