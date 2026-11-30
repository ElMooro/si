"""ops 7101 - first light of justhodl-dark-pool-weekly. APPLY, once:

  1. the function is the repo's, its schedule is live, Lambda's own retry is 0, the deployed schedule manifest gains it
  2. the first fill, on the runner: the engine's own code asks FINRA for the 53 newest weeks and keeps each one under
     data/warm/dark-pool-weekly/weeks/ (the warehouse only; no document is built, no function is run)
  3. ONE run of the function, started by hand: it finds the weeks kept and builds the documents
  4. what it wrote

Run again, it asks FINRA only for what is not kept, and does not start the function a second time. Never use it as a
follow-up check.
"""
from pathlib import Path
import json
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
sys.path.insert(0, str(ROOT / "aws" / "lambdas" / "justhodl-dark-pool-weekly" / "source"))
NAME = "ops_7101_dark_pool_weekly_first_light"
FN = "justhodl-dark-pool-weekly"


def main():
    import first_light_run as R
    import lambda_function as L

    def before(c):
        c.r.section("The first fill, on the runner")
        t0 = time.time()
        out = L.run({"bank_only": True, "budget_s": 2400}, None)
        for line in out.get("notes") or []:
            c.say(line, 2400)
        c.say("result: %s" % json.dumps({k: v for k, v in out.items() if k != "notes"}, default=str))
        c.check(bool(out.get("ok")) and not out.get("unanswered") and (out.get("weeks_kept") or 0) >= 300,
                "FINRA's weeks are kept in the warehouse: %s weekly files (%s asked now, %s unanswered) in %.0f s; no credential used: %s" % (
                    out.get("weeks_kept"), out.get("asked_now"), out.get("unanswered"), time.time() - t0, L._AUTH[0] is None))
        if c.fails:
            c.stop("the first fill is not whole: run this op again (it asks only for what is missing). The function is not started")

    def after(c):
        head = c.doc_of(L.HEAD_KEY) or {}
        table = c.doc_of(L.STOCKS_KEY) or {}
        state = c.doc_of(L.STATE_KEY) or {}
        c.say("headline: as of %s; %s stocks, %s on their tier's newest week; totals %d weeks; source %s; run %s s" % (
            head.get("as_of"), head.get("stocks"), head.get("current"), len(head.get("totals") or []), json.dumps(head.get("source"))[:500], head.get("run_seconds")))
        c.check((head.get("stocks") or 0) >= 9000 and len(head.get("totals") or []) >= 40 and len(table.get("rows") or []) == head.get("stocks"),
                "%s stocks in the headline and in the whole table; the totals run %d weeks" % (head.get("stocks"), len(head.get("totals") or [])))
        tot = head.get("totals") or []
        c.say("last six weeks [week, dark pools $bn, other off-exchange $bn, dark pools %% of volume, off-exchange %%]: %s" % [(x[0], round(x[1] / 1e9, 1), round(x[2] / 1e9, 1), x[6], x[7]) for x in tot[-6:]])
        nv = c.doc_of(L.OUT + "/t/NVDA.json") or {}
        c.check(len(nv.get("series") or []) >= 40 and nv.get("ats_pct") is not None, "NVDA's own page: %d weeks, the newest %s with $%.1fbn in dark pools, %s%% of its volume" % (
            len(nv.get("series") or []), nv.get("wk"), (nv.get("ats") or 0) / 1e9, nv.get("ats_pct")))
        c.check(state.get("fingerprint") and len(state.get("kept") or {}) >= 300 and len(state.get("hashes") or {}) >= 9000, "the state holds %d weekly files and %d documents' marks" % (
            len(state.get("kept") or {}), len(state.get("hashes") or {})))
        c.kv.update(stocks=head.get("stocks"), weeks=len(tot), as_of=json.dumps(head.get("as_of")))
    R.light(NAME, FN, ("lambda_function.py", "dp_build.py"), "7101 - dark pools, FINRA's weekly file: first light", L.HEAD_KEY, 880, before, after)


if __name__ == "__main__":
    main()
