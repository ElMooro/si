"""ops 7102 - first light of justhodl-stakes-harvest. APPLY, once:

  1. the function is the repo's, its schedule is live, Lambda's own retry is 0, the deployed schedule manifest gains it
  2. the bank's first fill (ops 7097, on the runner) is whole: nothing left to read
  3. ONE run of the function, started by hand: it reads only what was filed since
  4. what it wrote

Run again, it does not start the function a second time. Never use it as a follow-up check.
"""
from pathlib import Path
import json
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
sys.path.insert(0, str(ROOT / "aws" / "lambdas" / "justhodl-stakes-harvest" / "source"))
NAME = "ops_7102_stakes_harvest_first_light"
FN = "justhodl-stakes-harvest"


def main():
    import first_light_run as R
    import lambda_function as L
    seen = {}

    def before(c):
        c.r.section("The first fill")
        man = c.doc_of(L.MANIFEST) or {}
        seen["filings"] = man.get("filings") or 0
        c.say("the fill's manifest of %s: %s filings kept over %s months, %s left, through %s" % (man.get("generated_at"), man.get("filings"), len(man.get("months") or {}), man.get("left"), man.get("through")))
        if not man or (man.get("left") or 0) > 0 or (man.get("filings") or 0) < 5000:
            c.stop("the first fill is not whole (%s left): finish ops 7097 first. Nothing is run" % man.get("left"))

    def after(c):
        man = c.doc_of(L.MANIFEST) or {}
        state = c.doc_of(L.STATE) or {}
        c.say("manifest: %s" % json.dumps({k: v for k, v in man.items() if k not in ("note", "months", "not_served")})[:900])
        c.check(man.get("dry_run") is False and (man.get("filings") or 0) >= seen["filings"] and not man.get("left"), "the function's own run: %s read now, %s on file, %s left, listed %s since %s; %s s" % (
            man.get("read_now"), man.get("filings"), man.get("left"), man.get("listed"), man.get("listed_since"), man.get("run_seconds")))
        c.check(state.get("through") == man.get("through") and len(state.get("done") or {}) >= seen["filings"], "the state follows: read through %s, %d filings accounted for" % (state.get("through"), len(state.get("done") or {})))
        c.kv.update(filings=man.get("filings"), read_now=man.get("read_now"), through=man.get("through"))
    R.light(NAME, FN, ("lambda_function.py", "sk_parse.py"), "7102 - the Schedule 13D / 13G bank: first light", L.MANIFEST, 880, before, after)


if __name__ == "__main__":
    main()
