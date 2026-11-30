"""ops 7105 - first light of justhodl-ownership-feed. APPLY, once:

  1. the function is the repo's, its schedule is live, Lambda's own retry is 0, the deployed schedule manifest gains it
  2. the stakes bank has its months, the insider document is on file
  3. ONE run of the function, started by hand
  4. what it wrote

Run again, it does not start the function a second time. Never use it as a follow-up check.
"""
from pathlib import Path
import json
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
sys.path.insert(0, str(ROOT / "aws" / "lambdas" / "justhodl-ownership-feed" / "source"))
NAME = "ops_7105_ownership_feed_first_light"
FN = "justhodl-ownership-feed"


def main():
    import first_light_run as R
    import lambda_function as L

    def before(c):
        c.r.section("What it reads")
        man, ins = c.doc_of(L.STAKES_MANIFEST) or {}, c.doc_of(L.INSIDERS_KEY) or {}
        c.say("stakes bank: %s filings over %s months, through %s (written %s); insider document: %d trades, written %s" % (
            man.get("filings"), len(man.get("months") or {}), man.get("through"), man.get("generated_at"), len(ins.get("transactions") or []), ins.get("generated_at")))
        if (man.get("filings") or 0) < 5000 or not ins.get("transactions"):
            c.stop("the stakes bank or the insider document is not on file: nothing is run")

    def after(c):
        head, feed, stocks = c.doc_of(L.HEAD_KEY) or {}, c.doc_of(L.FEED_KEY) or {}, c.doc_of(L.STOCKS_KEY) or {}
        n = head.get("counts") or {}
        c.say("as of %s; counts %s; run %s s" % (json.dumps(head.get("as_of")), json.dumps(n), head.get("run_seconds")))
        c.check(head.get("version") == L.B.VERSION and n.get("stake_filings", 0) >= 1500 and len(feed.get("stakes") or []) == n.get("stake_filings") and len(feed.get("insiders") or []) == n.get("insider_buys", 0) + n.get("insider_sells", 0)
                and len(stocks.get("rows") or []) == head.get("stocks"), "%s stake filings and %s insider trades in the headline and in the feed; %s stocks" % (
                    n.get("stake_filings"), n.get("insider_buys", 0) + n.get("insider_sells", 0), head.get("stocks")))
        b = head.get("boards") or {}
        c.say("new activist stakes: %s" % [(x["filed"], x["filer"][:26], x["t"] or x["company"][:20], x["pct"]) for x in (b.get("new_activist") or [])[:8]])
        c.say("clusters: %s" % [(x["t"], x["buyers"], round(x["bought"] / 1e6, 1)) for x in (b.get("clusters") or [])[:8]])
        c.kv.update(stake_filings=n.get("stake_filings"), insider_trades=n.get("insider_buys", 0) + n.get("insider_sells", 0), stocks=head.get("stocks"))
    R.light(NAME, FN, ("lambda_function.py", "of_build.py"), "7105 - stakes and insiders, one feed: first light", L.HEAD_KEY, 280, before, after)


if __name__ == "__main__":
    main()
