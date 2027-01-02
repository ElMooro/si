"""ops 7104 - first light of justhodl-fund-owners. APPLY, once:

  1. the function is the repo's, its schedule is live, Lambda's own retry is 0, the deployed schedule manifest gains it
  2. ONE run of the function, started by hand: it reads the two newest N-PORT archives and the fund census
  3. what it wrote

Run again, it does not start the function a second time. Never use it as a follow-up check.
"""
from pathlib import Path
import json
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
sys.path.insert(0, str(ROOT / "aws" / "lambdas" / "justhodl-fund-owners" / "source"))
NAME = "ops_7104_fund_owners_first_light"
FN = "justhodl-fund-owners"


def main():
    import first_light_run as R
    import lambda_function as L

    def after(c):
        head = c.doc_of(L.HEAD_KEY) or {}
        stocks, funds, state = c.doc_of(L.STOCKS_KEY) or {}, c.doc_of(L.FUNDS_KEY) or {}, c.doc_of(L.STATE_KEY) or {}
        t = head.get("totals") or {}
        c.say("period %s; totals %s; run %s s" % (json.dumps(head.get("period")), json.dumps(t), head.get("run_seconds")))
        c.check(head.get("version") == L.B.VERSION and t.get("funds", 0) >= 9000 and len(funds.get("rows") or []) == t.get("funds") and len(stocks.get("rows") or []) == t.get("stocks"),
                "%s funds with $%.1ftn of assets in the headline and in the whole table; %s stocks" % (t.get("funds"), (t.get("net_assets") or 0) / 1e12, t.get("stocks")))
        c.say("dollars in and out: sold $%.0fbn, redeemed $%.0fbn, new money $%.0fbn, reinvested $%.0fbn; by wrapper %s; by management %s" % (
            (t.get("sales") or 0) / 1e9, (t.get("redeem") or 0) / 1e9, (t.get("flow") or 0) / 1e9, (t.get("reinvest") or 0) / 1e9,
            [(g["name"], g["funds"], round(g["flow"] / 1e9, 1)) for g in head.get("by_wrapper") or []], [(g["name"], g["funds"], round(g["flow"] / 1e9, 1)) for g in head.get("by_management") or []]))
        c.say("bought most %s; sold most %s" % ([(x["t"], round(x["net"] / 1e9, 1)) for x in (head.get("boards") or {}).get("bought", [])[:8]], [(x["t"], round(x["net"] / 1e9, 1)) for x in (head.get("boards") or {}).get("sold", [])[:8]]))
        a = c.doc_of(L.OUT + "/t/AAPL.json") or {}
        c.check(len(a.get("holders") or []) >= 50 and (a.get("summary") or {}).get("funds", 0) >= 1500, "Apple's own page: %s funds hold it, the largest %s" % ((a.get("summary") or {}).get("funds"), ((a.get("holders") or [[None]])[0][0])))
        c.check(state.get("fingerprint") and len(state.get("hashes") or {}) >= 3000, "the state holds the archives' mark and %d documents' marks" % len(state.get("hashes") or {}))
        c.kv.update(funds=t.get("funds"), stocks=t.get("stocks"), net_assets_bn=round((t.get("net_assets") or 0) / 1e9))
    R.light(NAME, FN, ("lambda_function.py", "fo_build.py"), "7104 - registered funds from N-PORT: first light", L.HEAD_KEY, 880, None, after)


if __name__ == "__main__":
    main()
