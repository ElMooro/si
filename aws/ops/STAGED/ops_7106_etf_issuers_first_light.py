"""ops 7106 - first light of justhodl-etf-issuers. APPLY, once:

  1. the function is the repo's, its schedule is live, Lambda's own retry is 0, the deployed schedule manifest gains it
  2. ONE run of the function, started by hand: it asks ten issuers for their funds' holdings (Vanguard's month-ends
     last, as far as its time reaches; the rest at the next runs)
  3. what it kept

Run again, it does not start the function a second time. Never use it as a follow-up check.
"""
from pathlib import Path
import json
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
sys.path.insert(0, str(ROOT / "aws" / "lambdas" / "justhodl-etf-issuers" / "source"))
NAME = "ops_7106_etf_issuers_first_light"
FN = "justhodl-etf-issuers"


def main():
    import first_light_run as R
    import lambda_function as L

    def after(c):
        man, state = c.doc_of(L.MANIFEST) or {}, c.doc_of(L.STATE) or {}
        for src, rep in (man.get("sources") or {}).items():
            c.say("%-12s %s" % (src, json.dumps(rep)))
        on = man.get("on_file") or {}
        c.say("on file: %s" % json.dumps(on)[:1500])
        c.check(man.get("dry_run") is False and on.get("funds", 0) >= 500 and len(on.get("by_issuer") or {}) >= 8, "%s funds' holdings are kept, from %d issuers: %s; run %s s" % (
            on.get("funds"), len(on.get("by_issuer") or {}), on.get("by_issuer"), man.get("run_seconds")))
        what = on.get("by_what_a_line_is_usd") or {}
        c.check(what.get("Equity", 0) > 1e12 and sum(v for k, v in what.items() if k.startswith("Fixed Income")) > 1e11, "every asset class: stocks $%.2ftn, bonds $%.2ftn, cash $%.1fbn" % (
            what.get("Equity", 0) / 1e12, sum(v for k, v in what.items() if k.startswith("Fixed Income")) / 1e12, what.get("Cash", 0) / 1e9))
        spy = c.doc_of(L.HOLDINGS % "SPY") or {}
        c.check(spy.get("n", 0) >= 480 and spy.get("place") == "price" and not [k for row in spy.get("rows") or [] for k in row if L.E.DROP.search(k)],
                "SPY as kept: %s lines as of %s from %s, no identifier column" % (spy.get("n"), spy.get("as_of"), spy.get("source")))
        c.check(len(state.get("have") or {}) == on.get("funds"), "the state lists the %d funds on file" % len(state.get("have") or {}))
        c.kv.update(funds=on.get("funds"), issuers=len(on.get("by_issuer") or {}), newest=on.get("newest_day"))
    R.light(NAME, FN, ("lambda_function.py", "ei_parse.py"), "7106 - ten more issuers' holdings, every asset class: first light", L.MANIFEST, 890, None, after)


if __name__ == "__main__":
    main()
