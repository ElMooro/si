"""ops 7117 - first light of justhodl-etf-assets. APPLY, once:

  1. the function is the repo's, its schedule is live, Lambda's own retry is 0, the deployed schedule manifest gains it
  2. ONE run of the function, started by hand: it asks FMP for its description of every US-listed fund (about 7,450
     small documents, sixteen a second) and keeps the first day of the ledger
  3. what it kept

Run again, it does not start the function a second time. Never use it as a follow-up check.
"""
from pathlib import Path
import json
import re
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
sys.path.insert(0, str(ROOT / "aws" / "lambdas" / "justhodl-etf-assets" / "source"))
NAME = "ops_7117_etf_assets_first_light"
FN = "justhodl-etf-assets"
ALLOWED = {"issuer", "asset_class", "expense_ratio", "inception", "holdings", "domicile", "name", "nav_currency", "aum", "nav", "read_by_fmp", "grain", "fine", "seen"}


def main():
    import first_light_run as R
    import lambda_function as L

    def after(c):
        man = c.doc_of(L.MANIFEST) or {}
        c.say(json.dumps({k: v for k, v in man.items() if k != "note"})[:1800])
        ok200 = (man.get("answers") or {}).get("status 200", 0)
        c.check(man.get("version") == L.B.VERSION and ok200 >= 0.9 * max(1, man.get("asked", 0)) and man.get("refused_too_many", 0) < 5,
                "FMP answered for %s of %s funds in %s s; told 'too many requests' %s times" % (ok200, man.get("asked"), man.get("run_seconds"), man.get("refused_too_many")))
        ledger = (c.doc_of(L.LEDGER) or {}).get("funds") or {}
        info = (c.doc_of(L.INFO) or {}).get("funds") or {}
        with_rows = {t: f for t, f in ledger.items() if f.get("rows")}
        days = {}
        for f in with_rows.values():
            days[f["rows"][0][0]] = days.get(f["rows"][0][0], 0) + 1
        c.check(len(with_rows) >= 5500 and len(info) >= 7000, "the ledger's first day: %d funds, $%.2ftn of net assets given finely; %d funds described; the sessions the readings are dated on: %s" % (
            len(with_rows), sum(f["rows"][0][3] for f in with_rows.values()) / 1e12, len(info), dict(sorted(days.items(), reverse=True)[:4])))
        coarse = [t for t, d in info.items() if not d.get("fine") and t in with_rows]
        extra = sorted({k for d in info.values() for k in d} - ALLOWED)
        c.check(not coarse and not extra and not re.search(r'"(cusip|isin|sedol|figi|lei)"', json.dumps(info), re.I),
                "no rounded figure made a row (%d), and a description holds the named fields only (%s)" % (len(coarse), extra or "none other"))
        for t in ("SCHD", "JEPI", "RDVY", "VOO", "FBND"):
            d = info.get(t) or {}
            c.say("  %-5s %s | rows %s" % (t, {k: d.get(k) for k in ("issuer", "asset_class", "aum", "nav", "read_by_fmp", "fine")}, (ledger.get(t) or {}).get("rows")))
        c.check("VOO" not in with_rows and "SCHD" in with_rows, "Vanguard's rounded month-end figure is described and not a row; Schwab's daily figure is a row")
        c.say("rounded at the issuer: $%.2ftn (%s)" % ((man.get("net_assets_given_rounded") or 0) / 1e12, {k: round(v / 1e9, 1) for k, v in list((man.get("rounded_by_issuer") or {}).items())[:6]}))
        c.kv.update(funds=len(with_rows), described=len(info), seconds=man.get("run_seconds"))
    R.light(NAME, FN, ("lambda_function.py", "ea_build.py"), "7117 - every US fund's net assets and description from FMP: first light", L.MANIFEST, 890, None, after)


if __name__ == "__main__":
    main()
