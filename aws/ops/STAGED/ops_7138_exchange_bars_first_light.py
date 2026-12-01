"""ops 7138 - first light of justhodl-exchange-bars. APPLY, once:

  1. the function is the repo's, its schedule is live, Lambda's own retry is 0, the deployed schedule manifest gains it
  2. ONE run of the function, started by hand: it asks FMP about thirty light requests for the history of the coins and
     crosses the price bank does not keep, and writes their finished days under data/warm/exchange-bars/
  3. what it kept, and the stand-in for Massive answering X:BTCUSD and C:AUDJPY from it

Run again, it does not start the function a second time. Never use it as a follow-up check.
"""
from datetime import datetime, timedelta, timezone
from pathlib import Path
import json
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
sys.path.insert(0, str(ROOT / "aws" / "lambdas" / "justhodl-exchange-bars" / "source"))
NAME = "ops_7138_exchange_bars_first_light"
FN = "justhodl-exchange-bars"


def main():
    import first_light_run as R
    import lambda_function as L
    import massive_standin as MS

    def after(c):
        man = c.doc_of(L.MANIFEST) or {}
        syms = man.get("symbols") or {}
        c.say(json.dumps({k: v for k, v in man.items() if k not in ("symbols", "what")})[:900])
        for s, rec in syms.items():
            c.say("  %-8s %s" % (s, json.dumps(rec)))
        kept = [s for s, v in syms.items() if v.get("days")]
        left = [s for s, v in syms.items() if v.get("left_to_the_price_bank")]
        bad = {s: v.get("not_read") or v.get("refused") or v.get("waiting") for s, v in syms.items() if v.get("not_read") or v.get("refused") or v.get("waiting")}
        c.check(man.get("version") == L.B.VERSION and len(kept) + len(left) == len(L.B.SYMBOLS) and not bad,
                "every symbol is kept (%d) or left to the price bank (%d: %s); not read or refused: %s" % (len(kept), len(left), left, bad))
        now = datetime.now(timezone.utc)
        for s in kept:
            doc = c.doc_of(L.ROOT + s + ".json.gz")
            ok = isinstance(doc, list) and len(doc) == syms[s]["days"] and doc[0]["date"] == syms[s]["newest"] and doc[0]["date"] < now.date().isoformat() \
                and set(doc[0]) <= {"date", "open", "high", "low", "close", "volume"}
            if not ok:
                c.check(False, "%s: the document is not what the manifest says" % s)
        c.check(True, "each kept document holds the days its manifest line says, newest first, the day still running left out")
        a, b = (now - timedelta(days=12)).date().isoformat(), now.date().isoformat()
        for t in ("X:BTCUSD", "X:ETHUSD", "C:AUDJPY"):
            raw = MS.stand_in("https://api.polygon.io/v2/aggs/ticker/%s/range/1/day/%s/%s?adjusted=true&sort=asc&limit=5000" % (t, a, b))
            d = json.loads(raw) if raw else None
            c.check(bool(d) and len(d["results"]) >= 7, "the stand-in for Massive answers %s from it: %s bars, the last %s" % (
                t, d and len(d["results"]), d and (datetime.fromtimestamp(d["results"][-1]["t"] / 1000, timezone.utc).date().isoformat(), d["results"][-1]["c"])))
        c.kv.update(kept=len(kept), left=len(left), requests=(man.get("last_run") or {}).get("fmp_requests"))
    R.light(NAME, FN, ("lambda_function.py", "xb_build.py"), "7138 - coins and currency crosses from FMP: first light", L.MANIFEST, 230, None, after)


if __name__ == "__main__":
    main()
