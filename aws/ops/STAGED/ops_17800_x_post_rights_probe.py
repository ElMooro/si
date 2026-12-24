#!/usr/bin/env python3
"""ops 17800 - Post to X, first look (Khalid Dec 24 21:49 UTC: "a feature of you can view and post charts on x").

  A. the list of FRED series that need their owner's permission before they are published (ids only -> data/x-post/fred-rights.json)
  B. what /series says about a FRED and a Coin Metrics series (which fields name the source)
Posts nothing anywhere; prints no keys."""
from pathlib import Path
import json
import sys
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "scripts"))
PROXY = "https://justhodl-data-proxy.raafouis.workers.dev"


def main():
    from ops_report import report
    import x_post_fred_rights as X
    fails = 0
    with report("ops_17800_x_post_rights_probe") as r:
        r.section("A. FRED series that need permission")
        try:
            doc = X.main()
            ids = set(doc["ids"])
            r.ok("%d ids written" % doc["count"])
            for s in ("SP500", "DJIA", "NASDAQCOM", "BAMLH0A0HYM2", "VIXCLS", "CSUSHPINSA", "UMCSENT", "DGS10", "UNRATE", "CPIAUCSL", "WALCL", "SOFR", "DCOILWTICO", "BAA10Y", "DTWEXBGS", "T10Y3M", "ICSA", "USREC", "GOLDAMGBD228NLBM", "MORTGAGE30US", "WM2NS"):
                r.log("%s: %s" % (s, "needs permission" if s in ids else "not on the list"))
        except Exception as e:  # noqa: BLE001
            fails += 1
            r.fail("list: %s" % str(e)[:200])
        r.section("B. what a series says about its source")
        for s in ("fred:UNRATE", "fred:DGS10", "lib:coinmetrics/btc.PriceUSD", "lib:coinmetrics/btc.priceusd", "lib:nyfed/sofr", "lib:worldcurves/US10Y"):
            try:
                q = urllib.request.Request(PROXY + "/series?id=" + s, headers={"User-Agent": "Mozilla/5.0 jh-ops"})
                d = json.load(urllib.request.urlopen(q, timeout=60))
                r.log("%s: %s" % (s, json.dumps({k: (v if not isinstance(v, (list, dict)) else "%s of %d" % (type(v).__name__, len(v))) for k, v in d.items()})[:700]))
            except Exception as e:  # noqa: BLE001
                r.log("%s: %s" % (s, repr(e)[:160]))
        r.kv(problems=fails)
    if fails:
        sys.exit(1)


if __name__ == "__main__":
    main()
