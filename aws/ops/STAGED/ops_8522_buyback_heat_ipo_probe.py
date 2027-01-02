#!/usr/bin/env python3
"""ops 8522 - read only. Buyback heat map, first run 8521: some companies show wild share count swings in years before
they listed (GOOGL -21% in 2000, -29.5% in 2002), and today's market value weights carry them into the S&P 500 and
sector rows. Do FMP's yearly income statements tell a back-filled pre-listing year by its filing date? Prints, for
companies that listed after 1996, each year's period end, filing date, weighted shares and change. Also counts, over
a wider sample, how often filing comes more than 400 days after the period end. No key or link is printed."""
from pathlib import Path
import json
import sys
import time
import urllib.parse
import urllib.request
from datetime import date

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
NAME = "ops_8522_buyback_heat_ipo_probe"
LISTED_LATE = ["GOOGL", "META", "V", "MA", "TSLA", "ABBV", "PM", "UBER", "PLTR", "AVGO", "NFLX", "CRM", "ISRG", "AMZN", "KHC", "GEV"]
OLD = ["AAPL", "MSFT", "JPM", "XOM", "JNJ", "WMT", "KO", "PG", "IBM", "INTC", "HD", "CSCO"]


def main():
    from ops_report import report
    from managed_secret import managed_secret
    key = managed_secret(("FMP_KEY", "FMP_API_KEY"), ("/justhodl/fmp/api-key",))
    with report(NAME) as r:
        if not key:
            r.fail("no FMP key")
            sys.exit(1)

        def get(sym):
            q = urllib.parse.urlencode({"symbol": sym, "period": "annual", "limit": 40, "apikey": key})
            req = urllib.request.Request("https://financialmodelingprep.com/stable/income-statement?" + q, headers={"User-Agent": "jh-ops"})
            with urllib.request.urlopen(req, timeout=30) as resp:
                return json.loads(resp.read())

        lags = {"late": [], "old": []}
        for group, syms in (("late", LISTED_LATE), ("old", OLD)):
            r.section("%s companies" % ("listed after 1996" if group == "late" else "listed long before 1996"))
            for s in syms:
                try:
                    rows = sorted(get(s), key=lambda x: x.get("date") or "")
                except Exception as e:  # noqa: BLE001
                    r.warn("%s not read: %s" % (s, type(e).__name__))
                    continue
                out, prev = [], None
                for x in rows:
                    d, fd, sh = x.get("date"), x.get("filingDate") or x.get("acceptedDate", "")[:10], x.get("weightedAverageShsOut")
                    try:
                        lag = (date.fromisoformat(fd[:10]) - date.fromisoformat(d)).days
                    except Exception:  # noqa: BLE001
                        lag = None
                    ch = round(100 * (sh / prev - 1), 1) if sh and prev else None
                    out.append("%s f%s lag %s sh %s ch %s" % (d, fd, lag, sh, ch))
                    if lag is not None:
                        lags[group].append((lag, ch, s, d))
                    prev = sh or prev
                r.log("%s: %s" % (s, " | ".join(out)[:3000]))
                time.sleep(0.3)
        r.section("filing lag summary")
        for g, L in lags.items():
            late = [x for x in L if x[0] > 400]
            r.log("%s: %d rows, %d filed >400 days after period end: %s" % (g, len(L), len(late), "; ".join("%s %s lag %s ch %s" % (x[2], x[3], x[0], x[1]) for x in late[:60])))
        r.ok("probe done")


if __name__ == "__main__":
    main()
