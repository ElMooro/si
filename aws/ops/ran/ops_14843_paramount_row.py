#!/usr/bin/env python3
"""ops 14843 - the watchlist's own quote for listings whose ticker changed, asked the way the page now asks (exchange:new ticker), and the live page's code"""
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import json
import sys
import time
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402
P = "https://justhodl-data-proxy.raafouis.workers.dev"
H = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/131 Safari/537.36 jh-ops", "Origin": "https://justhodl.ai", "Referer": "https://justhodl.ai/"}
VEN = ("NASDAQ", "NYSE", "AMEX", "CBOE")


def text(u):
    with urllib.request.urlopen(urllib.request.Request(u, headers=H), timeout=60) as x:
        return x.read().decode()


def main():
    with report("ops_14843_paramount_row") as r:
        r.heading("ops 14843 - quotes under the new tickers")
        r.log("page code live: %s" % ("TCH[ut]) return id.slice" in text("https://justhodl.ai/jh-tv-watchlist.js?v=%d" % time.time())))
        S = "https://justhodl-dashboard-live.s3.us-east-1.amazonaws.com/data/"
        ren = json.loads(text(S + "ticker-changes.json"))["renamed"]
        ids = sorted({x for li in json.loads(text(S + "tv-watchlists.json"))["lists"] for x in li["symbols"]})
        new = [x.split(":")[0] + ":" + ren[x.split(":")[1]]["to"] for x in ids if x.count(":") == 1 and x.split(":")[0] in VEN and x.split(":")[1] in ren]

        def one(s):
            try:
                q = json.loads(text(P + "/quote?ids=" + s))["quotes"].get(s) or {}
                return s, q.get("last"), q.get("last_date"), q.get("mom_pct"), q.get("yoy_pct")
            except Exception as e:  # noqa: BLE001
                return s, None, "", type(e).__name__, None
        with ThreadPoolExecutor(3) as ex:
            got = list(ex.map(one, new))
        for g in got:
            r.log("%s last %s on %s, month %s, year %s" % g)
        old = [g[0] for g in got if str(g[2]) < "2026-12-10"]
        r.log("current %d of %d; behind %s" % (len(got) - len(old), len(got), old))
    return 0


if __name__ == "__main__":
    sys.exit(main())
