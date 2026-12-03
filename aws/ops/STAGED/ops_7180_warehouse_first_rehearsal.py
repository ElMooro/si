#!/usr/bin/env python3
"""ops 7180 - REHEARSAL of stand-in 1.5.0's mode "first" (the warehouse first, Massive only for what it does not hold),
on the runner, through the installed door, over the live bucket and the real network.

Khalid, 2026-12-02: "Now rewire the engines to the new sources instead of massive and keep working so that we can
cancel massive subscription as soon as you are done".

READ-ONLY.  No function is invoked, nothing is written, the switch object is not touched: the mode is set for this
process only.  Every kind of request the fleet makes is asked once; the report says which the warehouse answered
(Massive not asked) and which still went to Massive - the leftovers the cancellation would take away.
"""
from datetime import datetime, timedelta, timezone
from pathlib import Path
import json
import os
import re
import sys
import time
import urllib.error
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
NAME = "ops_7180_warehouse_first_rehearsal"
_MASK = [(re.compile(r"(api_?key=|apikey=|token=|Bearer\s+)[^&\s\"']*", re.I), r"\1***"), (re.compile(r"[\w.+-]+\x40[\w-]+\.[\w.-]+"), "***")]


def clean(text):
    text = str(text)
    for pat, rep in _MASK:
        text = pat.sub(rep, text)
    return text


def main():
    import boto3
    from ops_report import report
    import massive_standin as MS
    ssm = boto3.client("ssm", region_name="us-east-1")
    fails = []
    with report(NAME) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(clean(text)[:1600])
            if not ok:
                fails.append(text)
            return ok

        now = datetime.now(timezone.utc)
        r.heading("7180 - warehouse first: which requests the warehouse answers and which still reach Massive (read-only), %s" % now.isoformat(timespec="minutes"))
        check(MS.VERSION == "1.7.0" and "first" in MS.MODES, "the module on the runner is stand-in %s" % MS.VERSION)
        key = ssm.get_parameter(Name="/justhodl/massive-api-key", WithDecryption=True)["Parameter"]["Value"]
        real_open = urllib.request.OpenerDirector.open
        reached = []

        def counted(self, fullurl, data=None, timeout=None):
            url = fullurl.full_url if isinstance(fullurl, urllib.request.Request) else str(fullurl)
            if "api.polygon.io" in url or "api.massive.com" in url:
                reached.append(url)
                time.sleep(1.2)
            return real_open(self, fullurl, data, timeout) if timeout is not None else real_open(self, fullurl, data)

        d0, d1 = (now - timedelta(days=30)).date().isoformat(), now.date().isoformat()
        yday = MS._day_before_new_yorks(now)
        while yday.weekday() >= 5:
            yday -= timedelta(days=1)
        api = "https://api.polygon.io"
        asks = [
            ("a stock's daily bars", "/v2/aggs/ticker/AAPL/range/1/day/%s/%s?adjusted=true&sort=asc&limit=5000" % (d0, d1), True),
            ("a stock's previous close", "/v2/aggs/ticker/MSFT/prev?adjusted=true", True),
            ("a stock's bars as traded", "/v2/aggs/ticker/KO/range/1/day/%s/%s?adjusted=false&limit=5" % (yday, yday), True),
            ("a stock's monthly bars", "/v2/aggs/ticker/SPY/range/1/month/2015-01-01/%s?adjusted=true&sort=desc&limit=5000" % d1, True),
            ("the whole market's day", "/v2/aggs/grouped/locale/us/market/stocks/%s?adjusted=true" % yday, True),
            ("one stock's snapshot", "/v2/snapshot/locale/us/markets/stocks/tickers/NVDA", True),
            ("a currency pair's bars", "/v2/aggs/ticker/C:EURUSD/range/1/day/%s/%s" % (d0, d1), True),
            ("a coin's bars", "/v2/aggs/ticker/X:BTCUSD/range/1/day/%s/%s" % (d0, d1), True),
            ("an index's bars", "/v2/aggs/ticker/I:SPX/range/1/day/%s/%s" % (d0, d1), True),
            ("the coins' whole-market day", "/v2/aggs/grouped/locale/global/market/crypto/%s" % (now - timedelta(days=2)).date().isoformat(), True),
            ("the list of stocks", "/v3/reference/tickers?market=stocks&active=true&limit=100", True),
            ("a company's details", "/v3/reference/tickers/JPM", True),
            ("a ticker's dividends", "/v3/reference/dividends?ticker=KO&limit=50", True),
            ("a ticker's splits", "/v3/reference/splits?ticker=NVDA&limit=50", True),
            ("related companies", "/v1/related-companies/AAPL", True),
            ("the newest news", "/v2/reference/news?limit=50&order=desc&sort=published_utc", True),
            ("one ticker's news", "/v2/reference/news?ticker=AAPL&limit=8&order=desc&sort=published_utc", True),
            ("five-minute bars", "/v2/aggs/ticker/AAPL/range/5/minute/%s/%s?limit=50" % (yday, yday), False),
            ("weekly bars", "/v2/aggs/ticker/AAPL/range/1/week/%s/%s" % (d0, d1), False),
            ("an option chain", "/v3/snapshot/options/AAPL?limit=5", False),
            ("option contracts", "/v3/reference/options/contracts?underlying_ticker=AAPL&limit=5", False),
            ("ETF Global fund flows", "/etf-global/v1/fund-flows?limit=1", False),
            ("the IPO calendar", "/vX/reference/ipos?limit=1", False),
            ("a ticker nobody keeps", "/v2/aggs/ticker/ZZZZQ/prev", False),
        ]
        os.environ["MASSIVE_STANDIN_MODE"] = "first"
        MS.uninstall()
        urllib.request.OpenerDirector.open = counted
        MS.install()
        ours, theirs, wrong = [], [], []
        try:
            r.section("every kind of request, asked once in mode first")
            for label, path, expect in asks:
                del reached[:]
                req = urllib.request.Request(api + path, headers={"Authorization": "Bearer " + key, "User-Agent": "JustHodl-ops/1.0"})
                try:
                    with urllib.request.urlopen(req, timeout=40) as resp:
                        d = json.loads(resp.read())
                    res = d.get("results") if "results" in d else (d.get("ticker") or d.get("tickers"))
                    n = len(res) if isinstance(res, list) else (1 if res else 0)
                    by_us = not reached                      # the door never let the request out
                    who = ("the warehouse (%s)" % ((d.get("stand_in") or {}).get("source") or "the file as the bank keeps it")) if by_us else "Massive"
                except urllib.error.HTTPError as e:
                    n, who, by_us = 0, "Massive refused (HTTP %s)" % e.code, False
                (ours if by_us else theirs).append(label)
                if by_us != expect:
                    wrong.append(label)
                r.log(clean("   %-28s -> %-58s rows %-6s Massive asked: %s%s" % (label, who[:58], n, "yes" if reached else "no", "" if by_us == expect else "   <-- NOT AS EXPECTED")))
            r.section("an evidence lane's request (told by its User-Agent) in mode first and in mode off: Massive's own answer, never the warehouse's")
            bars = api + asks[0][1]
            for how in ("first", "off"):
                os.environ["MASSIVE_STANDIN_MODE"] = how
                for agent in MS.EVIDENCE_AGENTS:
                    del reached[:]
                    with urllib.request.urlopen(urllib.request.Request(bars, headers={"Authorization": "Bearer " + key, "User-Agent": agent}), timeout=40) as resp:
                        d = json.loads(resp.read())
                    ok = bool(reached) and "stand_in" not in d and len(d.get("results") or []) > 5
                    if not ok:
                        wrong.append("%s in %s" % (agent, how))
                    r.log(clean("   mode %-5s %-34s -> %s (Massive asked: %s, rows %d)" % (how, agent, "Massive's own bytes" if ok else "NOT AS EXPECTED", "yes" if reached else "no", len(d.get("results") or []))))
                del reached[:]
                with urllib.request.urlopen(urllib.request.Request(bars, headers={"Authorization": "Bearer " + key, "User-Agent": "JustHodl-ops/1.0"}), timeout=40) as resp:
                    d = json.loads(resp.read())
                if reached or "stand_in" not in d:
                    wrong.append("an ordinary request in %s" % how)
                r.log("   mode %-5s an ordinary request          -> %s" % (how, "the warehouse" if not reached and "stand_in" in d else "NOT AS EXPECTED"))
        finally:
            MS.uninstall()
            urllib.request.OpenerDirector.open = real_open
            os.environ.pop("MASSIVE_STANDIN_MODE", None)
        r.log("answered by the warehouse, Massive not asked (%d): %s" % (len(ours), ", ".join(ours)))
        r.log("still reaching Massive (%d) - what the cancellation would take away: %s" % (len(theirs), ", ".join(theirs)))
        check(not wrong, "each kind went where it was expected to go (not as expected: %s)" % wrong)
        (r.ok if not fails else r.fail)("clean" if not fails else "%d checks failed" % len(fails))
    return 1 if fails else 0


if __name__ == "__main__":
    sys.exit(main())
