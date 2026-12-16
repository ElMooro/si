#!/usr/bin/env python3
"""ops 8740 - read-only probe for the chart's top market band (justhodl-top-band).

Khalid, 2026-12-16 18:02 UTC: a small moving band at the top of the chart with world indexes, DXY, BTP-Bund, ICE BofA
semi-annual yield to worst, fails, top movers, ETF flows, the day's auction grade, the 4-week bill, SOFR, the Fed's
balance sheet and its Treasury buying, US 2y/10y/30y; 18:03: plus top industry indexes such as KBW banks, flashing the
biggest movers. Before the engine is written: which live quote source answers each symbol from a runner (FMP batch quote,
Yahoo chart) and what the site's resolver serves for the FRED lines. Prints no key or link.
"""
from pathlib import Path
import json, sys, time, urllib.parse, urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
NAME = "ops_8740_top_band_probe"
RESOLVER = "https://justhodl-data-proxy.raafouis.workers.dev"
SYMS = ["^GSPC", "^HSI", "^N225", "^FTSE", "^FCHI", "^IBEX", "^AEX", "EEM", "FM", "FRDM", "DX-Y.NYB", "^BKX", "^KRX", "^SOX",
        "^DJT", "^NDX", "^DJI", "^RUT", "^NBI", "^HGX", "^XOI", "^HUI", "^UTY", "^XAU", "^TNX", "^TYX", "^FVX", "2YY=F", "^IRX", "^VIX"]
FRED = ["DTB4WK", "SOFR", "WALCL", "DGS2", "DGS10", "DGS30", "BAMLH0A0HYM2SYTW", "BAMLH0A3HYCSYTW", "DGS1MO"]
UA = {"User-Agent": "Mozilla/5.0 (JustHodl top band probe)"}


def get(url, timeout=25):
    return json.loads(urllib.request.urlopen(urllib.request.Request(url, headers=UA), timeout=timeout).read())


def main():
    from ops_report import report
    from managed_secret import managed_secret
    key = managed_secret(("FMP_KEY", "FMP_API_KEY"), ("/justhodl/fmp/api-key",))
    with report(NAME) as r:
        r.heading("ops 8740 - top band sources probe")
        r.section("FMP batch quote (one call)")
        try:
            t0 = time.time()
            rows = get("https://financialmodelingprep.com/stable/batch-quote?symbols=%s&apikey=%s" % (urllib.parse.quote(",".join(SYMS)), key))
            r.ok("answered %d rows in %.1fs" % (len(rows), time.time() - t0))
            for q in rows:
                r.log("FMP %s price=%s chg%%=%s prev=%s ts=%s name=%s" % (q.get("symbol"), q.get("price"), q.get("changePercentage"), q.get("previousClose"), q.get("timestamp"), (q.get("name") or "")[:40]))
            missing = sorted(set(SYMS) - {q.get("symbol") for q in rows})
            r.log("FMP missing: %s" % missing)
        except Exception as e:
            r.log("FMP batch-quote error %s" % type(e).__name__)
        r.section("FMP batch index quotes")
        try:
            rows = get("https://financialmodelingprep.com/stable/batch-index-quotes?short=false&apikey=%s" % key)
            have = {q.get("symbol"): q for q in rows}
            r.ok("index list %d rows" % len(rows))
            for s in SYMS:
                if s in have:
                    q = have[s]
                    r.log("IDX %s price=%s chg%%=%s prev=%s ts=%s" % (s, q.get("price"), q.get("changePercentage"), q.get("previousClose"), q.get("timestamp")))
        except Exception as e:
            r.log("FMP batch-index-quotes error %s" % type(e).__name__)
        r.section("Yahoo chart per symbol (range 3mo, daily)")
        for s in SYMS:
            try:
                t0 = time.time()
                d = get("https://query1.finance.yahoo.com/v8/finance/chart/%s?range=3mo&interval=1d" % urllib.parse.quote(s))
                res = (d.get("chart") or {}).get("result") or []
                m = res[0]["meta"] if res else {}
                closes = [c for c in ((res[0].get("indicators") or {}).get("quote") or [{}])[0].get("close") or [] if c is not None] if res else []
                r.ok("YF %s px=%s prev=%s time=%s state=%s n=%d %.1fs name=%s" % (s, m.get("regularMarketPrice"), m.get("chartPreviousClose") or m.get("previousClose"),
                     m.get("regularMarketTime"), m.get("marketState"), len(closes), time.time() - t0, (m.get("shortName") or m.get("longName") or "")[:40]))
            except Exception as e:
                r.log("YF %s error %s" % (s, type(e).__name__))
            time.sleep(0.2)
        r.section("Yahoo spark (one call, 20 symbols)")
        try:
            d = get("https://query1.finance.yahoo.com/v7/finance/spark?symbols=%s&range=1d&interval=5m" % urllib.parse.quote(",".join(SYMS[:20])))
            res = (d.get("spark") or {}).get("result") or []
            r.ok("spark answered %d" % len(res))
            for x in res[:20]:
                m = ((x.get("response") or [{}])[0] or {}).get("meta") or {}
                r.log("SPARK %s px=%s prev=%s" % (x.get("symbol"), m.get("regularMarketPrice"), m.get("chartPreviousClose") or m.get("previousClose")))
        except Exception as e:
            r.log("spark error %s" % type(e).__name__)
        r.section("FRED lines through the site's resolver")
        for sid in FRED:
            try:
                d = get(RESOLVER + "/series?id=" + urllib.parse.quote("FRED:" + sid), 60)
                obs = [o for o in d.get("obs") or [] if o and o[1] is not None]
                r.ok("%s n=%d last=%s prev=%s name=%s" % (sid, len(obs), obs[-1] if obs else None, obs[-2] if len(obs) > 1 else None, (d.get("name") or "")[:70]))
            except Exception as e:
                r.log("%s error %s" % (sid, type(e).__name__))


if __name__ == "__main__":
    main()
    sys.exit(0)
