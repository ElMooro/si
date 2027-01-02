#!/usr/bin/env python3
"""ops 7689 - READ-ONLY probe: OCC (Options Clearing Corporation) free volume statistics, for an OCC provider page.

Khalid, 2026-12-12: every provider's data under its own provider. The OCC entry keeps no usable store (the old scrape of
theocc.com writes nothing). This probe looks at OCC's public market data pages and download endpoints to find a daily or
monthly volume history (contracts by product: equity, index, ETF, futures; calls and puts) that a bank can keep.
Records status, size and first lines only; writes nothing.
"""
from pathlib import Path
import re
import sys
import time
import urllib.request
import urllib.error

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7689_occ_probe"
UA = {"User-Agent": "Mozilla/5.0 (JustHodl research)", "Accept": "*/*"}

URLS = [
    "https://www.theocc.com/market-data/market-data-reports/volume-and-open-interest/historical-volume-statistics",
    "https://www.theocc.com/market-data/market-data-reports/volume-and-open-interest/daily-volume-statistics",
    "https://www.theocc.com/market-data/market-data-reports/volume-and-open-interest/monthly-weekly-volume-statistics",
    "https://www.theocc.com/market-data/market-data-reports/volume-and-open-interest/volume-query",
    "https://marketdata.theocc.com/volume-query?reportDate=20261210&format=csv&volumeQueryType=O&symbolType=ALL&symbol=&reportType=D&accountType=ALL&productKind=ALL&porc=BOTH",
    "https://marketdata.theocc.com/volume-query?reportDate=20261201&format=csv&volumeQueryType=O&symbolType=ALL&symbol=&reportType=M&accountType=ALL&productKind=ALL&porc=BOTH",
    "https://marketdata.theocc.com/volume-query?reportDate=20000103&format=csv&volumeQueryType=O&symbolType=ALL&symbol=&reportType=D&accountType=ALL&productKind=ALL&porc=BOTH",
    "https://marketdata.theocc.com/daily-volume-totals?reportDate=20261210&format=csv",
    "https://marketdata.theocc.com/mdapi/daily-volume-totals?report_date=2026-12-10",
    "https://marketdata.theocc.com/historical-volume?format=csv",
    "https://marketdata.theocc.com/mdapi/historical-volume-statistics",
    "https://marketdata.theocc.com/series-search?symbolType=U&symbol=SPY",
    "https://marketdata.theocc.com/mdapi/download-links",
]


def get(url):
    t = time.time()
    try:
        with urllib.request.urlopen(urllib.request.Request(url, headers=UA), timeout=60) as r:
            return r.status, r.read(3_000_000), time.time() - t, r.headers.get("Content-Type")
    except urllib.error.HTTPError as e:
        return e.code, e.read()[:400], time.time() - t, None
    except Exception as e:  # noqa: BLE001
        return None, str(e)[:200].encode(), time.time() - t, None


def main():
    from ops_report import report
    with report(NAME) as r:
        r.heading("ops 7689 - OCC volume statistics probe")
        for u in URLS:
            st, b, sec, ct = get(u)
            r.section(u[:140])
            r.log("status %s, %d bytes, %.1f s, type %s" % (st, len(b), sec, ct))
            txt = b.decode("utf-8", "replace")
            if ct and "html" in ct:
                links = sorted(set(re.findall(r'(?:href|src|data-url|url)\s*[=:]\s*["\']([^"\']+)["\']', txt)))
                keep = [x for x in links if re.search(r"(?i)volume|download|csv|xls|mdapi|api|historical|statistic", x)]
                r.log("links of interest (%d): %s" % (len(keep), keep[:60]))
                apis = sorted(set(re.findall(r'https?://[a-z.]*theocc\.com/[A-Za-z0-9_/\-\.?=&]+', txt)))
                r.log("theocc urls in page (%d): %s" % (len(apis), apis[:60]))
            else:
                lines = txt.splitlines()
                r.log("lines %d; first lines:" % len(lines))
                for ln in lines[:12]:
                    r.log("  " + ln[:300])
            time.sleep(1.5)
    return 0


if __name__ == "__main__":
    sys.exit(main())
