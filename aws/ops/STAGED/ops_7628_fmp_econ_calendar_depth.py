#!/usr/bin/env python3
"""ops 7628 - READ ONLY: how far back FMP's economic calendar keeps actual and consensus figures.

Khalid, 2026-12-12: "Keep working on features and ideas from bloomberg or top platforms". A Bloomberg-style economic
surprise index (actual against consensus, by country) needs the calendar's history. This asks one week in each of
several years and counts the rows that carry both an actual and an estimate, by country. Nothing is written. No key
is logged. The probe records what it finds and ends green; it fails only when it cannot run.
"""
from collections import Counter
from pathlib import Path
import json
import sys
import time
import urllib.parse
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
NAME = "ops_7628_fmp_econ_calendar_depth"
WEEKS = [("1998-03-02", "1998-03-08"), ("2003-03-03", "2003-03-09"), ("2008-03-03", "2008-03-09"), ("2012-03-05", "2012-03-11"),
         ("2015-03-02", "2015-03-08"), ("2018-03-05", "2018-03-11"), ("2021-03-01", "2021-03-07"), ("2024-03-04", "2024-03-10"),
         ("2026-11-02", "2026-11-08")]


def main():
    from managed_secret import managed_secret
    from ops_report import report
    key = managed_secret(("FMP_KEY", "FMP_API_KEY"), ("/justhodl/fmp/api-key",))
    with report(NAME) as r:
        if not key:
            r.fail("no FMP key found")
            return 1
        ran = 0
        for a, b in WEEKS:
            url = "https://financialmodelingprep.com/stable/economic-calendar?from=%s&to=%s&apikey=%s" % (a, b, urllib.parse.quote(key))
            try:
                with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": "JustHodl-ops/1.0"}), timeout=40) as resp:
                    data = json.loads(resp.read())
            except Exception as e:  # noqa: BLE001
                r.ok("%s..%s: request failed, %s" % (a, b, type(e).__name__))
                continue
            ran += 1
            if not isinstance(data, list):
                r.ok("%s..%s: not a list, %s" % (a, b, str(data)[:160]))
                continue
            both = [x for x in data if isinstance(x, dict) and x.get("actual") is not None and x.get("estimate") is not None]
            by = Counter(str(x.get("country")) for x in both)
            us = sorted({str(x.get("event"))[:50] for x in both if str(x.get("country")) == "US"})[:12]
            r.ok("%s..%s: %d rows, %d with actual and estimate; by country %s; US events %s" % (a, b, len(data), len(both), dict(by.most_common(10)), us))
            if data:
                r.ok("  fields: %s" % sorted(data[0].keys()))
            time.sleep(1.5)
        if not ran:
            r.fail("no request answered")
            return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
