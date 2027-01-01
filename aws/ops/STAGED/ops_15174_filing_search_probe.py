"""Read only: how SEC EDGAR full-text search counts hits (totals, whether they cap at 10,000, what aggregations come back), for a monthly
count of words in filings. Prints counts and field names only."""
from pathlib import Path
import json
import sys
import time
import urllib.parse
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
from ops_report import report  # noqa: E402
from edgar import USER_AGENT  # noqa: E402

FTS = "https://efts.sec.gov/LATEST/search-index"


def q(term, start, end, forms):
    p = urllib.parse.urlencode({"q": term, "forms": forms, "dateRange": "custom", "startdt": start, "enddt": end})
    with urllib.request.urlopen(urllib.request.Request("%s?%s" % (FTS, p), headers={"User-Agent": USER_AGENT, "Accept": "application/json"}), timeout=60) as r:
        return json.loads(r.read())


with report("ops_15174_filing_search_probe") as r:
    for term, start, end, forms in (('"forward-looking statements"', "2024-03-01", "2024-03-31", "10-K,10-Q,8-K"),
                                    ('"forward-looking statements"', "2024-03-01", "2024-03-31", "8-K"),
                                    ('"tariff"', "2025-04-01", "2025-04-30", "10-K,10-Q,8-K"),
                                    ('"recession"', "2008-10-01", "2008-10-31", "10-K,10-Q,8-K"),
                                    ('"recession"', "2001-10-01", "2001-10-31", "10-K,10-Q,8-K"),
                                    ('"artificial intelligence"', "2026-11-01", "2026-11-30", "10-K,10-Q,8-K"),
                                    ('"layoffs" OR "reduction in force"', "2023-01-01", "2023-01-31", "8-K")):
        t0 = time.time()
        try:
            d = q(term, start, end, forms)
        except Exception as e:  # noqa: BLE001
            r.log("%s %s %s: ERROR %s" % (term, start, forms, e))
            continue
        tot = (d.get("hits") or {}).get("total")
        aggs = d.get("aggregations") or {}
        r.log("%s %s %s: total %s in %.1f s; aggregation keys %s" % (term, start, forms, tot, time.time() - t0, list(aggs)))
        for k, v in aggs.items():
            b = (v or {}).get("buckets") or []
            r.log("   %s: %d buckets, first %s" % (k, len(b), json.dumps(b[:6])[:400]))
        time.sleep(0.3)
    r.ok("done")
