""" - read-only probe for build 2 and 3 of the Bloomberg checklist (sales by product line and by country, management and pay):
which FMP endpoints his plan answers, for AAPL and a dead or small name. Prints status and the shape only; never the key."""
from pathlib import Path
import json
import sys
import urllib.request
import urllib.error

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
from ops_report import report  # noqa: E402
from managed_secret import managed_secret  # noqa: E402

PATHS = ["stable/revenue-product-segmentation?symbol=%s&period=annual&structure=flat",
         "stable/revenue-geographic-segmentation?symbol=%s&period=annual&structure=flat",
         "stable/revenue-product-segmentation?symbol=%s&period=quarter&structure=flat",
         "stable/key-executives?symbol=%s",
         "stable/governance-executive-compensation?symbol=%s",
         "stable/executive-compensation-benchmark?year=2024",
         "stable/profile?symbol=%s",
         "stable/ipos-calendar?from=2026-12-01&to=2027-01-31",
         "stable/ipos-prospectus?from=2026-11-01&to=2027-01-31",
         "stable/dividends-calendar?from=2026-12-28&to=2027-01-31",
         "stable/ratings-historical?symbol=%s&limit=5"]

with report("ops_15035_fmp_company_probe") as r:
    key = managed_secret(("FMP_KEY", "FMP_API_KEY"), ("/justhodl/fmp/api-key",))
    if not key:
        r.fail("no FMP key")
        sys.exit(1)
    for p in PATHS:
        for t in (["AAPL", "JNJ"] if "%s" in p else [None]):
            url = "https://financialmodelingprep.com/" + (p % t if t else p) + "&apikey=" + key
            try:
                with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": "JustHodl-probe/1.0"}), timeout=40) as h:
                    body = json.loads(h.read())
                    n = len(body) if isinstance(body, list) else 1
                    first = body[0] if isinstance(body, list) and body else body
                    r.log("OK %s %s rows %s first %s" % (p.split("?")[0], t or "", n, json.dumps(first)[:500]))
            except urllib.error.HTTPError as e:
                r.log("HTTP %s %s %s %s" % (e.code, p.split("?")[0], t or "", e.read()[:160]))
            except Exception as e:  # noqa: BLE001
                r.log("ERR %s %s %s" % (p.split("?")[0], t or "", str(e)[:120]))
    if False:
        sys.exit(1)
    r.ok("probe done")
