"""ops 8962 - read-only: find the Fed Z.1 series for defined-benefit pension plans' stock holdings (systematic flows desk,
Khalid 2026-12-17 "build all of them"). 8960 showed the state and local equity IDs the engine guessed answer 400."""
import json
import sys
import urllib.parse
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
from ops_report import report  # noqa: E402

Q = ["State and Local Government Employee Defined Benefit Pension Funds Corporate Equities",
     "State and Local Government Employee Defined Benefit Pension Funds Mutual Fund Shares",
     "State and Local Government Employee Pension Funds Corporate Equities",
     "Private Defined Benefit Pension Funds Corporate Equities",
     "Private Defined Benefit Pension Funds Mutual Fund Shares",
     "Pension Funds Mutual Fund Shares Asset"]

with report("ops_8962_pension_z1_search") as r:
    from managed_secret import managed_secret
    key = managed_secret(("FRED_API_KEY", "FRED_KEY"), ("/justhodl/fred/api-key",))
    if not key:
        r.fail("no FRED key")
        sys.exit(1)
    for q in Q:
        r.heading(q)
        try:
            j = json.loads(urllib.request.urlopen("https://api.stlouisfed.org/fred/series/search?" + urllib.parse.urlencode(
                {"search_text": q, "api_key": key, "file_type": "json", "limit": 25}), timeout=30).read())
            for s in j.get("seriess") or []:
                if s.get("id", "").startswith("BOGZ1") and s.get("frequency_short") == "Q":
                    r.log("%s | %s | %s | %s..%s" % (s["id"], s.get("title"), s.get("units"), s.get("observation_start"), s.get("observation_end")))
        except Exception as e:  # noqa: BLE001
            r.log("search failed: %s" % str(e)[:80])
    r.ok("searched")
