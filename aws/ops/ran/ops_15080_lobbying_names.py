"""Read only: how lda.gov's client_name filter matches (whole text inside the name or words), for a few S&P 500 names, 2025."""
from pathlib import Path
import json
import sys
import time
import urllib.parse
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

with report("ops_15080_lobbying_names") as r:
    for q in ("exxon mobil", "exxonmobil", "exxon", "at&t", "at t", "alphabet", "google", "walt disney", "apple", "general electric", "ge aerospace", "3m", "nvidia"):
        u = "https://lda.gov/api/v1/filings/?" + urllib.parse.urlencode({"client_name": q, "filing_year": 2025, "page_size": 25})
        for k in range(3):
            try:
                with urllib.request.urlopen(urllib.request.Request(u, headers={"Accept": "application/json"}), timeout=40) as resp:
                    d = json.loads(resp.read())
                break
            except urllib.error.HTTPError as e:
                if e.code == 429:
                    time.sleep(int(e.headers.get("Retry-After") or 30) + 1)
                    continue
                d = {"error": e.code}
                break
        names = sorted({(x.get("client") or {}).get("name") for x in d.get("results") or []})
        r.log("%-16s %s filings, client names on page 1: %s" % (q, d.get("count"), names[:14]))
        time.sleep(4.2)
    r.ok("names read")
    if False:
        sys.exit(1)
