"""Read-only: why four leveraged funds still show triple-digit momentum in the fund census (page audit, 2026-12-23).
Lists every one-session move of 1.7x or more, and gaps, in the provider's own closes since 2025-06. Prints no key."""
from pathlib import Path
import json
import sys
import urllib.request

import boto3

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

with report("ops_16212_fund_split_probe") as r:
    env = boto3.client("lambda", region_name="us-east-1").get_function_configuration(FunctionName="justhodl-etf-census")["Environment"]["Variables"]
    key = next((v for k, v in env.items() if "FMP" in k), "")
    for sym in ("QID", "MZZ", "ZSL", "UCO", "ITA", "MTUM"):
        try:
            with urllib.request.urlopen("https://financialmodelingprep.com/stable/historical-price-eod/light?symbol=%s&from=2025-06-01&apikey=%s" % (sym, key), timeout=30) as q:
                rows = sorted((x["date"][:10], x.get("price") or x.get("close")) for x in json.loads(q.read()))
            jumps = [(b[0], round(b[1] / a[1], 3)) for a, b in zip(rows, rows[1:]) if a[1] and b[1] and not 0.6 < b[1] / a[1] < 1.7]
            r.ok("%s: %d rows, %s to %s, jumps %s" % (sym, len(rows), rows[0], rows[-1], jumps))
            r.log("%s monthly: %s" % (sym, [x for x in rows if x[0][8:] in ("03", "17")][:36]))
        except Exception as e:  # noqa: BLE001
            r.warn("%s: %s" % (sym, type(e).__name__))
