"""Read-only, second look (page audit, 2026-12-23): the fund census's own request (closes from 2004) for three funds, the moves of
1.7x or more in it, and what the census wrote about splits in its last run. Prints no key."""
from pathlib import Path
import json
import sys
import time
import urllib.request

import boto3

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

with report("ops_16213_fund_split_probe_two") as r:
    env = boto3.client("lambda", region_name="us-east-1").get_function_configuration(FunctionName="justhodl-etf-census")["Environment"]["Variables"]
    key = next((v for k, v in env.items() if "FMP" in k), "")
    for sym in ("QID", "MZZ", "ZSL", "ITA"):
        try:
            with urllib.request.urlopen("https://financialmodelingprep.com/stable/historical-price-eod/light?symbol=%s&from=2004-01-01&apikey=%s" % (sym, key), timeout=40) as q:
                raw = json.loads(q.read())
            rows = sorted((x["date"][:10], x.get("price") or x.get("close")) for x in raw)
            jumps = [(b[0], a[1], b[1]) for a, b in zip(rows, rows[1:]) if a[1] and b[1] and not 0.6 < b[1] / a[1] < 1.7]
            r.ok("%s: %d rows, %s to %s, jumps %s" % (sym, len(rows), rows[0], rows[-1], jumps[-6:]))
            r.log("%s: %s" % (sym, [x for x in rows if x[0] in ("2025-12-10", "2025-12-17", "2025-12-22", "2025-12-23", "2026-11-18", "2026-11-19", "2026-11-20", "2026-11-24", "2026-11-25")]))
        except Exception as e:  # noqa: BLE001
            r.warn("%s: %s" % (sym, type(e).__name__))
    logs = boto3.client("logs", region_name="us-east-1")
    found = logs.filter_log_events(logGroupName="/aws/lambda/justhodl-etf-census", startTime=int((time.time() - 5400) * 1000), filterPattern='"split-heal"', limit=60)
    for e in found.get("events", [])[:40]:
        r.log(e["message"].strip()[:200])
