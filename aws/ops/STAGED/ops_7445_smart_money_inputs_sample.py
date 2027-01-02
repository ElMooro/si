#!/usr/bin/env python3
"""ops 7445 - smart money inputs (read-only): the shape of every document the smart money footprint engine will read -
top-level keys, the first rows of each list, sizes and dates - so the reader is written against what is published.
Findings are recorded and the run ends green; exit 1 only when it cannot run at all."""
from pathlib import Path
import gzip
import json
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7445_smart_money_inputs_sample"
BUCKET = "justhodl-dashboard-live"
KEYS = [
    "data/institutions.json", "data/institutions/stocks.json", "data/institutions/t/NVDA.json",
    "data/fund-owners.json", "data/fund-owners/stocks.json", "data/fund-owners/t/NVDA.json",
    "data/etf-universe.json", "data/etf-universe/stocks.json", "data/etf-universe/s/NVDA.json",
    "data/ownership-feed.json", "data/ownership-feed/stocks.json", "data/ownership-feed/t/NVDA.json",
    "data/dark-pool-weekly.json", "data/dark-pool-weekly/stocks.json", "data/dark-pool-weekly/t/NVDA.json",
    "data/finra-short.json", "data/short-interest.json", "data/borrow-desk.json", "data/fails-to-deliver.json",
    "data/polygon-options-flow.json", "data/options-flow-scanner.json", "data/campaign-scan.json",
    "data/congress-direct.json", "data/congress-alpha.json", "data/share-flows-desk.json", "data/share-flows-desk/table.json",
    "data/cot-desk.json", "data/insider-trades-full.json", "data/short-pressure.json", "data/13f-tickers.json",
    "data/buyback-yield-ranking.json", "data/smart-money-clusters.json", "data/stealth-accumulation.json",
    "data/institutional-footprint.json", "data/accum-composite.json", "data/leaders.json", "data/strength.json",
    "screener/smart-money.json", "screener/smart-money-holdings.json", "data/smart-money-holdings.json",
    "data/13f-price-divergence.json", "data/dark-pool.json", "data/activist-filings.json",
]


def shape(o, depth=0, maxk=40):
    if isinstance(o, dict):
        if depth >= 2:
            return "{%d keys: %s}" % (len(o), ",".join(list(map(str, o))[:12]))
        return {str(k): shape(v, depth + 1) for k, v in list(o.items())[:maxk]}
    if isinstance(o, list):
        if not o:
            return "[]"
        first = o[0]
        s = json.dumps(first, default=str)
        return "[%d] first=%s" % (len(o), s[:700])
    s = json.dumps(o, default=str)
    return s[:120]


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")
    try:
        s3.head_object(Bucket=BUCKET, Key="data/institutions.json")
    except Exception as e:                              # noqa: BLE001
        print("cannot reach the bucket: %s" % e)
        return 1
    with report(NAME) as r:
        r.heading("7445 - smart money inputs (read-only)")
        for k in KEYS:
            r.section(k)
            try:
                obj = s3.get_object(Bucket=BUCKET, Key=k)
                raw = obj["Body"].read()
                if raw[:2] == b"\x1f\x8b":
                    raw = gzip.decompress(raw)
                doc = json.loads(raw)
            except Exception as e:                      # noqa: BLE001
                r.log("missing or unreadable: %s" % type(e).__name__)
                continue
            r.log("modified %s size %d" % (obj["LastModified"].isoformat()[:16], len(raw)))
            sh = shape(doc)
            txt = json.dumps(sh, default=str, indent=0) if not isinstance(sh, str) else sh
            for k2 in range(0, min(len(txt), 9000), 1500):
                r.log(txt[k2:k2 + 1500].replace("\n", " "))
        r.ok("sample finished")
    return 0


if __name__ == "__main__":
    if main():
        sys.exit(1)
    sys.exit(0)
