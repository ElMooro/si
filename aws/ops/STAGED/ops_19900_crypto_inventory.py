"""Crypto tools, step 1 (Khalid, 2026-12-31 21:14 UTC: "My system barely have any crypto tool"): read-only inventory. Which crypto
documents exist, how old they are, what fields they hold, and whether their engines run. Field names and ages only, no provider figures."""
from pathlib import Path
import gzip
import json
import re
import sys
from datetime import datetime, timedelta, timezone

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

B = "justhodl-dashboard-live"
KEYS = """crypto-intel.json crypto-data.json data/alts-vs-btc.json data/alts-vs-btc/board.json data/alts-vs-btc/history.json data/alts-vs-btc/ratios.json data/altseason.json
data/coinbase-premium.json data/coinmetrics.json data/crypto-basis.json data/crypto-confluence.json data/crypto-cot.json data/crypto-cycle-risk.json
data/crypto-deep.json data/crypto-dvol.json data/crypto-emergence.json data/crypto-etf-arb.json data/crypto-etf-flows.json data/crypto-exchange-flows.json
data/crypto-funding.json data/crypto-gex.json data/crypto-history-bank.json data/dex-by-chain.json data/crypto-liquidity.json data/crypto-ma200.json
data/crypto-engine-trust.json data/crypto-miners.json data/crypto-narratives.json crypto-narratives.json data/crypto-opportunities.json data/crypto-options.json
data/crypto-options-surface.json data/crypto-positioning.json data/crypto-positioning/history.json data/crypto-pressure.json data/crypto-pressure/history.json
data/crypto-scorecard.json data/crypto-stablecoin-peg.json data/crypto-treasuries.json data/crypto-venues.json data/crypto-venues/history.json
data/cryptoquant-onchain.json data/onchain-ratios.json data/stablecoin-flow.json data/hyperliquid-perps.json data/hyperliquid-perps-history.json
data/dex-scanner.json dex-scanner-data.json data/crypto-map.json data/beta-leaders/g/crypto.json data/market-cycle/a/BTC.json""".split()
PREFIX = """data/crypto data/warm/crypto data/warm/coinmetrics/ data/warm/katlin/ data/warm/cmc data/warm/defillama data/warm/deribit data/hyper data/warm/hyper
alts-vs-btc-bank/v1/ crypto data/warm/cryptoquant/ data/warm/crypto-history-bank/ data/crypto-deep/ data/warm/alts-vs-btc/ data/warm/crypto-positioning/""".split()


def shape(v, depth=0):
    if isinstance(v, dict):
        if len(v) > 40 and depth:
            k = next(iter(v))
            return "{%d keys like %r: %s}" % (len(v), k[:24], shape(v[k], depth + 1))
        if depth >= 3:
            return "{%s}" % ",".join(list(v)[:14])
        return "{" + ", ".join("%s: %s" % (k, shape(x, depth + 1)) for k, x in list(v.items())[:46]) + "}"
    if isinstance(v, list):
        return "[%d x %s]" % (len(v), shape(v[-1], depth + 1)) if v else "[]"
    if isinstance(v, str):
        return v[:19] if re.match(r"^20\d\d-\d\d", v) else "s"
    return {bool: "b", int: "i", float: "f"}.get(type(v), "null")


with report("ops_19900_crypto_inventory") as r:
    import boto3
    s3 = boto3.client("s3", region_name="us-east-1")
    lam = boto3.client("lambda", region_name="us-east-1")
    cw = boto3.client("cloudwatch", region_name="us-east-1")
    now = datetime.now(timezone.utc)
    for k in KEYS:
        try:
            o = s3.get_object(Bucket=B, Key=k)
            raw = o["Body"].read()
            d = json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)
            r.log("DOC %s | %d KB | %.0f h | %s" % (k, len(raw) // 1024, (now - o["LastModified"]).total_seconds() / 3600, shape(d)[:2600]))
        except Exception as e:  # noqa: BLE001
            r.log("DOC %s | MISSING %s" % (k, str(e)[:70]))
    for p in PREFIX:
        q = s3.list_objects_v2(Bucket=B, Prefix=p, Delimiter="/", MaxKeys=1000)
        r.log("LS %s %s dirs %s files %s" % (p, "more" if q.get("IsTruncated") else "", [x["Prefix"] for x in q.get("CommonPrefixes", [])][:40],
                                         [(o["Key"][len(p):], o["Size"] // 1024, str(o["LastModified"])[5:16]) for o in q.get("Contents", [])][:40]))
    for pg in lam.get_paginator("list_functions").paginate():
        for f in pg["Functions"]:
            n = f["FunctionName"]
            if not re.search(r"crypto|coin|altsea|alts-vs|onchain|dex-|stablecoin|hyperliquid|cmc|bitcoin|btc", n):
                continue
            s = {}
            for m in ("Invocations", "Errors", "Throttles"):
                d = cw.get_metric_statistics(Namespace="AWS/Lambda", MetricName=m, Dimensions=[{"Name": "FunctionName", "Value": n}],
                                             StartTime=now - timedelta(days=3), EndTime=now, Period=86400, Statistics=["Sum"])["Datapoints"]
                s[m] = int(sum(x["Sum"] for x in d))
            rc = lam.get_function_concurrency(FunctionName=n).get("ReservedConcurrentExecutions")
            r.log("FN %s | runs %d errors %d throttled %d in 3 days | reserved %s | %s MB %s s" % (n, s["Invocations"], s["Errors"], s["Throttles"], rc, f["MemorySize"], f["Timeout"]))
    r.ok("inventory read")
sys.exit(0)
