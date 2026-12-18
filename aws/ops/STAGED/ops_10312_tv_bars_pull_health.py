"""ops 10312 - READ-ONLY: can justhodl-tv-bars still bank a new symbol on demand?  The watchlist recount (ops 10310) spent
about 3,000 symdir -> tv-bars calls in one quote round and every TradingView-only id it asked about came back without bars
(TooManyRequests, or "no warehouse bars").  This reads the function's concurrency setting, its last three days of
invocations / throttles / errors, and how many universe banks were written lately, so the report can say whether those
rows have any working source left.

Khalid, 2026-12-17: "Fix and map everything so they cam show on my watchlist".
"""
from datetime import datetime, timedelta, timezone
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
FN = "justhodl-tv-bars"
BUCKET = "justhodl-dashboard-live"
PREFIX = "data/warm/tv-bars/universe/"


def main():
    import boto3
    from ops_report import report
    now = datetime.now(timezone.utc)
    with report("ops_10312_tv_bars_pull_health") as r:
        lam = boto3.client("lambda", region_name="us-east-1")
        try:
            r.log("reserved concurrency: %s" % lam.get_function_concurrency(FunctionName=FN).get("ReservedConcurrentExecutions"))
        except Exception as e:  # noqa: BLE001
            r.warn("concurrency read: %s" % str(e)[:160])
        try:
            cfg = lam.get_function_configuration(FunctionName=FN)
            r.log("last modified %s, timeout %s, memory %s" % (cfg.get("LastModified"), cfg.get("Timeout"), cfg.get("MemorySize")))
        except Exception as e:  # noqa: BLE001
            r.warn("config read: %s" % str(e)[:160])
        cw = boto3.client("cloudwatch", region_name="us-east-1")
        for metric in ("Invocations", "Throttles", "Errors"):
            try:
                pts = cw.get_metric_statistics(
                    Namespace="AWS/Lambda", MetricName=metric, Dimensions=[{"Name": "FunctionName", "Value": FN}],
                    StartTime=now - timedelta(days=3), EndTime=now, Period=86400, Statistics=["Sum"]).get("Datapoints") or []
                r.log("%s by day: %s" % (metric, sorted((p["Timestamp"].strftime("%m-%d"), int(p["Sum"])) for p in pts)))
            except Exception as e:  # noqa: BLE001
                r.warn("%s read: %s" % (metric, str(e)[:160]))
        s3 = boto3.client("s3", region_name="us-east-1")
        n, recent, newest = 0, {"7d": 0, "30d": 0, "60d": 0}, None
        for page in s3.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix=PREFIX):
            for o in page.get("Contents") or []:
                n += 1
                age = (now - o["LastModified"]).days
                for k, d in (("7d", 7), ("30d", 30), ("60d", 60)):
                    if age <= d:
                        recent[k] += 1
                if newest is None or o["LastModified"] > newest[1]:
                    newest = (o["Key"].rsplit("/", 1)[-1], o["LastModified"])
        r.kv(universe_banks=n, written_7d=recent["7d"], written_30d=recent["30d"], written_60d=recent["60d"])
        if newest:
            r.log("newest bank: %s at %s" % (newest[0], newest[1].isoformat()))
        r.ok("read tv-bars health")


if __name__ == "__main__":
    main()
