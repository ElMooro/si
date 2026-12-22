#!/usr/bin/env python3
"""ops 14830 - READ-ONLY. What the held chart price lookup (justhodl-tv-bars) does and would load if it ran: the guard's own
record of the hold, its runs and refusals day by day, what its last tries answered, and how current its bank is."""
from collections import Counter
from datetime import datetime, timedelta, timezone
from pathlib import Path
import json
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

FN, B, U = "justhodl-tv-bars", "justhodl-dashboard-live", "data/warm/tv-bars/universe/"


def main():
    import boto3
    from botocore.config import Config
    cfg = Config(read_timeout=120, retries={"max_attempts": 6})
    lam, cw, s3 = (boto3.client(x, region_name="us-east-1", config=cfg) for x in ("lambda", "cloudwatch", "s3"))
    now = datetime.now(timezone.utc)

    def gov(action):
        a = lam.invoke(FunctionName="justhodl-spend-governor", Payload=json.dumps({"action": action}).encode())
        return json.loads(a["Payload"].read() or b"{}")
    with report("ops_14830_price_lookup_hold") as r:
        r.heading("ops 14830 - the held price lookup, read only")
        r.log("reserved now: %s" % lam.get_function_concurrency(FunctionName=FN).get("ReservedConcurrentExecutions"))
        caps = gov("caps")
        r.log("guard, held: %s" % json.dumps([h for h in caps.get("held") or [] if FN in json.dumps(h)], default=str)[:700])
        r.log("guard, released: %s | cap %s | month to date %s" % (json.dumps((caps.get("released") or {}).get(FN), default=str)[:300], caps.get("cap_usd_month"),
                                                                  dict(caps.get("month_to_date_top") or []).get(FN)))
        daily = (gov("status").get("meter") or {}).get("daily") or {}
        r.log("cost by day: %s" % json.dumps({d: (daily[d] or {}).get(FN) for d in sorted(daily)[-22:]}))
        for m in ("Invocations", "Throttles", "Errors"):
            p = cw.get_metric_statistics(Namespace="AWS/Lambda", MetricName=m, Dimensions=[{"Name": "FunctionName", "Value": FN}],
                                         StartTime=now - timedelta(days=9), EndTime=now, Period=86400, Statistics=["Sum"])["Datapoints"]
            r.log("%s: %s" % (m, sorted((x["Timestamp"].strftime("%m-%d %H"), int(x["Sum"])) for x in p)))
        p = cw.get_metric_statistics(Namespace="AWS/Lambda", MetricName="Invocations", Dimensions=[{"Name": "FunctionName", "Value": FN}],
                                     StartTime=now - timedelta(days=3), EndTime=now, Period=3600, Statistics=["Sum"])["Datapoints"]
        r.log("runs by hour, 3 days: %s" % sorted((x["Timestamp"].strftime("%m-%d %H"), int(x["Sum"])) for x in p))
        idx = json.loads(s3.get_object(Bucket=B, Key=U + "_index.json")["Body"].read())
        f, sy = idx.get("failures") or {}, idx.get("symbols") or {}
        r.log("index updated %s, %d symbols, %d failures" % (idx.get("updated_at"), len(sy), len(f)))
        kinds = Counter((str(v.get("at"))[:10], "tradingview refused" if "refus" in str(v.get("err")).lower() and "tradingview" in str(v.get("err")).lower() else str(v.get("err"))[:60]) for v in f.values())
        r.log("last try of each failed symbol, by day and answer: %s" % [(d, k, n) for (d, k), n in sorted(kinds.items(), reverse=True)[:22]])
        r.log("bank, last bar: %s" % sorted(Counter(v.get("last") for v in sy.values()).items(), key=lambda x: str(x[0]), reverse=True)[:12])
        old = sorted((v.get("last"), k) for k, v in sy.items() if str(v.get("last")) < (now - timedelta(days=6)).date().isoformat())
        r.log("behind by over 6 days (%d): %s" % (len(old), old[:60]))
        mods, tok = Counter(), None
        while True:
            a = s3.list_objects_v2(Bucket=B, Prefix=U, **({"ContinuationToken": tok} if tok else {}))
            for o in a.get("Contents") or []:
                mods[o["LastModified"].strftime("%m-%d")] += 1
            tok = a.get("NextContinuationToken")
            if not tok:
                break
        r.log("bank files by day written: %s" % sorted(mods.items(), reverse=True)[:16])
        lg = boto3.client("logs", region_name="us-east-1", config=cfg)
        st = lg.describe_log_streams(logGroupName="/aws/lambda/" + FN, orderBy="LastEventTime", descending=True, limit=3)["logStreams"]
        for x in st:
            ev = lg.get_log_events(logGroupName="/aws/lambda/" + FN, logStreamName=x["logStreamName"], limit=6, startFromHead=False)["events"]
            for e in ev:
                r.log("log %s %s" % (datetime.fromtimestamp(e["timestamp"] / 1000, timezone.utc).strftime("%m-%d %H:%M"), e["message"].strip()[:180]))
    return 0


if __name__ == "__main__":
    sys.exit(main())
