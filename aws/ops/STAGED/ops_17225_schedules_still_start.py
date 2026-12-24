"""ops 17225 (Khalid 2026-12-24 16:00 UTC, "Do all three") - read only: do the schedules still start their engines after the unused roles were emptied (ops
17222)?  The scheduler's own failure meters since, every schedule's role against the emptied ones, and engines that ran in these minutes on the last three days
but not today."""
from datetime import datetime, timedelta, timezone
from pathlib import Path
import json
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
START = datetime(2026, 12, 24, 16, 28, tzinfo=timezone.utc)


def main():
    import boto3
    from ops_report import report
    cw, sch, s3, iam, lam = (boto3.client(x, region_name="us-east-1") for x in ("cloudwatch", "scheduler", "s3", "iam", "lambda"))
    now = datetime.now(timezone.utc)
    with report("ops_17225_schedules_still_start") as r:
        r.heading("ops 17225 - schedules still start their engines (read only)")

        def total(ns, m, a, b, dims=()):
            return sum(p["Sum"] for p in cw.get_metric_statistics(Namespace=ns, MetricName=m, Dimensions=list(dims), StartTime=a, EndTime=b, Period=300, Statistics=["Sum"])["Datapoints"])
        for ns, ms in (("AWS/Scheduler", ("InvocationAttemptCount", "TargetErrorCount", "InvocationDroppedCount", "TargetErrorThrottledCount")), ("AWS/Events", ("Invocations", "FailedInvocations"))):
            for m in ms:
                r.log("%s %s: %d since, %d in the same time before" % (ns, m, total(ns, m, START, now), total(ns, m, START - (now - START), START)))
        saved = json.loads(s3.get_object(Bucket="justhodl-ops-private-857687956942", Key="backups/iam/before-ops-17222.json")["Body"].read())
        empty = set(saved["roles"]) if isinstance(saved.get("roles"), dict) else {x if isinstance(x, str) else x.get("RoleName") for x in saved.get("roles", [])}
        used, n = [], 0
        for p in sch.get_paginator("list_schedules").paginate():
            for s in p["Schedules"]:
                n += 1
                role = sch.get_schedule(Name=s["Name"], GroupName=s["GroupName"])["Target"]["RoleArn"].split("/")[-1]
                if role in empty:
                    used.append(s["State"])
        r.log("schedules: %d; with one of the %d emptied roles: %d (%d of them on)" % (n, len(empty), len(used), used.count("ENABLED")))
        f = "justhodl-unemployment"
        st = sch.get_schedule(Name=f + "-daily")
        for d in range(4):
            a = START.replace(hour=16, minute=35) - timedelta(days=d)
            r.log("%s %s: %d runs, %d errors in the 25 minutes from 16:35" % (f, a.date(), total("AWS/Lambda", "Invocations", a, a + timedelta(minutes=25), [{"Name": "FunctionName", "Value": f}]),
                                                                           total("AWS/Lambda", "Errors", a, a + timedelta(minutes=25), [{"Name": "FunctionName", "Value": f}])))
        r.log("%s: %s %s" % (f, st["State"], st["ScheduleExpression"]))
        r.ok("read only")


if __name__ == "__main__":
    raise SystemExit(main())
