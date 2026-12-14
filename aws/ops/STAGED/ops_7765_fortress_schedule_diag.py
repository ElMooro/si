"""ops 7765 - read-only: why data/fortress.json was not written by the 2026-12-13 03:30 UTC scheduled run. Reads the
two Scheduler schedules, the function's recent invocations (every REPORT/ERROR line, paged), CloudWatch invocation and
error counts by day, the newest polygon-full grouped sessions, the S3 versions of data/fortress.json, and any governor
hold or cadence note naming the engine."""
from pathlib import Path
import json
import sys
import time
from datetime import datetime, timedelta, timezone

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
B = "justhodl-dashboard-live"
FN = "justhodl-fortress"


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")
    sch = boto3.client("scheduler", region_name="us-east-1")
    logs = boto3.client("logs", region_name="us-east-1")
    cw = boto3.client("cloudwatch", region_name="us-east-1")
    lam = boto3.client("lambda", region_name="us-east-1")

    with report("ops_7765_fortress_schedule_diag") as r:
        r.heading("ops 7765 - fortress scheduled runs since Dec 9")
        r.section("schedules")
        for name in ("justhodl-fortress-daily", "justhodl-fortress-backtest-weekly"):
            try:
                s = sch.get_schedule(Name=name)
                t = s.get("Target") or {}
                r.kv(name=name, state=s.get("State"), expr=s.get("ScheduleExpression"), tz=s.get("ScheduleExpressionTimezone"),
                     target=(t.get("Arn") or "").split(":")[-1], input=(t.get("Input") or "")[:200],
                     retry=json.dumps(t.get("RetryPolicy")), dlq=json.dumps(t.get("DeadLetterConfig")),
                     modified=str(s.get("LastModificationDate")))
            except Exception as exc:  # noqa: BLE001
                r.warn("%s: %s" % (name, exc))
        try:
            cfg = lam.get_function_configuration(FunctionName=FN)
            r.kv(state=cfg.get("State"), last_update=cfg.get("LastUpdateStatus"), modified=cfg.get("LastModified"),
                 reserved=json.dumps(lam.get_function_concurrency(FunctionName=FN).get("ReservedConcurrentExecutions")))
        except Exception as exc:  # noqa: BLE001
            r.warn("function: %s" % exc)

        r.section("invocations / errors / throttles by day (CloudWatch)")
        end = datetime.now(timezone.utc)
        start = end - timedelta(days=6)
        for m in ("Invocations", "Errors", "Throttles", "Duration"):
            st = "Maximum" if m == "Duration" else "Sum"
            pts = cw.get_metric_statistics(Namespace="AWS/Lambda", MetricName=m, Dimensions=[{"Name": "FunctionName", "Value": FN}],
                                           StartTime=start, EndTime=end, Period=3600, Statistics=[st])["Datapoints"]
            for p in sorted(pts, key=lambda x: x["Timestamp"]):
                r.log("%s %s %s" % (m, p["Timestamp"].strftime("%Y-%m-%d %H:%M"), round(p[st], 1)))

        r.section("log lines Dec 9 onward (REPORT, ERROR, Traceback, wrote, timed out, skip)")
        kw = dict(logGroupName="/aws/lambda/" + FN, startTime=int(start.timestamp() * 1000),
                  filterPattern='?REPORT ?ERROR ?Error ?Traceback ?wrote ?"timed out" ?skip ?unchanged ?START')
        n = 0
        while True:
            out = logs.filter_log_events(**kw)
            for e in out.get("events", []):
                n += 1
                if n <= 120:
                    r.log(time.strftime("%m-%d %H:%M:%S", time.gmtime(e["timestamp"] / 1000)) + " " + e["message"][:260].strip())
            tok = out.get("nextToken")
            if not tok:
                break
            kw["nextToken"] = tok
        r.kv(log_lines=n)

        r.section("polygon-full grouped sessions (newest)")
        root = "data/warm/polygon-full/grouped/"
        keys, tok = [], None
        while True:
            kw2 = dict(Bucket=B, Prefix=root, MaxKeys=1000)
            if tok:
                kw2["ContinuationToken"] = tok
            o = s3.list_objects_v2(**kw2)
            keys += [(c["Key"], c["LastModified"]) for c in o.get("Contents", [])]
            tok = o.get("NextContinuationToken")
            if not tok:
                break
        for k, lm in sorted(keys)[-6:]:
            r.log("%s written %s" % (k[len(root):], lm))

        r.section("data/fortress.json versions")
        v = s3.list_object_versions(Bucket=B, Prefix="data/fortress.json", MaxKeys=12)
        for x in v.get("Versions", [])[:12]:
            if x["Key"] == "data/fortress.json":
                r.log("%s %s bytes" % (x["LastModified"], x["Size"]))
        h = s3.list_objects_v2(Bucket=B, Prefix="data/fortress/history/", MaxKeys=1000)
        for c in sorted(h.get("Contents", []), key=lambda c: c["Key"])[-5:]:
            r.log("history %s %s" % (c["Key"], c["LastModified"]))

        r.section("governor / cadence notes")
        for key in ("config/cadence-floor.json", "governor/state.json", "governor/holds.json", "config/control.json"):
            try:
                body = s3.get_object(Bucket=B, Key=key)["Body"].read().decode("utf-8", "replace")
                r.kv(key=key, mentions_fortress=("justhodl-fortress" in body), bytes=len(body))
                i = body.find("justhodl-fortress")
                if i >= 0:
                    r.log(body[max(0, i - 160):i + 240].replace("\n", " "))
            except Exception as exc:  # noqa: BLE001
                r.log("%s: %s" % (key, str(exc)[:120]))


if __name__ == "__main__":
    main()
