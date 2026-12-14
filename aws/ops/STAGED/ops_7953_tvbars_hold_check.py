"""ops 7953 - read-only: tv-bars reserved concurrency and governor hold notes now, its runs and errors by hour since
Dec 13 20:00 UTC, scheduled runs Dec 13 23:58 / Dec 14 02:30, and equity-research throttles by day."""
from pathlib import Path
import sys
from datetime import datetime, timedelta, timezone

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))


def main():
    import boto3
    from ops_report import report
    lam = boto3.client("lambda", region_name="us-east-1")
    logs = boto3.client("logs", region_name="us-east-1")
    cw = boto3.client("cloudwatch", region_name="us-east-1")
    now = datetime.now(timezone.utc)
    with report("ops_7953_tvbars_hold_check") as r:
        r.heading("ops 7953 - tv-bars hold and equity-research throttles")
        for fn in ("justhodl-tv-bars", "justhodl-equity-research"):
            r.section(fn)
            try:
                c = lam.get_function_concurrency(FunctionName=fn)
                r.log("reserved concurrency: %s" % c.get("ReservedConcurrentExecutions", "none"))
            except Exception as e:
                r.warn("concurrency read: %s" % str(e)[:200])
            try:
                tags = lam.list_tags(Resource=lam.get_function(FunctionName=fn)["Configuration"]["FunctionArn"]).get("Tags", {})
                r.log("tags: %s" % {k: v for k, v in tags.items() if "gov" in k.lower() or "hold" in k.lower() or "cap" in k.lower()})
            except Exception as e:
                r.warn("tags read: %s" % str(e)[:200])
            for m in ("Invocations", "Errors", "Throttles"):
                pts = cw.get_metric_statistics(Namespace="AWS/Lambda", MetricName=m,
                                               Dimensions=[{"Name": "FunctionName", "Value": fn}],
                                               StartTime=now - timedelta(days=4), EndTime=now, Period=86400, Statistics=["Sum"])["Datapoints"]
                r.log("%s by day: %s" % (m, ", ".join("%s=%d" % (p["Timestamp"].strftime("%m-%d"), p["Sum"])
                                                      for p in sorted(pts, key=lambda x: x["Timestamp"]))))
            if fn == "justhodl-tv-bars":
                for m in ("Invocations", "Throttles"):
                    pts = cw.get_metric_statistics(Namespace="AWS/Lambda", MetricName=m,
                                                   Dimensions=[{"Name": "FunctionName", "Value": fn}],
                                                   StartTime=datetime(2026, 12, 13, 20, tzinfo=timezone.utc), EndTime=now,
                                                   Period=3600, Statistics=["Sum"])["Datapoints"]
                    r.log("%s by hour: %s" % (m, ", ".join("%s=%d" % (p["Timestamp"].strftime("%d %H"), p["Sum"])
                                                           for p in sorted(pts, key=lambda x: x["Timestamp"]) if p["Sum"])))
                for lo, hi in ((datetime(2026, 12, 13, 23, 57, tzinfo=timezone.utc), datetime(2026, 12, 14, 0, 20, tzinfo=timezone.utc)),
                               (datetime(2026, 12, 14, 2, 29, tzinfo=timezone.utc), datetime(2026, 12, 14, 3, 0, tzinfo=timezone.utc))):
                    try:
                        ev = logs.filter_log_events(logGroupName="/aws/lambda/" + fn, startTime=int(lo.timestamp() * 1000),
                                                    endTime=int(hi.timestamp() * 1000), filterPattern='?"mode" ?REPORT ?ERROR ?refresh ?append',
                                                    limit=40).get("events", [])
                        r.log("logs %s..%s: %d lines" % (lo.strftime("%d %H:%M"), hi.strftime("%H:%M"), len(ev)))
                        for e in ev[:12]:
                            r.log("  " + e["message"].strip()[:220])
                    except Exception as e:
                        r.warn("logs: %s" % str(e)[:200])
        r.ok("done")


if __name__ == "__main__":
    main()
