"""ops 9976 - read-only follow-up to 9975: the same engines' log lines since Dec 16 12:00 UTC read through every page
(9975 saw only the first page), plus reserved concurrency and daily invocations / throttles / errors."""
from pathlib import Path
import sys
import time
from datetime import datetime, timedelta, timezone

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))

ENGINES = [
    ("justhodl-global-flow-desk", '?"[flow-map]" ?"[flow-research]" ?REPORT ?Task ?Error ?failed ?Traceback'),
    ("justhodl-capital-inflows-countries", '?UNCHANGED ?DONE ?REPORT ?Error ?nothing'),
    ("justhodl-capital-inflows", '?REPORT ?Error ?Traceback ?wrote ?published'),
    ("justhodl-early-warning", '?china ?reserves ?machinery ?"switched off" ?REPORT ?Error'),
    ("justhodl-world-data", '?UNCHANGED ?DONE ?REPORT ?Error'),
    ("justhodl-finra-agg", '?REPORT ?Error ?changed ?unchanged ?skipped ?lease ?nothing'),
]


def main():
    import boto3
    from ops_report import report
    logs = boto3.client("logs", region_name="us-east-1")
    lam = boto3.client("lambda", region_name="us-east-1")
    cw = boto3.client("cloudwatch", region_name="us-east-1")
    now = datetime.now(timezone.utc)
    start = datetime(2026, 12, 16, 12, 0, tzinfo=timezone.utc)
    with report("ops_9976_stale_files_logs_paged") as r:
        r.heading("ops 9976 - paged logs, concurrency and run counts")
        for fn, pat in ENGINES:
            r.section(fn)
            try:
                cc = lam.get_function_concurrency(FunctionName=fn).get("ReservedConcurrentExecutions")
                r.log("reserved concurrency %s" % cc)
            except Exception as exc:  # noqa: BLE001
                r.warn("concurrency: %s" % str(exc)[:120])
            for metric in ("Invocations", "Throttles", "Errors"):
                try:
                    m = cw.get_metric_statistics(Namespace="AWS/Lambda", MetricName=metric, Dimensions=[{"Name": "FunctionName", "Value": fn}],
                                                 StartTime=now - timedelta(days=4), EndTime=now, Period=86400, Statistics=["Sum"])
                    pts = sorted(m.get("Datapoints", []), key=lambda p: p["Timestamp"])
                    r.log("%s by day: %s" % (metric, ", ".join("%s=%d" % (p["Timestamp"].strftime("%m-%d"), p["Sum"]) for p in pts) or "none"))
                except Exception as exc:  # noqa: BLE001
                    r.warn("%s: %s" % (metric, str(exc)[:120]))
            ev, token, pages = [], None, 0
            try:
                while pages < 40:
                    kw = dict(logGroupName="/aws/lambda/" + fn, startTime=int(start.timestamp() * 1000), filterPattern=pat, limit=1000)
                    if token:
                        kw["nextToken"] = token
                    o = logs.filter_log_events(**kw)
                    ev += o.get("events", [])
                    pages += 1
                    token = o.get("nextToken")
                    if not token:
                        break
                ev.sort(key=lambda e: e["timestamp"])
                r.log("%d matching lines over %d pages" % (len(ev), pages))
                for e in ev[-40:]:
                    r.log(time.strftime("%m-%d %H:%M:%S", time.gmtime(e["timestamp"] / 1000)) + " " + e["message"][:400].strip().replace("\n", " | "))
            except Exception as exc:  # noqa: BLE001
                r.warn("logs: %s" % str(exc)[:150])


if __name__ == "__main__":
    main()
