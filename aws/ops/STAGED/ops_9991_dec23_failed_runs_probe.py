"""ops 9991 - read-only: why cycle-clock, top-signals, engine-leaderboard and pick-models failed runs on Dec 21-23; theme-heat
own dates vs write times. Every log line is scrubbed of key parameters before it is shown."""
from pathlib import Path
import json
import re
import sys
from datetime import datetime, timedelta, timezone

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
BUCKET = "justhodl-dashboard-live"
KEYRE = re.compile(r"((?:api[_-]?key|apikey|token|key|access_key|secret)=)[^&\s\"'`]+", re.I)
ENGINES = ["justhodl-cycle-clock", "justhodl-top-signals", "justhodl-engine-leaderboard", "justhodl-pick-models", "justhodl-theme-heat"]


def scrub(s):
    return KEYRE.sub(r"\1***", s)


def main():
    import boto3
    from ops_report import report
    logs = boto3.client("logs", region_name="us-east-1")
    lam = boto3.client("lambda", region_name="us-east-1")
    cw = boto3.client("cloudwatch", region_name="us-east-1")
    s3 = boto3.client("s3", region_name="us-east-1")
    now = datetime.now(timezone.utc)
    with report("ops_9991_dec23_failed_runs_probe") as r:
        r.heading("ops 9991 - Dec 23 failed runs")
        for fn in ENGINES:
            r.section(fn)
            try:
                c = lam.get_function_configuration(FunctionName=fn)
                r.log("timeout %s s, memory %s, modified %s, update %s" % (c.get("Timeout"), c.get("MemorySize"), c.get("LastModified"), c.get("LastUpdateStatus")))
            except Exception as exc:  # noqa: BLE001
                r.warn("config: %s" % str(exc)[:100])
            for metric in ("Invocations", "Errors", "Duration"):
                m = cw.get_metric_statistics(Namespace="AWS/Lambda", MetricName=metric, Dimensions=[{"Name": "FunctionName", "Value": fn}],
                                             StartTime=now - timedelta(days=3), EndTime=now, Period=86400, Statistics=["Sum" if metric != "Duration" else "Maximum"])
                pts = sorted(m.get("Datapoints", []), key=lambda p: p["Timestamp"])
                r.log("%s: %s" % (metric, ", ".join("%s=%d" % (p["Timestamp"].strftime("%m-%d"), p.get("Sum", p.get("Maximum", 0))) for p in pts) or "none"))
            ev, token, pages = [], None, 0
            while pages < 40:
                kw = dict(logGroupName="/aws/lambda/" + fn, startTime=int((now - timedelta(hours=60)).timestamp() * 1000), limit=1000,
                          filterPattern='?ERROR ?Error ?Traceback ?"Task timed out" ?"Runtime." ?REPORT ?WARN ?wrote ?published ?Exception ?raise ?MemoryError ?Killed')
                if token:
                    kw["nextToken"] = token
                o = logs.filter_log_events(**kw)
                ev += o.get("events", [])
                pages += 1
                token = o.get("nextToken")
                if not token:
                    break
            ev.sort(key=lambda e: e["timestamp"])
            r.log("%d lines" % len(ev))
            for e in ev[-30:]:
                r.log("%s %s" % (datetime.fromtimestamp(e["timestamp"] / 1000, timezone.utc).strftime("%m-%d %H:%M:%S"), scrub(e["message"].strip())[:500]))
        r.section("fleet monitor health file")
        for k in ("_health/fleet.json", "_health/fleet_last_alert.json"):
            try:
                body = s3.get_object(Bucket=BUCKET, Key=k)["Body"].read().decode("utf-8", "ignore")
                hits = len(re.findall(r"apiKey=(?!\*)[A-Za-z0-9_\-]{8,}", body)) + len(re.findall(r"api_key=(?!\*)[A-Za-z0-9_\-]{8,}", body))
                r.log("%s: %d bytes, raw key parameters found %d" % (k, len(body), hits))
                try:
                    st = s3.get_bucket_policy_status(Bucket=BUCKET)["PolicyStatus"]
                    r.log("bucket policy public: %s" % st.get("IsPublic"))
                except Exception as exc:  # noqa: BLE001
                    r.log("policy status: %s" % str(exc)[:80])
            except Exception as exc:  # noqa: BLE001
                r.log("%s: %s" % (k, str(exc)[:80]))
        r.ok("probe done")


if __name__ == "__main__":
    main()
