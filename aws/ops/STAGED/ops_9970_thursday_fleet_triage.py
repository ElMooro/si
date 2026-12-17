"""ops 9970 - read-only triage of the Dec 17 fleet mail (ecb-derived dead letter, equity-research critical, port-cargo): for each named engine, its schedules, invocations
and errors by day (CloudWatch), error lines and the last run's tail (logs), the dates inside its documents, and the
recent dead letters (peeked with a 1 s visibility timeout, never deleted)."""
from pathlib import Path
import json
import sys
import time
from datetime import datetime, timedelta, timezone

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
B = "justhodl-dashboard-live"
ENGINES = ["justhodl-ecb-derived", "justhodl-equity-research", "justhodl-port-cargo", "justhodl-miss-detector", "justhodl-symdir"]
EXTRA = {"justhodl-symdir": '?titles ?"titles run"', "justhodl-equity-research": '?Throttl ?throttl ?concurrency'}
DOCS = ["data/ecb-derived.json", "data/port-cargo.json", "data/miss-summary.json", "data/symdir/fred-titles.json", "data/ecb-detail.json", "data/ecb-hist/ciss_ea.json"]
DATE_KEYS = ("generated_at", "as_of", "updated_at", "asof", "session", "latest_session", "date", "last_session",
             "data_as_of", "source_date", "period", "latest_month", "report_date", "run_at", "status")


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")
    sch = boto3.client("scheduler", region_name="us-east-1")
    logs = boto3.client("logs", region_name="us-east-1")
    cw = boto3.client("cloudwatch", region_name="us-east-1")
    sqs = boto3.client("sqs", region_name="us-east-1")
    now = datetime.now(timezone.utc)
    start = now - timedelta(days=3)

    with report("ops_9970_thursday_fleet_triage") as r:
        r.heading("ops 9970 - Thursday fleet triage")
        scheds = []
        tok = None
        while True:
            kw = {"MaxResults": 100}
            if tok:
                kw["NextToken"] = tok
            o = sch.list_schedules(**kw)
            scheds += o.get("Schedules", [])
            tok = o.get("NextToken")
            if not tok:
                break
        for fn in ENGINES:
            r.section(fn)
            for s in scheds:
                if (s.get("Target") or {}).get("Arn", "").endswith(":" + fn):
                    d = sch.get_schedule(Name=s["Name"], GroupName=s.get("GroupName", "default"))
                    r.log("schedule %s %s %s %s input=%s" % (s["Name"], d.get("State"), d.get("ScheduleExpression"),
                                                             d.get("ScheduleExpressionTimezone"), (d["Target"].get("Input") or "")[:120]))
            for m in ("Invocations", "Errors"):
                pts = cw.get_metric_statistics(Namespace="AWS/Lambda", MetricName=m, Dimensions=[{"Name": "FunctionName", "Value": fn}],
                                               StartTime=start, EndTime=now, Period=86400, Statistics=["Sum"])["Datapoints"]
                r.log("%s by day: %s" % (m, ", ".join("%s=%d" % (p["Timestamp"].strftime("%m-%d"), p["Sum"]) for p in sorted(pts, key=lambda x: x["Timestamp"]))))
            grp = "/aws/lambda/" + fn
            try:
                kw = dict(logGroupName=grp, startTime=int(start.timestamp() * 1000),
                          filterPattern='?ERROR ?Error ?Traceback ?"Task timed out" ?Exception ?FAILED ?refus', limit=50)
                seen = 0
                while seen < 25:
                    o = logs.filter_log_events(**kw)
                    for e in o.get("events", []):
                        seen += 1
                        if seen <= 25:
                            r.log("ERR " + time.strftime("%m-%d %H:%M:%S", time.gmtime(e["timestamp"] / 1000)) + " " + e["message"][:300].strip())
                    if not o.get("nextToken"):
                        break
                    kw["nextToken"] = o["nextToken"]
                if fn in EXTRA:
                    o = logs.filter_log_events(logGroupName=grp, startTime=int(start.timestamp() * 1000), filterPattern=EXTRA[fn], limit=40)
                    for e in o.get("events", [])[-40:]:
                        r.log("X " + time.strftime("%m-%d %H:%M:%S", time.gmtime(e["timestamp"] / 1000)) + " " + e["message"][:300].strip())
                st = logs.describe_log_streams(logGroupName=grp, orderBy="LastEventTime", descending=True, limit=2).get("logStreams", [])
                for stream in st[:1]:
                    ev = logs.get_log_events(logGroupName=grp, logStreamName=stream["logStreamName"], limit=30, startFromHead=False).get("events", [])
                    r.log("last stream %s" % stream["logStreamName"][-40:])
                    for e in ev:
                        r.log("  " + time.strftime("%m-%d %H:%M:%S", time.gmtime(e["timestamp"] / 1000)) + " " + e["message"][:280].strip())
            except Exception as exc:  # noqa: BLE001
                r.warn("logs: %s" % str(exc)[:200])

        r.section("equity-research config and throttles")
        try:
            lam = boto3.client("lambda", region_name="us-east-1")
            c = lam.get_function_concurrency(FunctionName="justhodl-equity-research")
            r.log("reserved concurrency %s" % c.get("ReservedConcurrentExecutions"))
            fc = lam.get_function_configuration(FunctionName="justhodl-equity-research")
            r.log("timeout %s memory %s last modified %s" % (fc.get("Timeout"), fc.get("MemorySize"), fc.get("LastModified")))
            for m in ("Throttles", "Invocations", "Errors", "Duration"):
                pts = cw.get_metric_statistics(Namespace="AWS/Lambda", MetricName=m, Dimensions=[{"Name": "FunctionName", "Value": "justhodl-equity-research"}],
                                               StartTime=now - timedelta(hours=36), EndTime=now, Period=3600, Statistics=["Sum", "Maximum"])["Datapoints"]
                r.log("%s by hour: %s" % (m, ", ".join("%s=%d/%d" % (p["Timestamp"].strftime("%d %H"), p["Sum"], p["Maximum"]) for p in sorted(pts, key=lambda x: x["Timestamp"]) if p["Sum"])))
            al = boto3.client("cloudwatch", region_name="us-east-1").describe_alarms(AlarmNamePrefix="justhodl-equity-research").get("MetricAlarms", [])
            for a in al:
                r.log("alarm %s %s %s %s>%s" % (a["AlarmName"], a["StateValue"], a.get("MetricName"), a.get("Statistic"), a.get("Threshold")))
        except Exception as exc:  # noqa: BLE001
            r.warn("equity-research: %s" % str(exc)[:200])

        r.section("documents")
        for key in DOCS:
            try:
                o = s3.get_object(Bucket=B, Key=key)
                raw = o["Body"].read()
                try:
                    d = json.loads(raw)
                except Exception:  # noqa: BLE001
                    import gzip
                    d = json.loads(gzip.decompress(raw))
                dates = {k: d.get(k) for k in DATE_KEYS if isinstance(d, dict) and isinstance(d.get(k), (str, int, float))}
                meta = d.get("meta") if isinstance(d, dict) and isinstance(d.get("meta"), dict) else {}
                dates.update({"meta." + k: meta.get(k) for k in DATE_KEYS if isinstance(meta.get(k), (str, int, float))})
                r.log("%s written %s size %d %s" % (key, o["LastModified"], len(raw), json.dumps(dates)[:500]))
            except Exception as exc:  # noqa: BLE001
                r.log("%s: %s" % (key, str(exc)[:150]))

        r.section("dead letters since Dec 12 (peek)")
        try:
            url = sqs.get_queue_url(QueueName="justhodl-dlq-default")["QueueUrl"]
            got, kept = 0, []
            cutoff = (now - timedelta(days=2)).timestamp() * 1000
            for _ in range(40):
                o = sqs.receive_message(QueueUrl=url, MaxNumberOfMessages=10, VisibilityTimeout=1, WaitTimeSeconds=0,
                                        AttributeNames=["SentTimestamp"], MessageAttributeNames=["All"])
                ms = o.get("Messages", [])
                if not ms:
                    break
                for m in ms:
                    got += 1
                    if float(m["Attributes"]["SentTimestamp"]) >= cutoff:
                        a = {k: v.get("StringValue") for k, v in (m.get("MessageAttributes") or {}).items()}
                        kept.append((m["Attributes"]["SentTimestamp"], m["MessageId"], a, m.get("Body", "")[:160]))
            r.kv(peeked=got, recent=len(kept))
            for ts, mid, a, body in sorted({k[1]: k for k in kept}.values()):
                r.log("%s %s %s body=%s" % (time.strftime("%m-%d %H:%M:%S", time.gmtime(float(ts) / 1000)), json.dumps(a)[:400], mid[:8], body))
        except Exception as exc:  # noqa: BLE001
            r.warn("dlq: %s" % str(exc)[:200])


if __name__ == "__main__":
    main()
