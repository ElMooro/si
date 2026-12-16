"""ops 8316 - read-only: why data/symdir/fred-titles.json was last written 2026-12-14 01:22 UTC.
The ledger vs fred-untitled.json (how many ids mode=titles still has to fetch), the symdir runs around the
23:31-23:33 UTC schedules of Dec 13/14/15 (REPORT lines), throttles and AsyncEventsDropped by hour, the
schedules' retry / dead-letter settings, reserved concurrency now, on-demand banked ids near the last write,
and the dead-letter queue peeked (1 s visibility, never deleted) for symdir's events."""
from pathlib import Path
import json
import sys
import time
from datetime import datetime, timedelta, timezone

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
B = "justhodl-dashboard-live"
FN = "justhodl-symdir"
SD = "data/symdir/"


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")
    sch = boto3.client("scheduler", region_name="us-east-1")
    logs = boto3.client("logs", region_name="us-east-1")
    cw = boto3.client("cloudwatch", region_name="us-east-1")
    sqs = boto3.client("sqs", region_name="us-east-1")
    lam = boto3.client("lambda", region_name="us-east-1")
    now = datetime.now(timezone.utc)

    with report("ops_8316_symdir_titles_diag") as r:
        r.heading("ops 8316 - symdir titles: why fred-titles.json stopped moving")

        r.section("ledger vs untitled list")
        try:
            o = s3.get_object(Bucket=B, Key=SD + "fred-titles.json")
            led = json.loads(o["Body"].read())
            u = s3.get_object(Bucket=B, Key=SD + "fred-untitled.json")
            un = json.loads(u["Body"].read())
            ids = un.get("ids") or []
            todo = [s for s in ids if not (led.get(s) or {}).get("title") and (led.get(s) or {}).get("tries", 0) < 3]
            gave_up = [s for s in ids if not (led.get(s) or {}).get("title") and (led.get(s) or {}).get("tries", 0) >= 3]
            titled = sum(1 for v in led.values() if isinstance(v, dict) and v.get("title"))
            ondemand = sum(1 for v in led.values() if isinstance(v, dict) and v.get("on_demand_root"))
            r.kv(ledger_written=str(o["LastModified"]), ledger_entries=len(led), ledger_titled=titled, ledger_on_demand=ondemand,
                 untitled_written=str(u["LastModified"]), untitled_as_of=un.get("as_of"), untitled_ids=len(ids),
                 todo_now=len(todo), gave_up_after_3=len(gave_up))
            r.log("todo sample: %s" % todo[:15])
            r.log("gave-up sample: %s" % [(s, (led.get(s) or {}).get("err")) for s in gave_up[:10]])
            non_dict = [k for k, v in led.items() if not isinstance(v, dict)]
            r.log("non-dict ledger entries: %d %s" % (len(non_dict), non_dict[:5]))
        except Exception as exc:  # noqa: BLE001
            r.warn("ledger: %s" % str(exc)[:200])

        r.section("on-demand banked files near the last ledger write")
        try:
            tok, hits = None, []
            while True:
                kw = {"Bucket": B, "Prefix": "data/warm/fred-scoped/On_Demand/", "MaxKeys": 1000}
                if tok:
                    kw["ContinuationToken"] = tok
                d = s3.list_objects_v2(**kw)
                for c in d.get("Contents", []):
                    if c["LastModified"] >= now - timedelta(days=5):
                        hits.append((str(c["LastModified"]), c["Key"].rsplit("/", 1)[-1]))
                tok = d.get("NextContinuationToken")
                if not tok:
                    break
            r.log("on-demand banked in the last 5 days (%d): %s" % (len(hits), sorted(hits)[-20:]))
        except Exception as exc:  # noqa: BLE001
            r.warn("on-demand: %s" % str(exc)[:200])

        r.section("function + schedules")
        try:
            c = lam.get_function_configuration(FunctionName=FN)
            r.log("timeout %s s, memory %s MB, last modified %s" % (c.get("Timeout"), c.get("MemorySize"), c.get("LastModified")))
            try:
                rc = lam.get_function_concurrency(FunctionName=FN)
                r.log("reserved concurrency now: %s" % rc.get("ReservedConcurrentExecutions"))
            except Exception as exc:  # noqa: BLE001
                r.log("concurrency: %s" % str(exc)[:120])
            try:
                eic = lam.get_function_event_invoke_config(FunctionName=FN)
                r.log("event invoke config: retries=%s max_age=%s dest=%s" % (eic.get("MaximumRetryAttempts"), eic.get("MaximumEventAgeInSeconds"),
                                                                           json.dumps(eic.get("DestinationConfig"))[:200]))
            except Exception as exc:  # noqa: BLE001
                r.log("event invoke config: %s" % str(exc)[:120])
            r.log("function DLQ: %s" % json.dumps(c.get("DeadLetterConfig"))[:200])
            for name in ("justhodl-symdir-titles", "justhodl-symdir-fredfresh", "justhodl-symdir-ustbank"):
                d = sch.get_schedule(Name=name, GroupName="default")
                t = d["Target"]
                r.log("%s %s %s input=%s retry=%s dlq=%s" % (name, d.get("State"), d.get("ScheduleExpression"), t.get("Input"),
                                                            json.dumps(t.get("RetryPolicy")), json.dumps(t.get("DeadLetterConfig"))))
        except Exception as exc:  # noqa: BLE001
            r.warn("config: %s" % str(exc)[:200])

        r.section("metrics by hour, Dec 13 18:00 - now")
        st = datetime(2026, 12, 13, 18, tzinfo=timezone.utc)
        for m in ("Invocations", "Errors", "Throttles", "AsyncEventsDropped", "AsyncEventsReceived"):
            try:
                pts = cw.get_metric_statistics(Namespace="AWS/Lambda", MetricName=m, Dimensions=[{"Name": "FunctionName", "Value": FN}],
                                               StartTime=st, EndTime=now, Period=3600, Statistics=["Sum"])["Datapoints"]
                pts = [p for p in sorted(pts, key=lambda x: x["Timestamp"]) if p["Sum"]]
                if m in ("Invocations", "AsyncEventsReceived"):
                    pts = [p for p in pts if p["Timestamp"].hour in (22, 23, 0, 1)]
                r.log("%s: %s" % (m, ", ".join("%s=%d" % (p["Timestamp"].strftime("%m-%d %H"), p["Sum"]) for p in pts)))
            except Exception as exc:  # noqa: BLE001
                r.warn("%s: %s" % (m, str(exc)[:120]))

        r.section("runs over 1 s around 23:31-23:35 UTC and 01:15-01:25 Dec 14")
        grp = "/aws/lambda/" + FN
        windows = [(datetime(2026, 12, d, 23, 30, tzinfo=timezone.utc), datetime(2026, 12, d, 23, 50, tzinfo=timezone.utc)) for d in (13, 14, 15)]
        windows.append((datetime(2026, 12, 14, 1, 10, tzinfo=timezone.utc), datetime(2026, 12, 14, 1, 25, tzinfo=timezone.utc)))
        for a, b in windows:
            try:
                kw = dict(logGroupName=grp, startTime=int(a.timestamp() * 1000), endTime=int(b.timestamp() * 1000), filterPattern='"REPORT RequestId"')
                n, shown = 0, 0
                for _ in range(30):
                    o = logs.filter_log_events(**kw)
                    for e in o.get("events", []):
                        n += 1
                        msg = e["message"]
                        try:
                            dur = float(msg.split("Duration: ")[1].split(" ms")[0])
                        except Exception:  # noqa: BLE001
                            dur = 0
                        if (dur > 1000 or "error" in msg.lower() or "Status:" in msg) and shown < 25:
                            shown += 1
                            r.log(time.strftime("%m-%d %H:%M:%S", time.gmtime(e["timestamp"] / 1000)) + " " + msg[:230].replace("\t", " ").strip())
                    if not o.get("nextToken"):
                        break
                    kw["nextToken"] = o["nextToken"]
                r.log("window %s-%s: %d REPORT lines" % (a.strftime("%m-%d %H:%M"), b.strftime("%H:%M"), n))
            except Exception as exc:  # noqa: BLE001
                r.warn("logs %s: %s" % (a, str(exc)[:160]))
        try:
            o = logs.filter_log_events(logGroupName=grp, startTime=int((now - timedelta(days=4)).timestamp() * 1000),
                                       filterPattern='?titles ?"fred-titles" ?Throttl ?chain_guard ?CAP', limit=40)
            for e in o.get("events", [])[-40:]:
                r.log("X " + time.strftime("%m-%d %H:%M:%S", time.gmtime(e["timestamp"] / 1000)) + " " + e["message"][:240].strip())
        except Exception as exc:  # noqa: BLE001
            r.warn("logs x: %s" % str(exc)[:160])

        r.section("dead-letter queue peek (symdir only)")
        try:
            url = sqs.get_queue_url(QueueName="justhodl-dlq-default")["QueueUrl"]
            at = sqs.get_queue_attributes(QueueUrl=url, AttributeNames=["ApproximateNumberOfMessages", "MessageRetentionPeriod"])["Attributes"]
            r.log("queue: %s" % json.dumps(at))
            seen, mine = set(), {}
            cutoff = datetime(2026, 12, 15, 0, tzinfo=timezone.utc).timestamp() * 1000
            t_end = time.time() + 150
            while time.time() < t_end:
                o = sqs.receive_message(QueueUrl=url, MaxNumberOfMessages=10, VisibilityTimeout=1, WaitTimeSeconds=1,
                                        AttributeNames=["SentTimestamp"], MessageAttributeNames=["All"])
                for m in o.get("Messages", []):
                    seen.add(m["MessageId"])
                    a = {k: v.get("StringValue") for k, v in (m.get("MessageAttributes") or {}).items()}
                    body = m.get("Body", "")
                    if float(m["Attributes"]["SentTimestamp"]) >= cutoff and ("symdir" in json.dumps(a) or '"mode"' in body):
                        mine[m["MessageId"]] = (m["Attributes"]["SentTimestamp"], a, body[:200])
            r.kv(distinct_seen=len(seen), recent_symdir_like=len(mine))
            for mid, (ts, a, body) in sorted(mine.items(), key=lambda x: x[1][0]):
                r.log("%s %s attrs=%s body=%s" % (time.strftime("%m-%d %H:%M:%S", time.gmtime(float(ts) / 1000)), mid[:8], json.dumps(a)[:300], body))
        except Exception as exc:  # noqa: BLE001
            r.warn("dlq: %s" % str(exc)[:200])


if __name__ == "__main__":
    main()
