"""ops 17206 (Khalid 2026-12-24 13:54 UTC) - read only: which engines fail most and why, what waits in the failed-message queue, how fresh the backup is.
The first two hours of what each failing engine last printed are read, not kept in the open: everything is sealed.
"""
from collections import Counter
from datetime import datetime, timedelta, timezone
from pathlib import Path
import base64
import concurrent.futures as cf
import gzip
import json
import re
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "ops" / "checks"))
PILOT = ["justhodl-symdir", "justhodl-polygon-bank", "justhodl-eia-bank", "justhodl-finra-full", "justhodl-research-backtest", "justhodl-spend-governor"]


def cl(name):
    import boto3
    from botocore.config import Config
    return boto3.client(name, region_name="us-east-1", config=Config(retries={"max_attempts": 8, "mode": "adaptive"}, read_timeout=60, max_pool_connections=16))


def main():
    from ops_report import report
    import sealed_report
    lam, cw, s3, sqs, logs = cl("lambda"), cl("cloudwatch"), cl("s3"), cl("sqs"), cl("logs")
    now = datetime.now(timezone.utc)
    with report("ops_17206_failures_read") as r:
        r.heading("ops 17206 - failures, waiting messages and backup (read only)")
        res = {}
        fns = [f for p in lam.get_paginator("list_functions").paginate() for f in p["Functions"]]
        names = [f["FunctionName"] for f in fns]
        res["arch"] = dict(Counter(f["Architectures"][0] for f in fns))

        def metric(which, stat, group, start, period):
            got = {}
            for i in range(0, len(group), 450):
                q = [{"Id": "m%d" % j, "MetricStat": {"Metric": {"Namespace": "AWS/Lambda", "MetricName": which, "Dimensions": [{"Name": "FunctionName", "Value": n}]},
                                                     "Period": period, "Stat": stat}} for j, n in enumerate(group[i:i + 450])]
                for p in cw.get_paginator("get_metric_data").paginate(MetricDataQueries=q, StartTime=start, EndTime=now):
                    for x in p["MetricDataResults"]:
                        got.setdefault(group[i:i + 450][int(x["Id"][1:])], []).extend(zip([t.isoformat()[:13] for t in x["Timestamps"]], x["Values"]))
            return got
        err = {k: sum(v for _, v in x) for k, x in metric("Errors", "Sum", names, now - timedelta(hours=48), 86400).items()}
        top = [k for k, v in sorted(err.items(), key=lambda x: -x[1]) if v > 0][:40]
        inv = {k: sum(v for _, v in x) for k, x in metric("Invocations", "Sum", top, now - timedelta(hours=48), 86400).items()} if top else {}

        def why(fn):
            seen = Counter()
            try:
                for e in logs.filter_log_events(logGroupName="/aws/lambda/" + fn, startTime=int((now - timedelta(hours=48)).timestamp() * 1000), limit=60,
                                                filterPattern='?"[ERROR]" ?"Task timed out" ?"errorMessage" ?"Runtime exited"')["events"]:
                    seen[re.sub(r"(?i)(key|token|secret)=[^&\s\"']+", r"\1=*", re.sub(r"^\S+Z?\s+[0-9a-f-]{36}\s*", "", e["message"]))[:260]] += 1
            except Exception as e:  # noqa: BLE001
                return fn, [["unread", type(e).__name__]]
            return fn, seen.most_common(3)
        with cf.ThreadPoolExecutor(8) as ex:
            reasons = dict(ex.map(why, top))
        res["errors"] = [[f, err[f], inv.get(f), reasons.get(f)] for f in top]
        r.log("engines with an error in 48 hours: %d of %d" % (sum(1 for v in err.values() if v > 0), len(names)))
        res["pilot"] = {}
        for n in PILOT:
            c = next((f for f in fns if f["FunctionName"] == n), None)
            if c:
                h = now - timedelta(days=4)
                res["pilot"][n] = {"arch": c["Architectures"], "memory": c["MemorySize"], "modified": c["LastModified"],
                                   "avg": metric("Duration", "Average", [n], h, 3600).get(n), "max": metric("Duration", "Maximum", [n], h, 3600).get(n),
                                   "inv": metric("Invocations", "Sum", [n], h, 3600).get(n), "err": metric("Errors", "Sum", [n], h, 3600).get(n)}
        res["dlq"] = {}
        for u in sqs.list_queues().get("QueueUrls", []):
            a = sqs.get_queue_attributes(QueueUrl=u, AttributeNames=["ApproximateNumberOfMessages", "MessageRetentionPeriod"])["Attributes"]
            res["dlq"][u.rsplit("/", 1)[1]] = a
        # who fills the failed-message queue: engines that send there, and the queue's daily arrivals; nothing is taken out of it
        res["dlq_senders"] = Counter()
        for f in fns:
            t = (f.get("DeadLetterConfig") or {}).get("TargetArn")
            if t:
                res["dlq_senders"][t.rsplit(":", 1)[1]] += 1
        res["dlq_in"] = [[t.isoformat()[:10], v["Sum"]] for v in cw.get_metric_statistics(Namespace="AWS/SQS", MetricName="NumberOfMessagesSent", Dimensions=[{"Name": "QueueName", "Value": "justhodl-dlq-default"}],
                         StartTime=now - timedelta(days=14), EndTime=now, Period=86400, Statistics=["Sum"])["Datapoints"] for t in [v["Timestamp"]]]
        dl = metric("DeadLetterErrors", "Sum", names, now - timedelta(days=7), 604800)
        res["dlq_refused"] = {k: v for k, v in dl.items() if sum(x for _, x in v)}
        try:
            m = json.loads(s3.get_object(Bucket="justhodl-dashboard-live", Key="data/dr-snapshot-latest.json")["Body"].read())
            res["backup"] = {k: (v if not isinstance(v, (list, dict)) or len(json.dumps(v)) < 1500 else {"n": len(v)}) for k, v in m.items()}
        except Exception as e:  # noqa: BLE001
            res["backup"] = type(e).__name__
        for key in ("analytics/backtest_results.json", "data/_freshness-monitor.json", "data/fleet-health.json"):
            try:
                res[key] = s3.head_object(Bucket="justhodl-dashboard-live", Key=key)["LastModified"]
            except Exception as e:  # noqa: BLE001
                res[key] = type(e).__name__
        r.lines.append("<!-- SEALED")
        r.lines.append(sealed_report.seal(base64.b64encode(gzip.compress(json.dumps(res, default=str).encode())).decode(), (ROOT / "aws/ops/checks/sealed_report_172.pem").read_text()))
        r.lines.append("SEALED-END -->")
        r.ok("read")


if __name__ == "__main__":
    main()
