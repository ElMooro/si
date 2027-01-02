"""ops 17245 - how big the symbol engine must be (its own run reports of 6 days: time and memory by kind of request), and which paid storage reports anything reads: read only. One
change: the 15-minute runaway alarm on engine time goes from 20M to 10M ms per 5 minutes (normal maximum 4.8M), for the $400 month. Sealed."""
from datetime import datetime, timedelta, timezone
from pathlib import Path
import base64
import gzip
import json
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
for p in ("aws/ops", "aws/ops/checks"):
    sys.path.insert(0, str(ROOT / p))
ACCOUNT, REGION, LIVE, ALARM = "857687956942", "us-east-1", "justhodl-dashboard-live", "justhodl-runaway-duration"
KEEP = ("AlarmName", "AlarmDescription", "ActionsEnabled", "OKActions", "AlarmActions", "InsufficientDataActions", "MetricName", "Namespace", "Statistic", "ExtendedStatistic", "Dimensions", "Period",
        "Unit", "EvaluationPeriods", "DatapointsToAlarm", "Threshold", "ComparisonOperator", "TreatMissingData", "EvaluateLowSampleCountPercentile", "Metrics", "ThresholdMetricId")


def main():
    import boto3
    from ops_report import report
    import sealed_report
    logs, cw, s3, OUT = (*(boto3.client(n, region_name=REGION) for n in ("logs", "cloudwatch", "s3")), {})
    now = datetime.now(timezone.utc)

    def ask(q, hours, group="/aws/lambda/justhodl-symdir"):
        try:
            i = logs.start_query(logGroupName=group, startTime=int((now - timedelta(hours=hours)).timestamp()), endTime=int(now.timestamp()), queryString=q, limit=200)["queryId"]
            while True:
                r = logs.get_query_results(queryId=i)
                if r["status"] not in ("Running", "Scheduled"):
                    return {"status": r["status"], "bytes": r["statistics"].get("bytesScanned"), "rows": [{c["field"]: c["value"] for c in x} for x in r["results"]]}
                time.sleep(2)
        except Exception as e:  # noqa: BLE001
            return type(e).__name__
    with report("ops_17245_symbol_engine_size") as r:
        r.heading("ops 17245 - the symbol engine's size, the runaway alarm, the paid storage reports")
        OUT["runs"] = ask('filter @type = "REPORT" | stats count(*) as n, avg(@duration) as ms, pct(@duration, 50) as p50, pct(@duration, 95) as p95, sum(@billedDuration) as billed, max(@maxMemoryUsed)/1e6 as top_mb, '
                          'pct(@maxMemoryUsed, 50)/1e6 as mb50, count(@initDuration) as cold, avg(@initDuration) as cold_ms by bin(1d)', 144)
        OUT["buckets"] = ask('filter @type = "REPORT" | stats count(*) as n, sum(@billedDuration) as billed, max(@maxMemoryUsed)/1e6 as top_mb by floor(log(@duration)/log(3))', 72)
        OUT["words"] = ask('filter @type != "REPORT" and @type != "START" and @type != "END" | parse @message /^(?<word>[^ :]{1,24})/ | stats count(*) as n by word | sort n desc | limit 40', 24)
        OUT["sample"] = ask('filter @type != "REPORT" and @type != "START" and @type != "END" | fields @message | limit 25', 12)
        lam = boto3.client("lambda", region_name=REGION)
        c = lam.get_function_configuration(FunctionName="justhodl-symdir")
        OUT["config"] = {k: c.get(k) for k in ("MemorySize", "Timeout", "Architectures", "Layers", "EphemeralStorage", "Runtime", "SnapStart")}
        try:
            c3 = boto3.client("s3control", region_name=REGION)
            OUT["lens"] = [[x["Id"], x.get("IsEnabled"), c3.get_storage_lens_configuration(ConfigId=x["Id"], AccountId=ACCOUNT)["StorageLensConfiguration"]] for x in
                           c3.list_storage_lens_configurations(AccountId=ACCOUNT).get("StorageLensConfigurationList", [])]
        except Exception as e:  # noqa: BLE001
            OUT["lens"] = str(e)[:200]
        OUT["inventory"] = {}
        for b in (LIVE, "justhodl-warehouse-archive-857687956942"):
            try:
                OUT["inventory"][b] = [[x["Id"], x["IsEnabled"], x["Schedule"], x["IncludedObjectVersions"], x["Destination"]["S3BucketDestination"].get("Bucket"), x["Destination"]["S3BucketDestination"].get("Prefix")]
                                       for x in s3.list_bucket_inventory_configurations(Bucket=b).get("InventoryConfigurationList", [])]
            except Exception as e:  # noqa: BLE001
                OUT["inventory"][b] = type(e).__name__
        a = cw.describe_alarms(AlarmNames=[ALARM])["MetricAlarms"][0]
        OUT["alarm_before"] = a["Threshold"]
        if a["Threshold"] > 10_000_000:
            cw.put_metric_alarm(**dict({k: a[k] for k in KEEP if a.get(k) not in (None, [], "")}, Threshold=10_000_000.0))
        b = cw.describe_alarms(AlarmNames=[ALARM])["MetricAlarms"][0]
        same = {k: a.get(k) for k in KEEP if k != "Threshold"} == {k: b.get(k) for k in KEEP if k != "Threshold"}
        (r.ok if same and b["Threshold"] == 10_000_000 else r.fail)("runaway alarm: %d -> %d ms per 5 minutes, everything else as it was: %s" % (a["Threshold"], b["Threshold"], same))
        body = json.dumps(OUT, default=str).encode()
        r.lines += ["<!-- SEALED", sealed_report.seal(base64.b64encode(gzip.compress(body)).decode(), (ROOT / "aws/ops/checks/sealed_report_172.pem").read_text()), "SEALED-END -->"]


if __name__ == "__main__":
    raise SystemExit(main())
