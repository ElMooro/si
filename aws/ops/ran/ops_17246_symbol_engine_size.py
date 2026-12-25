"""ops 17246 - READ-ONLY: how big the symbol engine must be (its own run reports: time and memory by kind of request), whether its limit on slow lookups is live, the guard at
$400, the runaway alarm as it stands. Sealed."""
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
    now, lam0 = datetime.now(timezone.utc), boto3.client("lambda", region_name=REGION)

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
    with report("ops_17246_symbol_engine_size") as r:
        r.heading("ops 17246 - the symbol engine's size, the runaway alarm, the paid storage reports")
        OUT["runs"] = ask('filter @type = "REPORT" | stats count(*) as n, avg(@duration) as ms, pct(@duration, 50) as p50, pct(@duration, 95) as p95, sum(@billedDuration) as billed, max(@maxMemoryUsed)/1000000 as top_mb, '
                          'pct(@maxMemoryUsed, 50)/1000000 as mb50, count(@initDuration) as cold, avg(@initDuration) as cold_ms by bin(1d)', 144)
        OUT["buckets"] = ask('filter @type = "REPORT" | stats count(*) as n, sum(@billedDuration) as billed, max(@maxMemoryUsed)/1000000 as top_mb by floor(log(@duration)/log(3))', 72)
        OUT["routes"] = ask('filter @message like "[asked]" | parse @message "[asked] * ms=* ids=* by=*" as route, ms, ids, who | stats count(*) as n, sum(ms) as total, avg(ms) as mean, pct(ms, 50) as p50, pct(ms, 95) as p95 by route, who | sort total desc', 72)
        c0 = lam0.get_function(FunctionName="justhodl-symdir")
        import io
        import urllib.request
        import zipfile
        z = zipfile.ZipFile(io.BytesIO(urllib.request.urlopen(c0["Code"]["Location"], timeout=60).read()))
        OUT["guard_in_place"] = ["slow_guard.py" in z.namelist(), b"slow_guard" in z.read("lists_door.py") if "lists_door.py" in z.namelist() else None, c0["Configuration"]["LastModified"], c0["Configuration"]["Handler"],
                                 (c0.get("Concurrency") or {}).get("ReservedConcurrentExecutions")]
        st = json.loads(s3.get_object(Bucket="justhodl-ops-private-857687956942", Key="spend-governor/state.json")["Body"].read())
        OUT["guard"] = {"last": st.get("last"), "stage": st.get("stage"), "held": [[e["id"], e["stage"], e.get("before")] for e in st["ledger"].values()], "obs": st.get("observations")[-4:]}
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
        OUT["alarm"] = a
        ok = a["Threshold"] == 10_000_000 and a["EvaluationPeriods"] == 3 and a["Period"] == 300 and a["ActionsEnabled"] and any(x.endswith(":justhodl-spend-governor") for x in a["AlarmActions"]) and not a.get("Dimensions")
        (r.ok if ok else r.fail)("runaway alarm: over 10M ms in three 5-minute points, still tells the governor: %s" % ok)
        body = json.dumps(OUT, default=str).encode()
        r.lines += ["<!-- SEALED", sealed_report.seal(base64.b64encode(gzip.compress(body)).decode(), (ROOT / "aws/ops/checks/sealed_report_172.pem").read_text()), "SEALED-END -->"]


if __name__ == "__main__":
    raise SystemExit(main())
