"""ops 17214 (Khalid 2026-12-24 13:54 UTC) - read only: the engines moved to the cheaper processor, before and after (time, errors, memory), and who
asks the symbol directory what.  Numbers are sealed."""
from datetime import datetime, timedelta, timezone
from pathlib import Path
import base64
import gzip
import json
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "ops" / "checks"))
LIVE = "justhodl-dashboard-live"
PILOT = ["justhodl-symdir", "justhodl-polygon-bank", "justhodl-eia-bank", "justhodl-finra-full", "justhodl-research-backtest"]


def main():
    import boto3
    from ops_report import report
    import sealed_report
    lam, cw, s3, logs = (boto3.client(x, region_name="us-east-1") for x in ("lambda", "cloudwatch", "s3", "logs"))
    now = datetime.now(timezone.utc)
    with report("ops_17214_pilot_loads") as r:
        r.heading("ops 17214 - the cheaper processor, before and after (read only)")
        res = {"pilot": {}, "asked": [], "answers": {}}
        for fn in PILOT:
            c = lam.get_function_configuration(FunctionName=fn)
            row = {"arch": c["Architectures"], "memory": c["MemorySize"], "modified": c["LastModified"]}
            for metric, stats in (("Duration", ["Average", "Maximum", "SampleCount"]), ("Errors", ["Sum"]), ("Throttles", ["Sum"])):
                d = cw.get_metric_statistics(Namespace="AWS/Lambda", MetricName=metric, Dimensions=[{"Name": "FunctionName", "Value": fn}], StartTime=now - timedelta(hours=20),
                                             EndTime=now, Period=900, Statistics=stats)["Datapoints"]
                row[metric] = sorted([x["Timestamp"].isoformat()[5:16]] + [round(x[s], 1) for s in stats] for x in d)
            if fn == "justhodl-symdir":
                row["extended"] = sorted([x["Timestamp"].isoformat()[5:16], x["ExtendedStatistics"]] for x in cw.get_metric_statistics(
                    Namespace="AWS/Lambda", MetricName="Duration", Dimensions=[{"Name": "FunctionName", "Value": fn}], StartTime=now - timedelta(hours=20), EndTime=now,
                    Period=3600, ExtendedStatistics=["p50", "p90", "p99"])["Datapoints"])
            res["pilot"][fn] = row
        # a few plain questions, answered by the function itself
        for path, q in (("/quote", {"ids": "SPY,US10Y,DXY"}), ("/search", {"q": "unemployment rate", "limit": "5"}), ("/series", {"id": "US10Y"}), ("/health", {})):
            t = time.time()
            x = lam.invoke(FunctionName="justhodl-symdir", Payload=json.dumps({"rawPath": path, "queryStringParameters": q, "requestContext": {"http": {"method": "GET", "path": path}}}).encode())
            body = x["Payload"].read().decode("utf-8", "replace")
            res["answers"][path] = [x.get("FunctionError"), round(time.time() - t, 2), body[:400]]
        q = logs.start_query(logGroupName="/aws/lambda/justhodl-symdir", startTime=int((now - timedelta(hours=3)).timestamp()), endTime=int(now.timestamp()),
                             queryString='filter @message like /\\[asked\\]/ | parse @message "[asked] * ms=* ids=* by=*" as p, ms, ids, who | stats count() as n, avg(ms) as a, pct(ms,95) as p95, sum(ms) as s by p, who | sort s desc | limit 40')["queryId"]
        for _ in range(30):
            a = logs.get_query_results(queryId=q)
            if a["status"] in ("Complete", "Failed"):
                break
            time.sleep(1)
        res["asked"] = [[f["value"] for f in x if f["field"] != "@ptr"] for x in a["results"]]
        res["loads"] = {}
        turn = datetime(2026, 12, 24, 14, 53, 10, tzinfo=timezone.utc)
        for name, a, b in (("before", turn - timedelta(hours=30), turn - timedelta(seconds=40)), ("after", turn, now)):
            q = logs.start_query(logGroupName="/aws/lambda/justhodl-symdir", startTime=int(a.timestamp()), endTime=int(b.timestamp()), queryString=
                                 'filter @type="REPORT" | fields @duration/1000 as s, @initDuration as i | stats count() as n, avg(s) as a, pct(s,50) as p50, pct(s,90) as p90, sum(s) as total by '
                                 's>=10 and s<60 as load, ispresent(i) as cold')["queryId"]
            for _ in range(40):
                x = logs.get_query_results(queryId=q)
                if x["status"] in ("Complete", "Failed"):
                    break
                time.sleep(1)
            res["loads"][name] = [{f["field"]: f["value"] for f in y} for y in x["results"]]
        for k in ("analytics/backtest_results.json", "data/_freshness-monitor.json"):
            res[k] = s3.head_object(Bucket=LIVE, Key=k)["LastModified"]
        r.log("processor now: %s" % ", ".join("%s %s" % (k.replace("justhodl-", ""), v["arch"][0]) for k, v in res["pilot"].items()))
        r.log("symbol directory answers: %d of %d" % (sum(1 for v in res["answers"].values() if not v[0]), len(res["answers"])))
        r.lines.append("<!-- SEALED")
        r.lines.append(sealed_report.seal(base64.b64encode(gzip.compress(json.dumps(res, default=str).encode())).decode(), (ROOT / "aws/ops/checks/sealed_report_172.pem").read_text()))
        r.lines.append("SEALED-END -->")
        r.ok("read")


if __name__ == "__main__":
    main()
