"""ops 17229 - READ-ONLY: why the runaway fuse stopped justhodl-symdir on 2026-12-25 at 14:07 UTC. Its runs, seconds and refusals per 5 minutes, which doors
were asked and by what kind of caller (the engine's own [asked] lines), the slowest answers, the guard's own record of the trip, and what it costs so far
this month. Nothing is released or changed. Sealed."""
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
FN, PRIV = "justhodl-symdir", "justhodl-ops-private-857687956942"


def main():
    import boto3
    from ops_report import report
    import sealed_report
    s3, lam, cw, logs = (boto3.client(x, region_name="us-east-1") for x in ("s3", "lambda", "cloudwatch", "logs"))
    now, OUT = datetime.now(timezone.utc), {}

    def do(k, f):
        try:
            OUT[k] = f()
        except Exception as e:  # noqa: BLE001
            OUT[k] = "%s: %s" % (type(e).__name__, str(e)[:240])

    def metric(name, stat, start, period):
        d = cw.get_metric_statistics(Namespace="AWS/Lambda", MetricName=name, Dimensions=[{"Name": "FunctionName", "Value": FN}], StartTime=start, EndTime=now, Period=period, Statistics=[stat])["Datapoints"]
        return {str(x["Timestamp"])[:16]: round(x[stat], 1) for x in sorted(d, key=lambda x: x["Timestamp"])}

    def q(text, start, end=None, group="/aws/lambda/" + FN):
        i = logs.start_query(logGroupName=group, startTime=int(start.timestamp()), endTime=int((end or now).timestamp()), queryString=text, limit=2000)["queryId"]
        for _ in range(90):
            r = logs.get_query_results(queryId=i)
            if r["status"] in ("Complete", "Failed", "Cancelled", "Timeout"):
                break
            time.sleep(1)
        return [{x["field"]: x["value"] for x in row if x["field"] != "@ptr"} for row in r["results"]]
    parse = r"filter @message like /\[asked\]/ | parse @message /\[asked\] (?<path>\S+) ms=(?<ms>\d+) ids=(?<ids>\d+) by=(?<kind>.*)/ "
    d1 = datetime(2026, 12, 24, 15, tzinfo=timezone.utc)
    with report("ops_17229_symdir_fuse_cause") as r:
        r.heading("ops 17229 - why the runaway fuse stopped the symbol engine (read only)")
        for m, st in (("Invocations", "Sum"), ("Duration", "Sum"), ("Throttles", "Sum"), ("Errors", "Sum"), ("ConcurrentExecutions", "Maximum")):
            do("5m_" + m, lambda m=m, st=st: metric(m, st, now - timedelta(hours=8), 300))
            do("1h_" + m, lambda m=m, st=st: metric(m, st, now - timedelta(days=5), 3600))
        do("by_hour", lambda: q(parse + "| stats count() as n, sum(ms)/1000 as s, max(ms) as worst by bin(1h) as h, path, kind | sort h asc, s desc", d1))
        do("by_10m", lambda: q(parse + "| stats count() as n, sum(ms)/1000 as s, max(ms) as worst by bin(10m) as h, path, kind | sort h asc, s desc", datetime(2026, 12, 25, 11, tzinfo=timezone.utc)))
        do("door", lambda: q(r"filter @message like /would be refused/ | parse @message 'would be refused: *' as who | stats count() as n by bin(1h) as h, who | sort h asc, n desc", datetime(2026, 12, 25, 9, tzinfo=timezone.utc)))
        do("starts", lambda: q("filter @type='REPORT' | stats count() as n, sum(@billedDuration)/1000 as s, count(@initDuration) as cold, sum(@initDuration)/1000 as init_s, max(@maxMemoryUsed)/1048576 as mb, max(@duration) as worst by bin(1h) as h | sort h asc", d1))
        do("other_lines", lambda: q(r"filter @message not like /\[asked\]/ and @type not in ['START','END','REPORT'] and @message not like /would be refused/ | stats count() as n, max(substr(@message,0,260)) as eg by substr(@message,0,48) as head | sort n desc | limit 60", datetime(2026, 12, 25, 12, tzinfo=timezone.utc)))
        do("slowest", lambda: q(parse + "| sort ms desc | display @timestamp, path, ms, ids, kind | limit 60", datetime(2026, 12, 25, 12, tzinfo=timezone.utc)))
        do("state", lambda: {k: v for k, v in json.loads(s3.get_object(Bucket=PRIV, Key="spend-governor/state.json")["Body"].read()).items() if len(json.dumps(v, default=str)) < 9000})
        do("events", lambda: [[x["Key"], s3.get_object(Bucket=PRIV, Key=x["Key"])["Body"].read().decode()[:3500]] for x in s3.list_objects_v2(Bucket=PRIV, Prefix="spend-governor/events/20261225").get("Contents", [])[-8:]])

        def gov():
            x = lam.invoke(FunctionName="justhodl-spend-governor", Payload=b'{"action":"status"}')
            return x["Payload"].read().decode()[:60000]
        do("status", gov)
        do("fn", lambda: {"reserved": lam.get_function_concurrency(FunctionName=FN).get("ReservedConcurrentExecutions"), **{k: lam.get_function_configuration(FunctionName=FN).get(k) for k in ("LastModified", "MemorySize", "Architectures", "Handler")}})
        r.log("sealed: %d parts" % len(OUT))
        r.lines += ["<!-- SEALED", sealed_report.seal(base64.b64encode(gzip.compress(json.dumps(OUT, default=str).encode())).decode(), (ROOT / "aws/ops/checks/sealed_report_172.pem").read_text()), "SEALED-END -->"]
        r.ok("read only")


if __name__ == "__main__":
    raise SystemExit(main())
