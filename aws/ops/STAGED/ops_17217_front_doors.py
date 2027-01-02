"""ops 17217 (Khalid 2026-12-24 13:54 UTC: "no anomaly would ever drive my monthly spending above the $600 max budget") - the old API front doors get a
speed limit.  Each request there is billed by itself and AWS allows 10,000 a second, so a flood would cost by the hour before any meter shows it.
Limit: 20 a second (burst 40), or five times the busiest minute of the last 14 days if that is more.  Nothing is closed.
Values before: private bucket, spend-governor/ops17217-before.json.  Way back: python3 aws/ops/STAGED/ops_17217_front_doors.py --undo
Names and numbers are sealed."""
from datetime import datetime, timedelta, timezone
from pathlib import Path
import base64
import gzip
import json
import math
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "ops" / "checks"))
PRIVATE, BEFORE, RATE, BURST = "justhodl-ops-private-857687956942", "spend-governor/ops17217-before.json", 20.0, 40


def cl(name):
    import boto3
    from botocore.config import Config
    return boto3.client(name, region_name="us-east-1", config=Config(retries={"max_attempts": 12, "mode": "adaptive"}))


def rest_set(c, api, stage, rate, burst):
    c.update_stage(restApiId=api, stageName=stage, patchOperations=[{"op": "replace", "path": "/*/*/throttling/rateLimit", "value": str(rate)},
                                                                    {"op": "replace", "path": "/*/*/throttling/burstLimit", "value": str(burst)}])


def code(e):
    return getattr(e, "response", {}).get("Error", {}).get("Code") or type(e).__name__


def main():
    from ops_report import report
    import sealed_report
    r1, r2, cw, s3 = cl("apigateway"), cl("apigatewayv2"), cl("cloudwatch"), cl("s3")
    if "--undo" in sys.argv:
        for x in json.loads(s3.get_object(Bucket=PRIVATE, Key=BEFORE)["Body"].read()):
            if x["kind"] == "rest":
                rest_set(r1, x["api"], x["stage"], x["rate"] if x["rate"] is not None else 10000, x["burst"] if x["burst"] is not None else 5000)
            else:
                r2.update_stage(ApiId=x["api"], StageName=x["stage"], DefaultRouteSettings=dict(x["was"], ThrottlingRateLimit=x["rate"] or 10000.0, ThrottlingBurstLimit=x["burst"] or 5000))
        return
    now = datetime.now(timezone.utc)
    with report("ops_17217_front_doors") as r:
        r.heading("ops 17217 - a speed limit on the old API front doors")
        rows = []
        for a in [a for p in r1.get_paginator("get_rest_apis").paginate() for a in p["items"]]:
            for st in r1.get_stages(restApiId=a["id"])["item"]:
                m = (st.get("methodSettings") or {}).get("*/*") or {}
                rows.append({"kind": "rest", "api": a["id"], "name": a["name"], "stage": st["stageName"], "rate": m.get("throttlingRateLimit"), "burst": m.get("throttlingBurstLimit"),
                             "dims": [{"Name": "ApiName", "Value": a["name"]}, {"Name": "Stage", "Value": st["stageName"]}], "metric": "Count"})
        for a in [a for p in r2.get_paginator("get_apis").paginate() for a in p["Items"]]:
            for st in [x for p in r2.get_paginator("get_stages").paginate(ApiId=a["ApiId"]) for x in p["Items"]]:
                m = st.get("DefaultRouteSettings") or {}
                ws = a["ProtocolType"] == "WEBSOCKET"
                rows.append({"kind": "ws" if ws else "http", "api": a["ApiId"], "name": a["Name"], "stage": st["StageName"], "rate": m.get("ThrottlingRateLimit"), "burst": m.get("ThrottlingBurstLimit"), "was": m,
                             "dims": [{"Name": "ApiId", "Value": a["ApiId"]}, {"Name": "Stage", "Value": st["StageName"]}], "metric": "MessageCount" if ws else "Count"})
        for i in range(0, len(rows), 400):
            q = [{"Id": "m%d" % j, "MetricStat": {"Metric": {"Namespace": "AWS/ApiGateway", "MetricName": x["metric"], "Dimensions": x["dims"]}, "Period": 300, "Stat": "Sum"}}
                 for j, x in enumerate(rows[i:i + 400])]
            for p in cw.get_paginator("get_metric_data").paginate(MetricDataQueries=q, StartTime=now - timedelta(days=14), EndTime=now):
                for y in p["MetricDataResults"]:
                    x = rows[i + int(y["Id"][1:])]
                    x["busiest"] = max([x.get("busiest", 0.0)] + y["Values"])
                    x["requests"] = x.get("requests", 0.0) + sum(y["Values"])
        try:
            s3.head_object(Bucket=PRIVATE, Key=BEFORE)
        except Exception:  # noqa: BLE001 - the first run keeps the values before
            s3.put_object(Bucket=PRIVATE, Key=BEFORE, Body=json.dumps(rows, default=str).encode(), ServerSideEncryption="AES256")
        done = fail = 0
        for x in rows:
            rate = float(max(RATE, math.ceil(x.get("busiest", 0) / 300.0 * 25)))            # five times the busiest five minutes, taken as if it all came in one of them
            if x["rate"] and x["rate"] <= rate:
                x["result"] = "already"
                continue
            burst = int(max(BURST, 2 * rate))
            try:
                rest_set(r1, x["api"], x["stage"], rate, burst) if x["kind"] == "rest" else r2.update_stage(
                    ApiId=x["api"], StageName=x["stage"], DefaultRouteSettings=dict(x["was"], ThrottlingRateLimit=rate, ThrottlingBurstLimit=burst))
                x["result"], done = [rate, burst], done + 1
            except Exception as e:  # noqa: BLE001
                x["result"], fail = code(e), fail + 1
        r.log("front doors: %d, given a speed limit: %d, already limited: %d, refused: %d" % (len(rows), done, sum(1 for x in rows if x.get("result") == "already"), fail))
        r.lines.append("<!-- SEALED")
        r.lines.append(sealed_report.seal(base64.b64encode(gzip.compress(json.dumps(rows, default=str).encode())).decode(), (ROOT / "aws/ops/checks/sealed_report_172.pem").read_text()))
        r.lines.append("SEALED-END -->")
        r.ok("done")


if __name__ == "__main__":
    main()
