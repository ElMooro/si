"""ops 17227 - READ-ONLY, for the morning refresh of 2026-12-25: (1) how much of FMP's 150 GB per rolling 30 days JustHodl's own two FMP banks received, day by
day, from their own state files, and how often the engines that hold an FMP setting ran before and after Dec 3; (2) who touched AWS Amplify, whose free Basic
plan was switched on at 01:01 UTC today, and whether any user, role or key is new.  No key is read.  Sealed."""
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path
import base64
import concurrent.futures as cf
import csv
import gzip
import io
import json
import re
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
for p in ("aws/ops", "aws/ops/checks"):
    sys.path.insert(0, str(ROOT / p))
LIVE = "justhodl-dashboard-live"


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    import sealed_report

    def C(n, region="us-east-1"):
        return boto3.client(n, region_name=region, config=Config(retries={"max_attempts": 10, "mode": "adaptive"}, max_pool_connections=32))
    s3, lam, cw, iam, logs = (C(x) for x in ("s3", "lambda", "cloudwatch", "iam", "logs"))
    now, OUT = datetime.now(timezone.utc), {}

    def do(k, f):
        try:
            OUT[k] = f()
        except Exception as e:  # noqa: BLE001
            OUT[k] = "%s: %s" % (type(e).__name__, str(e)[:240])
    with report("ops_17227_fmp_use_and_amplify") as r:
        r.heading("ops 17227 - FMP's data use by our own banks; Amplify (read only)")

        def states(key):
            vs = [v for p in s3.get_paginator("list_object_versions").paginate(Bucket=LIVE, Prefix=key) for v in p.get("Versions", []) if v["Key"] == key]

            def one(v):
                d = json.loads(s3.get_object(Bucket=LIVE, Key=key, VersionId=v["VersionId"])["Body"].read())
                x = d.get("last_run") or {}
                return x.get("finished_at") or x.get("started_at"), x.get("bytes_received"), x.get("calls"), x.get("seconds"), json.dumps(x.get("http"))[:200], d.get("bandwidth_note")
            with cf.ThreadPoolExecutor(16) as ex:
                rows = sorted({y for y in ex.map(one, vs) if y[0]}, key=str)
            return {"versions": len(vs), "oldest": str(min((v["LastModified"] for v in vs), default="")), "runs": rows}
        do("walker", lambda: states("data/warm/fmp/_state/state.json"))
        do("bank", lambda: states("data/warm/fmp-bank/_state/state.json"))
        fns = [f for p in lam.get_paginator("list_functions").paginate() for f in p["Functions"]]
        names = sorted(f["FunctionName"] for f in fns if any(re.match("FMP", k) for k in (f.get("Environment", {}).get("Variables") or {})) or "fmp" in f["FunctionName"])

        def daily(metric):
            out = defaultdict(lambda: defaultdict(float))
            q = [{"Id": "n%d" % i, "MetricStat": {"Metric": {"Namespace": "AWS/Lambda", "MetricName": metric, "Dimensions": [{"Name": "FunctionName", "Value": n}]}, "Period": 86400, "Stat": "Sum"}} for i, n in enumerate(names)]
            for i in range(0, len(q), 480):
                for p in cw.get_paginator("get_metric_data").paginate(MetricDataQueries=q[i:i + 480], StartTime=datetime(2026, 11, 20, tzinfo=timezone.utc), EndTime=now):
                    for x in p["MetricDataResults"]:
                        for t, v in zip(x["Timestamps"], x["Values"]):
                            out[names[int(x["Id"][1:])]][str(t)[:10]] += v
            return out
        inv = daily("Invocations")
        day = defaultdict(float)
        for n, d in inv.items():
            for t, v in d.items():
                if n != "justhodl-symdir":
                    day[t] += v
        OUT["runs_per_day_without_symdir"] = dict(sorted(day.items()))
        OUT["symdir_per_day"] = dict(sorted(inv.get("justhodl-symdir", {}).items()))
        OUT["walker_bank_per_day"] = {n: dict(sorted(inv.get(n, {}).items())) for n in ("justhodl-fmp-walker", "justhodl-fmp-bank", "justhodl-fmp-ratios", "fmp-fundamentals-agent")}
        OUT["engines"] = len(names)

        def said(n):
            c = 0
            for pg in logs.get_paginator("filter_log_events").paginate(logGroupName="/aws/lambda/" + n, startTime=int((now - timedelta(days=2)).timestamp() * 1000), filterPattern='"Bandwidth Limit"', PaginationConfig={"MaxItems": 200}):
                c += len(pg["events"])
            return c
        do("bandwidth_refusals_2d", lambda: {n: said(n) for n in ("justhodl-fmp-walker", "justhodl-fmp-bank", "justhodl-fmp-ratios", "fmp-fundamentals-agent", "justhodl-equity-research")})
        # 2. Amplify and anything new in the account
        do("amplify_apps", lambda: {g: [[a["name"], str(a["createTime"]), str(a["updateTime"]), a.get("platform")] for a in C("amplify", g).list_apps()["apps"]] for g in ("us-east-1", "us-west-2")})

        def cred():
            for _ in range(20):
                if iam.generate_credential_report()["State"] == "COMPLETE":
                    break
                time.sleep(2)
            return [{k: x[k] for k in ("user", "user_creation_time", "password_enabled", "password_last_used", "mfa_active", "access_key_1_active", "access_key_1_last_rotated", "access_key_1_last_used_date", "access_key_1_last_used_service", "access_key_2_active", "access_key_2_last_rotated")}
                    for x in csv.DictReader(io.StringIO(iam.get_credential_report()["Content"].decode()))]
        do("cred", cred)
        roles = [x for p in iam.get_paginator("list_roles").paginate() for x in p["Roles"]]
        users = [x for p in iam.get_paginator("list_users").paginate() for x in p["Users"]]
        since = datetime(2026, 12, 1, tzinfo=timezone.utc)
        OUT["new_roles"] = [[x["RoleName"], x["Path"], str(x["CreateDate"])] for x in roles if x["CreateDate"] >= since]
        OUT["users"] = [[x["UserName"], str(x["CreateDate"])] for x in users]

        def used(x):
            try:
                j = iam.generate_service_last_accessed_details(Arn=x["Arn"])["JobId"]
                for _ in range(40):
                    g = iam.get_service_last_accessed_details(JobId=j)
                    if g["JobStatus"] != "IN_PROGRESS":
                        break
                    time.sleep(1.5)
                rows = list(g.get("ServicesLastAccessed", []))
                while g.get("IsTruncated"):
                    g = iam.get_service_last_accessed_details(JobId=j, Marker=g["Marker"])
                    rows += g.get("ServicesLastAccessed", [])
                return [[x["Arn"].split(":", 5)[-1], s["ServiceNamespace"], str(s["LastAuthenticated"])] for s in rows if s.get("LastAuthenticated") and "amplify" in s["ServiceNamespace"]]
            except Exception as e:  # noqa: BLE001
                return [[x["Arn"].split(":", 5)[-1], type(e).__name__, ""]]
        with cf.ThreadPoolExecutor(8) as ex:
            OUT["amplify_used_by"] = [y for got in ex.map(used, users + roles) for y in got]
        w = [x for x in (OUT["walker"].get("runs", []) if isinstance(OUT["walker"], dict) else [])] + [x for x in (OUT["bank"].get("runs", []) if isinstance(OUT["bank"], dict) else [])]
        r.log("runs of our two FMP banks with their own byte count: %d" % len(w))
        r.log("engines with an FMP setting: %d; new roles since Dec 1: %d" % (len(names), len(OUT["new_roles"])))
        r.lines += ["<!-- SEALED", sealed_report.seal(base64.b64encode(gzip.compress(json.dumps(OUT, default=str).encode())).decode(), (ROOT / "aws/ops/checks/sealed_report_172.pem").read_text()), "SEALED-END -->"]
        r.ok("read only")


if __name__ == "__main__":
    raise SystemExit(main())
