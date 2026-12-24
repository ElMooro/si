"""ops 17226 - READ-ONLY, names and dates only, never a value: (1) keep what the cleanup block would remove as evidence of the leaked OPENBB key's use (dates of
the nine old secrets, the two servers' records, IAM's record of the key's use) in the private ops bucket; (2) which engines carry a setting NAMED like a provider
key and still run, which Parameter Store names exist and when they were last changed, and how often those engines logged a refusal from a provider this week.
Asked by the coordinator on 2026-12-24 16:52 UTC after Khalid's "Do all three"."""
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path
import base64
import gzip
import json
import re
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
for p in ("aws/ops", "aws/ops/checks"):
    sys.path.insert(0, str(ROOT / p))
PRIVATE, EVID = "justhodl-ops-private-857687956942", "evidence/openbb-key-2026-12-03/"
PROV = [("GitHub", r"^TOKEN$|GITHUB|_PAT$"), ("Anthropic", "ANTHROPIC|CLAUDE"), ("FMP", r"^FMP"), ("CoinMarketCap", "^CMC|COINMARKETCAP"), ("Telegram", "TELEGRAM"), ("FRED", "^FRED"), ("NewsAPI", "^NEWS"), ("BEA", "^BEA"), ("BLS", "^BLS"), ("Census", "^CENSUS"),
        ("EIA", "^EIA"), ("Alpha Vantage", "^ALPHA|^AV_KEY"), ("Tiingo", "^TIINGO"), ("PJM", "^PJM"), ("Nasdaq", "^NASDAQ|^NQ_PROXY"), ("Polygon", "^POLY|^MASSIVE"), ("Trading Economics", "^TE_API"), ("own", "JH_SERVICE|INGEST_TOKEN|FEEDBACK_AUTH")]


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    import sealed_report

    def C(n):
        return boto3.client(n, region_name="us-east-1", config=Config(retries={"max_attempts": 10, "mode": "adaptive"}))
    s3, lam, ssm, sm, iam, cw, ec2, logs = (C(x) for x in ("s3", "lambda", "ssm", "secretsmanager", "iam", "cloudwatch", "ec2", "logs"))

    def pages(c, op, key, **kw):
        return [x for p in c.get_paginator(op).paginate(**kw) for x in p.get(key, [])]
    now, OUT = datetime.now(timezone.utc), {}
    with report("ops_17226_names_and_evidence") as r:
        r.heading("ops 17226 - evidence kept, names of the settings that hold keys (read only)")
        listing = pages(sm, "list_secrets", "SecretList", IncludePlannedDeletion=True)
        arn = "arn:aws:iam::857687956942:user/OPENBB"
        job = iam.generate_service_last_accessed_details(Arn=arn, Granularity="ACTION_LEVEL")["JobId"]
        for _ in range(40):
            g = iam.get_service_last_accessed_details(JobId=job)
            if g["JobStatus"] != "IN_PROGRESS":
                break
            time.sleep(1.5)
        rows = list(g["ServicesLastAccessed"])
        while g.get("IsTruncated"):
            g = iam.get_service_last_accessed_details(JobId=job, Marker=g["Marker"])
            rows += g["ServicesLastAccessed"]
        ev = {"taken": now.isoformat(), "secrets": listing, "servers": ec2.describe_instances()["Reservations"], "disks": ec2.describe_volumes()["Volumes"], "openbb_last_use": rows}
        key = EVID + "before-cleanup-%s.json.gz" % now.strftime("%Y%m%dT%H%M%SZ")
        s3.put_object(Bucket=PRIVATE, Key=key, Body=gzip.compress(json.dumps(ev, default=str).encode()), ServerSideEncryption="AES256")
        OUT["evidence"] = [[o["Key"], o["Size"]] for o in s3.list_objects_v2(Bucket=PRIVATE, Prefix="evidence/")["Contents"]]
        try:
            OUT["private_rules"] = [[x.get("ID"), x["Status"], x.get("Filter") or x.get("Prefix"), x.get("Expiration")] for x in s3.get_bucket_lifecycle_configuration(Bucket=PRIVATE)["Rules"]]
        except Exception as e:  # noqa: BLE001
            OUT["private_rules"] = type(e).__name__
        OUT["may"] = {e["EvalActionName"]: e["EvalDecision"] for e in iam.simulate_principal_policy(PolicySourceArn="arn:aws:iam::857687956942:user/github-actions-justhodl", ActionNames=["cloudtrail:LookupEvents", "support:DescribeCases", "ec2:CreateSnapshot"])["EvaluationResults"]}
        r.log("evidence kept privately: %d files" % len(OUT["evidence"]))
        by = defaultdict(set)
        for f in pages(lam, "list_functions", "Functions"):
            for k in (f.get("Environment", {}).get("Variables") or {}):          # the names only
                for p, rx in PROV:
                    if re.search(rx, k) and not k.startswith("S3_"):
                        by[p].add(f["FunctionName"])
                        break
        names = sorted({n for v in by.values() for n in v})
        runs, q = {}, [{"Id": "n%d" % i, "MetricStat": {"Metric": {"Namespace": "AWS/Lambda", "MetricName": "Invocations", "Dimensions": [{"Name": "FunctionName", "Value": n}]}, "Period": 86400, "Stat": "Sum"}} for i, n in enumerate(names)]
        for i in range(0, len(q), 480):
            for p in cw.get_paginator("get_metric_data").paginate(MetricDataQueries=q[i:i + 480], StartTime=now - timedelta(days=14), EndTime=now):
                for x in p["MetricDataResults"]:
                    n = names[int(x["Id"][1:])]
                    runs[n] = runs.get(n, 0) + sum(x["Values"])
        OUT["providers"] = {p: {"engines": len(v), "ran_14d": sum(1 for n in v if runs.get(n)), "most": sorted((n for n in v if runs.get(n)), key=lambda n: -runs[n])[:15]} for p, v in by.items()}
        OUT["ssm"] = {p["Name"]: [p["Type"], str(p["LastModifiedDate"])[:16]] for p in pages(ssm, "describe_parameters", "Parameters") if re.search("key|token|secret|auth|session|_id$", p["Name"], re.I)}
        OUT["refusals"] = {}
        for p in OUT["providers"]:                                               # counts only, no log line leaves this run
            for n in OUT["providers"][p]["most"][:3]:
                try:
                    c = 0
                    for pg in logs.get_paginator("filter_log_events").paginate(logGroupName="/aws/lambda/" + n, startTime=int((now - timedelta(days=3)).timestamp() * 1000), filterPattern='?"HTTP Error 401" ?"HTTP Error 403" ?"401 Unauthorized" ?"invalid api key" ?"Invalid API key" ?authentication_error', PaginationConfig={"MaxItems": 300}):
                        c += len(pg["events"])
                    OUT["refusals"].setdefault(p, []).append([n, int(runs[n]), c])
                except Exception as e:  # noqa: BLE001
                    OUT["refusals"].setdefault(p, []).append([n, int(runs[n]), type(e).__name__])
        r.log("providers named in engine settings: %d" % len(by))
        r.lines += ["<!-- SEALED", sealed_report.seal(base64.b64encode(gzip.compress(json.dumps(OUT, default=str).encode())).decode(), (ROOT / "aws/ops/checks/sealed_report_172.pem").read_text()), "SEALED-END -->"]
        r.ok("read only; no value read out, shown or stored")


if __name__ == "__main__":
    raise SystemExit(main())
