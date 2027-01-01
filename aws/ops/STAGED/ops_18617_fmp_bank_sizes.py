"""ops 18617 - READ-ONLY: what the two FMP banks fetch each day, file by file, what they still have waiting, and the stored lists that engines already hold. No FMP request. Sealed."""
from datetime import datetime, timezone, timedelta
from pathlib import Path
import base64
import gzip
import json
import sys

ROOT = Path(__file__).resolve().parents[3]
for p in ("aws/ops", "aws/ops/checks", "aws/shared"):
    sys.path.insert(0, str(ROOT / p))
LIVE = "justhodl-dashboard-live"


def main():
    import boto3
    from ops_report import report
    import sealed_report
    s3, lam, logs, cw = (boto3.client(x, region_name="us-east-1") for x in ("s3", "lambda", "logs", "cloudwatch"))
    OUT = {}
    with report("ops_18617_fmp_bank_sizes") as r:
        r.heading("ops 18617 - what the FMP banks fetch")
        b = json.loads(s3.get_object(Bucket=LIVE, Key="data/warm/fmp-bank/_state/state.json")["Body"].read())
        OUT["bank"] = {k: b[k] for k in b if k not in ("hashes", "key_status")}
        w = json.loads(s3.get_object(Bucket=LIVE, Key="data/warm/fmp/_state/state.json")["Body"].read())
        OUT["walker"] = {k: w[k] for k in ("datasets", "phase", "runs", "started_at", "universe_counts", "whole_reads")}
        OUT["env"] = {n: {k: v for k, v in (lam.get_function_configuration(FunctionName=n).get("Environment", {}).get("Variables") or {}).items() if "BUDGET" in k or "BYTES" in k or "SHARE" in k or "HOLD" in k or "RPS" in k} for n in ("justhodl-fmp-bank", "justhodl-fmp-walker")}
        for n in ("justhodl-fmp-bank", "justhodl-fmp-walker"):
            since = datetime.now(timezone.utc) - timedelta(hours=5)
            ev = [e["message"].strip()[:300] for p in logs.get_paginator("filter_log_events").paginate(logGroupName="/aws/lambda/" + n, startTime=int(since.timestamp() * 1000), PaginationConfig={"MaxItems": 300}) for e in p["events"]]
            OUT["log_" + n] = ev
            m = cw.get_metric_statistics(Namespace="AWS/Lambda", MetricName="Duration", Dimensions=[{"Name": "FunctionName", "Value": n}], StartTime=datetime(2026, 11, 28, tzinfo=timezone.utc), EndTime=datetime.now(timezone.utc), Period=86400, Statistics=["Sum"])
            OUT["dur_" + n] = sorted((str(x["Timestamp"])[:10], round(x["Sum"] / 1000)) for x in m["Datapoints"])
        keys = [(o["Key"], o["Size"], str(o["LastModified"])[:16]) for p in s3.get_paginator("list_objects_v2").paginate(Bucket=LIVE, Prefix="data/warm/fmp-bank/") for o in p.get("Contents", [])]
        cut = str(datetime.now(timezone.utc) - timedelta(hours=30))[:16]
        OUT["bank_new"] = [k for k in keys if k[2] > cut][:600]
        OUT["bank_files"] = len(keys)
        r.log("bank files %d, written in the last 30 hours %d" % (len(keys), len(OUT["bank_new"])))
        r.lines += ["<!-- SEALED", sealed_report.seal(base64.b64encode(gzip.compress(json.dumps(OUT, default=str).encode())).decode(), (ROOT / "aws/ops/checks/sealed_report_172.pem").read_text()), "SEALED-END -->"]
        r.ok("read")


if __name__ == "__main__":
    raise SystemExit(main())
