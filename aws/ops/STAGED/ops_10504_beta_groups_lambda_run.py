"""ops 10504 - Beta vs leaders 2.0.0 (Khalid, 2026-12-22): run the deployed Lambda once, as the daily schedule will.

Invokes justhodl-beta-leaders synchronously with no event (the daily path), checks it finishes inside its 900 s limit,
and that data/beta-leaders/groups.json and a few group files were rewritten by it. Read-only apart from that one run.
"""
from pathlib import Path
import json
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

NAME = "ops_10504_beta_groups_lambda_run"

with report(NAME) as r:
    import boto3
    from botocore.config import Config
    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=960, retries={"max_attempts": 0}))
    s3 = boto3.client("s3", region_name="us-east-1")
    cfg = lam.get_function_configuration(FunctionName="justhodl-beta-leaders")
    r.log("lambda %s, %s MB, %s s, %s" % (cfg.get("LastModified"), cfg.get("MemorySize"), cfg.get("Timeout"), cfg.get("LastUpdateStatus")))
    t0 = time.time()
    resp = lam.invoke(FunctionName="justhodl-beta-leaders", InvocationType="RequestResponse", Payload=b"{}")
    dt = time.time() - t0
    body = resp["Payload"].read().decode("utf-8", "replace")
    r.log("took %.0f s, status %s, error %s" % (dt, resp.get("StatusCode"), resp.get("FunctionError")))
    r.log("answer: " + body[:3000])
    for key in ["data/beta-leaders/groups.json", "data/beta-leaders/g/crypto.json", "data/beta-leaders/g/semis.json",
                "data/beta-leaders/g/gold.json", "data/beta-leaders.json"]:
        h = s3.head_object(Bucket="justhodl-dashboard-live", Key=key)
        r.log("%s written %s (%d bytes)" % (key, h["LastModified"].isoformat(), h["ContentLength"]))
    g = json.loads(s3.get_object(Bucket="justhodl-dashboard-live", Key="data/beta-leaders/groups.json")["Body"].read())
    r.log("groups.json version %s, %d groups" % (g.get("version"), len(g.get("groups") or [])))
    if resp.get("FunctionError") or dt > 900:
        raise SystemExit("Lambda run failed or overran")
