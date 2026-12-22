"""ops 10505 - Beta vs leaders 2.0.1 (compact prices after the 3 GB out-of-memory stop) (Khalid, 2026-12-22): run the deployed Lambda once, as the daily schedule will.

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

NAME = "ops_10505_beta_groups_lambda_rerun"

with report(NAME) as r:
    import boto3
    from botocore.config import Config
    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=960, retries={"max_attempts": 0}))
    s3 = boto3.client("s3", region_name="us-east-1")
    for _ in range(60):                                   # wait for the 2.0.1 deploy
        src = lam.get_function(FunctionName="justhodl-beta-leaders")
        cfg = src["Configuration"]
        if "2.0.1" in (cfg.get("Description") or "") or cfg.get("LastModified", "") > "2026-12-22T06:40":
            break
        time.sleep(30)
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
