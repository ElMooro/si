"""ops 15002 - read-only: the last runs of justhodl-pick-models (CloudWatch log lines since 01:00 UTC Dec 22), its config and
_state.json, to see why the 1.2.0 run started by ops 15001 did not publish. Changes nothing."""
from pathlib import Path
import json
import sys
import time

import boto3

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

FN = "justhodl-pick-models"
with report("ops_15002_pick_models_logs") as r:
    lam = boto3.client("lambda", region_name="us-east-1")
    c = lam.get_function_configuration(FunctionName=FN)
    r.kv(timeout=c.get("Timeout"), memory=c.get("MemorySize"), modified=c.get("LastModified"), sha=c.get("CodeSha256"), state=c.get("State"), update=c.get("LastUpdateStatus"))
    logs = boto3.client("logs", region_name="us-east-1")
    start = int(time.mktime(time.strptime("2026-12-22 01:00", "%Y-%m-%d %H:%M"))) * 1000
    ev = []
    kw = {"logGroupName": "/aws/lambda/" + FN, "startTime": start, "limit": 10000}
    while True:
        resp = logs.filter_log_events(**kw)
        ev += resp.get("events", [])
        if not resp.get("nextToken") or len(ev) > 4000:
            break
        kw["nextToken"] = resp["nextToken"]
    r.kv(events=len(ev))
    for e in ev[-160:]:
        r.log(e["message"].strip()[:600])
    r.ok("read %d log lines" % len(ev))
