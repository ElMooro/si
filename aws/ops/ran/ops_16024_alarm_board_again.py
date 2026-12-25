"""ops 16024 - the alarm board ran at 14:33 UTC on Dec 25 while the symbol engine it reads FRED through was held, so its black swan
block came out with no parts. Its lines are served from saved answers now: run it once more and count the parts of each block."""
from pathlib import Path
import json
import sys

import boto3
from botocore.config import Config

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from ops_report import report  # noqa: E402

R, bad = "us-east-1", []
with report("ops_16024_alarm_board_again") as rep:
    lam = boto3.client("lambda", region_name=R, config=Config(read_timeout=620, retries={"max_attempts": 0}))
    out = lam.invoke(FunctionName="justhodl-alarm-board", Payload=b"{}")
    out["Payload"].read()
    doc = json.loads(boto3.client("s3", region_name=R).get_object(Bucket="justhodl-dashboard-live", Key="data/alarm-board.json")["Body"].read())
    for b in doc["blocks"]:
        parts = [m for m in b.get("measures") or [] if isinstance(m.get("value"), (int, float))]
        rep.log("%s: %d parts with a value, %d reasons" % (b["id"], len(parts), len(b.get("why") or [])))
        if not parts:
            bad.append(b["id"])
    rep.log("engine error: %s; written %s; not read: %s" % (out.get("FunctionError"), doc["generated_at"], doc.get("missing")))
sys.exit(1 if bad or out.get("FunctionError") else 0)
