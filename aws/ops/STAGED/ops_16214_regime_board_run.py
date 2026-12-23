"""The regime board's repaired method (page audit, Khalid, 2026-12-23 17:39 UTC): a dry run first, then the board itself."""
from pathlib import Path
import json
import sys

import boto3
from botocore.config import Config

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

FN = "justhodl-regime-board"
with report("ops_16214_regime_board_run") as r:
    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=920, retries={"max_attempts": 0}))
    for payload in ({"dry": True}, {}):
        out = lam.invoke(FunctionName=FN, Payload=json.dumps(payload).encode())
        text = out["Payload"].read().decode()
        (r.fail if out.get("FunctionError") else r.ok)("%s: %s" % (json.dumps(payload), text[:2500]))
        if out.get("FunctionError"):
            break
