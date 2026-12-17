#!/usr/bin/env python3
"""ops 8904 - bridge deploy of justhodl-gamma-vol 1.0.0 while the deploy-lambdas queue is ~17 runs long.

Khalid, 2026-12-17 05:06 UTC: "I like these build all of them" (items 4 + 7). Creates the function from
aws/lambdas/justhodl-gamma-vol (config.json values: python3.12, 2048 MB, 900 s, lambda-execution-role) with the shared
helper, then writes its EventBridge Scheduler schedule with the deploy pipeline's own scripts/apply_direct_scheduler.py,
so the queued deploy (run 49987552165) later finds an existing function whose schedule already matches config.json and
simply updates it. Nothing else changes. Undo: delete the function and the schedule justhodl-gamma-vol-daily."""
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "scripts"))

import boto3  # noqa: E402
from ops_report import report  # noqa: E402
import _lambda_deploy_helpers as H  # noqa: E402
import apply_direct_scheduler as S  # noqa: E402

FN = "justhodl-gamma-vol"
SRC = ROOT / "aws" / "lambdas" / FN

with report("ops_8904_gamma_vol_bridge_deploy") as r:
    cfg = json.loads((SRC / "config.json").read_text())
    if H.ROLE_ARN != cfg["role_arn"]:
        r.fail("role differs from config.json; not deployed")
        sys.exit(1)
    z = H.build_zip(SRC / "source")
    r.log("zip %d bytes" % len(z))
    H.create_or_update_lambda(report=r, function_name=FN, zip_bytes=z, env_vars=cfg["env"], timeout=cfg["timeout"],
                              memory=cfg["memory"], description=cfg["description"][:256], reserved_concurrency=None,
                              create_function_url=False, ephemeral_storage=None)
    arn = boto3.client("lambda", region_name="us-east-1").get_function(FunctionName=FN)["Configuration"]["FunctionArn"]
    out = S.apply(boto3.client("scheduler", region_name="us-east-1"), cfg, arn)
    r.log("scheduler %s" % json.dumps(out))
    sch = boto3.client("scheduler", region_name="us-east-1").get_schedule(Name=cfg["eventbridge_scheduler"]["schedule_name"])
    r.ok("schedule %s %s %s" % (sch["Name"], sch["ScheduleExpression"], sch["State"]))
    c = boto3.client("lambda", region_name="us-east-1").get_function_configuration(FunctionName=FN)
    r.ok("function %s %s MB %s s, modified %s" % (FN, c["MemorySize"], c["Timeout"], c["LastModified"]))
