#!/usr/bin/env python3
"""ops 18035 - the Labor Department's open data service (Khalid, 2026-12-25: "Give me link to get weekly jobless claims and i will
get a key").  Before he signs up: is the name of the saved key free, may the engine read it, and does the service answer the
engine at all (its public catalog, no key).  Puts justhodl-direct-sources 1.3.0 in place.  Prints names only, never a value."""
from pathlib import Path
import json
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
import boto3
from botocore.config import Config

FN, NAME = "justhodl-direct-sources", "/justhodl/dol/api-key"


def main():
    from ops_report import report
    from _lambda_deploy_helpers import build_zip
    with report("ops_18035_labor_key_ready") as r:
        ssm = boto3.client("ssm", region_name="us-east-1")
        names = [p["Name"] for pg in ssm.get_paginator("describe_parameters").paginate() for p in pg["Parameters"]]
        near = [n for n in names if any(w in n.lower() for w in ("dol", "labor", "doleta"))]
        r.log("%d saved names; near ours: %s; %s is %s" % (len(names), near, NAME, "TAKEN" if NAME in names else "free"))
        lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=200, retries={"max_attempts": 0}))
        role = lam.get_function_configuration(FunctionName=FN)["Role"]
        try:
            e = boto3.client("iam").simulate_principal_policy(PolicySourceArn=role, ActionNames=["ssm:GetParameter"], ResourceArns=["arn:aws:ssm:us-east-1:%s:parameter%s" % (role.split(":")[4], NAME)])["EvaluationResults"][0]["EvalDecision"]
            r.log("the engine's right to read that name: %s" % e)
        except Exception as e:  # noqa: BLE001
            r.log("the engine's right to read that name could not be asked: %s" % type(e).__name__)
        lam.update_function_code(FunctionName=FN, ZipFile=build_zip(ROOT / "aws/lambdas" / FN / "source"), Architectures=["arm64"])
        for _ in range(40):
            c = lam.get_function_configuration(FunctionName=FN)
            if c["LastUpdateStatus"] != "InProgress":
                break
            time.sleep(3)
        r.log("code in place: %s %s" % (c["LastUpdateStatus"], c["Architectures"]))
        a = lam.invoke(FunctionName=FN, Payload=json.dumps({"look": True}).encode())
        (r.fail if a.get("FunctionError") else r.ok)("the engine's own look: %s" % a["Payload"].read().decode()[:900])


if __name__ == "__main__":
    main()
