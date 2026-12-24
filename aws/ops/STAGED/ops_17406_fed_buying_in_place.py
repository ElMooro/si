#!/usr/bin/env python3
"""ops 17406 - justhodl-fed-buying put in place from the repository while its deployment waits behind other runs (Khalid Dec 24 14:21
UTC, the Fed's buying of US Treasuries).  The same settings the deploy script uses: its config.json, failed-message queue, tracing;
its daily schedule through scripts/apply_direct_scheduler.py.  Makes the function only if it isn't there.  Then ops 17402: retries 0,
one live run, figures compared with the New York Fed's own.  Prints no keys."""
from pathlib import Path
import importlib.util
import json
import sys

ROOT = Path(__file__).resolve().parents[3]
for p in ("aws/ops", "scripts"):
    sys.path.insert(0, str(ROOT / p))
NAME, FN = "ops_17406_fed_buying_in_place", "justhodl-fed-buying"


def main():
    import boto3
    from ops_report import report
    from _lambda_deploy_helpers import build_zip
    import apply_direct_scheduler as sched
    with report(NAME) as r:
        lam = boto3.client("lambda", region_name="us-east-1")
        c = json.loads((ROOT / "aws/lambdas" / FN / "config.json").read_text())
        try:
            arn = lam.get_function(FunctionName=FN)["Configuration"]["FunctionArn"]
            r.log("already there: nothing made")
        except lam.exceptions.ResourceNotFoundException:
            z = build_zip(ROOT / "aws/lambdas" / FN / "source")
            arn = lam.create_function(FunctionName=FN, Runtime=c["runtime"], Role=c["role_arn"], Handler=c["handler"], Code={"ZipFile": z}, Description=c["description"][:256], Timeout=c["timeout"], MemorySize=c["memory"],
                                      Architectures=c["architectures"], Environment={"Variables": c["env"]}, TracingConfig={"Mode": "Active"},
                                      DeadLetterConfig={"TargetArn": "arn:aws:sqs:us-east-1:857687956942:justhodl-dlq-default"})["FunctionArn"]
            lam.get_waiter("function_active_v2").wait(FunctionName=FN)
            r.ok("made %s, %d bytes, %s, %s MB" % (FN, len(z), c["architectures"][0], c["memory"]))
        r.ok(json.dumps(sched.apply(boto3.client("scheduler", region_name="us-east-1"), c, arn)))
    spec = importlib.util.spec_from_file_location("first", next((ROOT / "aws/ops/STAGED").glob("ops_17402_*.py")))
    first = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(first)
    first.main()


if __name__ == "__main__":
    main()
