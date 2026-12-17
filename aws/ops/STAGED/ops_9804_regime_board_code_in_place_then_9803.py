#!/usr/bin/env python3
"""ops 9804 - put justhodl-regime-board 1.1.x in place directly, then run ops 9803 (inputs copy and the real run).

Every Deploy Lambdas run since 06:38 UTC on 2026-12-17 has been waiting behind one dispatched deploy that only got a
runner at 08:07, so the regime board's code (pushed 07:47 and 08:02) has not reached AWS. This op zips the engine's
source the same way the deploy does (shared modules first, the engine's own files win), updates only the code, waits
for the update to settle and then runs ops 9803, which finds the new code at once. The queued deploys will later put
the same code in place again. No keys are printed.

Khalid, 2026-12-17 05:34 UTC: "It shoudl run against history before presenting it".
"""
from pathlib import Path
import subprocess
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
NAME = "ops_9804_regime_board_code_in_place_then_9803"
FN = "justhodl-regime-board"


def main():
    import boto3
    from ops_report import report
    import _lambda_deploy_helpers as H
    with report(NAME) as r:
        r.heading("ops 9804 - regime board code in place, then ops 9803")
        lam = boto3.client("lambda", region_name="us-east-1")
        src = (ROOT / "aws" / "lambdas" / FN / "source" / "lambda_function.py").read_text()
        if 'VERSION = "1.1.2"' not in src:
            r.fail("main does not carry 1.1.2")
            sys.exit(1)
        t = subprocess.run([sys.executable, str(ROOT / "aws" / "lambdas" / FN / "tests" / "run_tests.py")],
                           cwd=str(ROOT), capture_output=True, text=True)
        r.log("engine tests: %s" % (t.stdout.strip().splitlines() or ["?"])[-1])
        if t.returncode != 0:
            r.fail(t.stdout[-1500:] + t.stderr[-800:])
            sys.exit(1)
        z = H.build_zip(ROOT / "aws" / "lambdas" / FN / "source")
        for i in range(10):
            try:
                lam.update_function_code(FunctionName=FN, ZipFile=z)
                break
            except lam.exceptions.ResourceConflictException:
                time.sleep(15)
        c = {}
        for _ in range(60):
            time.sleep(5)
            c = lam.get_function_configuration(FunctionName=FN)
            if c.get("State") == "Active" and c.get("LastUpdateStatus") in (None, "Successful"):
                break
        if c.get("LastUpdateStatus") != "Successful":
            r.fail("code update did not settle: %s" % c.get("LastUpdateStatus"))
            sys.exit(1)
        r.ok("code in place, %d bytes, modified %s" % (len(z), c.get("LastModified")))
    p = subprocess.run([sys.executable, str(ROOT / "aws" / "ops" / "STAGED" / "ops_9803_regime_board_wider_universe_and_inputs.py")], cwd=str(ROOT))
    sys.exit(p.returncode)


if __name__ == "__main__":
    main()
