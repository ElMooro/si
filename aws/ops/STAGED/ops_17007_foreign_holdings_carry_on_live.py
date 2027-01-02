"""ops 17007 - puts justhodl-sovereign-fiscal 1.1.0 in place and runs it once.

Foreign holdings of Treasuries stopped at December 2025 because the Treasury's history file is yearly.
1.1.0 adds the newer months from the Treasury's by-country survey already in the bucket.
WAY BACK: redeploy the version before this commit with the Deploy Lambdas workflow.
"""
import json
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws/ops"))
FN = "justhodl-sovereign-fiscal"
BUCKET = "justhodl-dashboard-live"
KEY = "data/sovereign-fiscal.json"


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    import _lambda_deploy_helpers as H
    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=600, retries={"max_attempts": 0}))
    s3 = boto3.client("s3", region_name="us-east-1")
    with report("ops_17007_foreign_holdings_carry_on_live") as r:
        r.heading("ops 17007 - foreign holdings of Treasuries up to the newest month")
        folder = ROOT / "aws/lambdas" / FN / "source"
        if "def carry_on" not in (folder / "lambda_function.py").read_text(encoding="utf-8"):
            r.fail("main does not carry the change")
            sys.exit(1)
        before = json.loads(s3.get_object(Bucket=BUCKET, Key=KEY)["Body"].read())
        z = H.build_zip(folder)
        for _ in range(10):
            try:
                lam.update_function_code(FunctionName=FN, ZipFile=z)
                break
            except lam.exceptions.ResourceConflictException:
                time.sleep(15)
        lam.get_waiter("function_updated_v2").wait(FunctionName=FN)
        out = lam.invoke(FunctionName=FN, Payload=b"{}")
        out["Payload"].read()
        live = json.loads(s3.get_object(Bucket=BUCKET, Key=KEY)["Body"].read())
        t = live["tic"]
        r.kv(function_error=out.get("FunctionError"), version=live.get("version"), before=before["tic"]["as_of"], after=t["as_of"],
             holders=len(t["holders"]), carried_on=t.get("carried_on"), not_carried_on=str(t.get("not_carried_on")))
        ok = not out.get("FunctionError") and live.get("version") == "1.1.0" and t["as_of"] > before["tic"]["as_of"] and len(t["holders"]) >= len(before["tic"]["holders"])
        for x in live.get("reads", []):
            r.log(x)
        if not ok:
            r.fail("the newer months are not in the document")
            sys.exit(1)
        r.ok("newer months are in")


if __name__ == "__main__":
    main()
