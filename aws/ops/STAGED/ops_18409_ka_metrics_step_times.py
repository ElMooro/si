"""ops 18409 - justhodl-ka-metrics: its scheduled run now logs how long the data refresh and the AI analysis each
took (Dec 25's 13:46 UTC run hit the 600 s limit, the retry took 341 s; Dec 24's three runs hit 300 s). This op puts
the code in place and does NOT run the engine (its next scheduled run is 13:46 UTC). No keys are printed."""
from pathlib import Path
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "aws" / "ops"), str(ROOT / "aws" / "shared")]
FN = "justhodl-ka-metrics"


def main():
    import boto3
    from ops_report import report
    import _lambda_deploy_helpers as H
    lam = boto3.client("lambda", region_name="us-east-1")
    with report("ops_18409_ka_metrics_step_times") as r:
        r.heading("ops 18409 - KA metrics logs its step times (no run)")
        if "[ka-metrics] refresh" not in (ROOT / "aws" / "lambdas" / FN / "source" / "lambda_function.py").read_text():
            r.fail("main does not carry the step times")
            sys.exit(1)
        z = H.build_zip(ROOT / "aws" / "lambdas" / FN / "source")
        for _ in range(10):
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
        r.kv(modified=c.get("LastModified"), status=c.get("LastUpdateStatus"), timeout=c.get("Timeout"), bytes=len(z))
        if c.get("LastUpdateStatus") == "Successful":
            r.ok("code in place; the 13:46 UTC run will log its step times")
        else:
            r.fail("update did not settle")
            sys.exit(1)


if __name__ == "__main__":
    main()
