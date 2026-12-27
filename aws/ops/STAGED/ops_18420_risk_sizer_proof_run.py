"""ops 18420 - failing-engines task, Dec 27 (this thread now also claims ops 18420-18429). After ops 18419 moved
justhodl-risk-sizer's `live` alias to version 8 (main's code, current service secret), one run of `live` with an empty event,
as its daily start sends, to prove its private file is accepted. Prints the run's log tail; no value is printed."""
from pathlib import Path
import base64
import re
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "aws" / "ops"), str(ROOT / "aws" / "shared")]


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=300, retries={"max_attempts": 0}))
    with report("ops_18420_risk_sizer_proof_run") as r:
        r.heading("ops 18420 - risk sizer proof run")
        res = lam.invoke(FunctionName="justhodl-risk-sizer", Qualifier="live", Payload=b"{}", LogType="Tail")
        r.kv(status=res.get("StatusCode"), function_error=res.get("FunctionError") or "none", version=res.get("ExecutedVersion"))
        for line in base64.b64decode(res.get("LogResult", "")).decode(errors="replace").splitlines()[-14:]:
            if not line.startswith(("START", "END")):
                r.log(re.sub(r"(https?://[^\s?'\"]+)\?[^\s'\"]*", r"\1?...", line)[:260])
        if res.get("FunctionError"):
            r.fail("the run failed")


if __name__ == "__main__":
    main()
