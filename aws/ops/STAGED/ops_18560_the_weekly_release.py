#!/usr/bin/env python3
"""ops 18560 - the Labor Department's weekly claims release (public domain, dol.gov/ui/data.pdf, the address its own data portal
gives for the newest numbers).  The engine asks once; if it is refused, that is the end of it.  Otherwise the text of its first
page is printed, so that a reader can be written.  Prints no keys."""
from pathlib import Path
import io
import json
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws/lambdas/justhodl-house-ptr-extract/source"))
import boto3
from botocore.config import Config

FN = "justhodl-direct-sources"


def main():
    from ops_report import report
    from _lambda_deploy_helpers import build_zip
    with report("ops_18560_the_weekly_release") as r:
        lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=120, retries={"max_attempts": 0}))
        lam.update_function_code(FunctionName=FN, ZipFile=build_zip(ROOT / "aws/lambdas" / FN / "source"), Architectures=["arm64"])
        while lam.get_function_configuration(FunctionName=FN)["LastUpdateStatus"] == "InProgress":
            time.sleep(3)
        a = json.loads(lam.invoke(FunctionName=FN, Payload=json.dumps({"look": "release"}).encode())["Payload"].read())
        r.log("the engine's one question: %s" % a)
        if not a.get("ok"):
            return
        from pypdf import PdfReader
        b = boto3.client("s3", region_name="us-east-1").get_object(Bucket="justhodl-dashboard-live", Key="data/warm/direct/_release.pdf")["Body"].read()
        d = PdfReader(io.BytesIO(b))
        r.log("%d pages" % len(d.pages))
        for i, p in enumerate(d.pages[:5]):
            r.section("page %d" % (i + 1))
            for ln in p.extract_text().split("\n")[:75]:
                r.lines.append("    " + ln)


if __name__ == "__main__":
    main()
