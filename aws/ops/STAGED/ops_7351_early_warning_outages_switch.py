#!/usr/bin/env python3
"""ops 7351 - READ ONLY: the internet-outages reading of justhodl-early-warning 1.1.1 is wired to the owner's token.

Khalid, 2026-12-10 21:29 UTC: "Lets work on these next" (world chip sales and internet outages). The outage reading
uses his own free Cloudflare Radar token, which he stores himself in SSM at /justhodl/cloudflare-radar-token. This op:
  A. confirms the deployed code is the repository's 1.1.1, byte for byte
  B. confirms the engine's role may read that parameter (a policy simulation; no value is read)
  C. says whether the parameter exists yet (its name only; the value is never read or logged)
  D. only while it does NOT exist: a dry run of that one reading, which must wait quietly, ask nothing and write nothing
"""
from pathlib import Path
import io
import json
import re
import sys
import urllib.request
import zipfile

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7351_early_warning_outages_switch"
ACCOUNT = "857687956942"
FN = "justhodl-early-warning"
PARAM = "/justhodl/cloudflare-radar-token"
ROLE = "arn:aws:iam::%s:role/lambda-execution-role" % ACCOUNT
FILES = ("lambda_function.py", "ew_common.py", "ew_money.py", "ew_industry.py", "ew_hazards.py", "managed_secret.py")


def clean(text):
    text = re.sub(r"[\w.+-]+\x40[\w-]+\.[\w.-]+", "***", str(text))
    text = re.sub(r"(?<![\d.])\d{12}(?![\d.])", "<account>", text)
    return re.sub(r"\b[A-Za-z0-9_\-]{40,}\b", "<long token>", text).replace("\n", " ")


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=300, retries={"max_attempts": 0}))
    fails = []
    with report(NAME) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(clean(text)[:1300])
            if not ok:
                fails.append(text)
            return ok

        r.heading("ops 7351 - internet outages wired to the owner's Cloudflare token (read only)")
        r.section("A. what is deployed")
        info = lam.get_function(FunctionName=FN)
        with urllib.request.urlopen(info["Code"]["Location"], timeout=60) as resp:          # signed address: never logged
            z = zipfile.ZipFile(io.BytesIO(resp.read()))

        def repo(n):
            p = ROOT / "aws/lambdas" / FN / "source" / n
            return (p if p.exists() else ROOT / "aws/shared" / n).read_bytes()
        same = all(n in z.namelist() and z.read(n) == repo(n) for n in FILES)
        check(same and b'VERSION = "1.1.1"' in z.read("lambda_function.py"), "the deployed code is the repository's 1.1.1, byte for byte (%s)" % ", ".join(FILES))

        r.section("B. the engine's role may read the parameter")
        arn = "arn:aws:ssm:us-east-1:%s:parameter%s" % (ACCOUNT, PARAM)
        try:
            res = boto3.client("iam").simulate_principal_policy(PolicySourceArn=ROLE, ActionNames=["ssm:GetParameter"], ResourceArns=[arn])
            dec = res["EvaluationResults"][0]["EvalDecision"]
            check(dec == "allowed", "lambda-execution-role and ssm:GetParameter on %s: %s" % (PARAM, dec))
        except Exception as e:  # noqa: BLE001
            r.warn("the policy simulation could not run from here (%s)" % type(e).__name__)

        r.section("C. does the token exist yet")
        found = boto3.client("ssm", region_name="us-east-1").describe_parameters(
            ParameterFilters=[{"Key": "Name", "Option": "Equals", "Values": [PARAM]}]).get("Parameters", [])
        if found:
            p = found[0]
            r.log("%s exists: type %s, last changed %s (value not read)" % (PARAM, p.get("Type"), str(p.get("LastModifiedDate"))[:19]))
            check(p.get("Type") == "SecureString", "it is stored encrypted (SecureString)")
            r.log("the next scheduled run (04:30 UTC) reads internet outages with it; nothing is run here")
        else:
            r.log("%s does not exist yet: the reading stays switched off" % PARAM)
            r.section("D. a dry run of that one reading")
            resp = lam.invoke(FunctionName=FN, InvocationType="RequestResponse", Payload=json.dumps({"dry_run": True, "only": ["internet-outages"]}).encode())
            out = json.loads(resp["Payload"].read() or b"{}")
            r.log("answer: %s" % clean(json.dumps(out))[:800])
            check(not resp.get("FunctionError") and out.get("waiting") == ["internet-outages"] and out.get("requests") == 0
                  and out.get("written") == 0 and not out.get("problems"),
                  "the reading waits quietly for the token: no request, nothing written, no problem reported")
        r.section("Verdict")
        r.kv(status="RED" if fails else "GREEN", token_exists=bool(found))
        if fails:
            r.fail("%d check(s) failed" % len(fails))
            sys.exit(1)
        r.ok("internet outages switch on by themselves once the token is stored")


if __name__ == "__main__":
    main()
