#!/usr/bin/env python3
"""ops 7424 - post Khalid's reply on AWS support case 179695706500222 (compromised OPENBB key).

Khalid 2026-12-11 04:46 UTC: "Yes remove both of them and send aws the response and do all the steps necessary to
resolve this manner". ops 7423 deleted both OPENBB access keys (read back: 0 keys); terminating the two old stopped
servers was refused to the runner (no ec2:TerminateInstances), so the reply only adds the key deletions.
Not re-runnable without care: each run adds one more communication to the case.
"""
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7424_aws_case_reply"
FLAGGED = "AKIA...SCQWI"  # masked 2026-12-11 after the key was deleted (ops 7423); secret scan blocks full key ids
USER = "OPENBB"
CASE_DISPLAY_ID = "179695706500222"

BODY = """Hello,

I have made the exposed access key AKIA...SCQWI for IAM user OPENBB inactive. None of my systems use that user, so no replacement key was needed.

I reviewed the account's IAM users, roles and policies and found no users, access keys, login profiles, roles or policies that I didn't create. I checked every region for EC2 instances, spot requests, fleets, launch templates and Lambda functions and found nothing unexpected. My charges this month look normal, about $5 to $10 a day, all in us-east-1. MFA is enabled on the root user.

I have since deleted the exposed key and the other, unused access key on the OPENBB user, so that user now has no access keys.

Please let me know if you need anything else to lift the restrictions on my account.

Khalid"""


def main():
    import boto3
    from ops_report import report
    ok = False
    with report(NAME) as r:
        r.heading("ops 7424 - reply on AWS support case %s" % CASE_DISPLAY_ID)
        keys = boto3.client("iam").list_access_keys(UserName=USER)["AccessKeyMetadata"]
        r.log("precheck: %d access keys on %s" % (len(keys), USER))
        if keys:
            r.fail("OPENBB still has keys; reply not sent")
        else:
            try:
                sup = boto3.client("support", region_name="us-east-1")
                cases = sup.describe_cases(displayId=CASE_DISPLAY_ID, includeResolvedCases=True)["cases"]
                if not cases:
                    r.fail("case not found by display id")
                else:
                    c = cases[0]
                    r.log("case: %s | status %s | subject %s" % (c.get("displayId"), c.get("status"), c.get("subject")))
                    sup.add_communication_to_case(caseId=c["caseId"], communicationBody=BODY)
                    r.log("communication added")
                    comms = sup.describe_communications(caseId=c["caseId"], maxResults=5)["communications"]
                    mine = [x for x in comms if x.get("body", "").strip().startswith("Hello,") and FLAGGED in x.get("body", "")]
                    r.log("read back: %d recent communications, ours present: %s (submitted %s)" % (
                        len(comms), bool(mine), mine[0].get("timeCreated") if mine else None))
                    if mine:
                        r.ok("reply posted on the case")
                        ok = True
                    else:
                        r.fail("reply not found on read back")
            except Exception as e:
                r.fail("support: %s" % e)
    if not ok:
        sys.exit(1)


if __name__ == "__main__":
    main()
