"""ops 16054 - read-only: could the roles that ops 16051 keeps out come back in by taking on another role of this account? Looks only at who each role trusts. Findings sealed."""
from pathlib import Path
import json
import sys

import boto3

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "aws/ops"), str(ROOT / "aws/ops/checks")]
from ops_report import report  # noqa: E402
import keep_out as K  # noqa: E402
import sealed_report  # noqa: E402


def main():
    iam, me = boto3.client("iam"), boto3.client("sts").get_caller_identity()["Account"]
    with report("ops_16054_side_doors") as rep:
        roles = [r for p in iam.get_paginator("list_roles").paginate() for r in p["Roles"]]
        kept = [r["Arn"] for r in roles if r["RoleName"].startswith(K.HOST)]
        doors, out = [], ["%d roles, %d kept out" % (len(roles), len(kept))]
        for r in roles:
            for s in r["AssumeRolePolicyDocument"].get("Statement", []):
                who = s.get("Principal", {})
                aws = ["*"] if who == "*" else who.get("AWS", []) if isinstance(who, dict) else []
                aws = [aws] if isinstance(aws, str) else aws
                if s.get("Effect") == "Allow" and any(x == "*" or x == me or x.endswith(":root") and ":%s:" % me in x or x in kept for x in aws):
                    doors.append(r["RoleName"])
                    out.append("TRUSTS THE ACCOUNT %s %s last used %s" % (r["RoleName"], json.dumps(s, default=str), iam.get_role(RoleName=r["RoleName"])["Role"].get("RoleLastUsed", {}).get("LastUsedDate")))
        for arn in kept:
            for d in doors:
                target = next(r["Arn"] for r in roles if r["RoleName"] == d)
                e = iam.simulate_principal_policy(PolicySourceArn=arn, ActionNames=["sts:AssumeRole"], ResourceArns=[target])["EvaluationResults"][0]
                out.append("%s -> %s: %s" % (arn.split("/")[-1], d, e["EvalDecision"]))
        try:
            cf = boto3.client("cloudformation")
            for st in (s for p in cf.get_paginator("describe_stacks").paginate() for s in p["Stacks"]):
                if st.get("RoleARN"):
                    out.append("STACK WITH ITS OWN ROLE %s %s" % (st["StackName"], st["RoleARN"]))
            out.append("stacks read")
        except Exception as e:  # noqa: BLE001
            out.append("stacks not readable: " + type(e).__name__)
        rep.lines.append("```\n" + sealed_report.seal("\n".join(out)) + "```\n")
        rep.log("done, sealed")


if __name__ == "__main__":
    main()
