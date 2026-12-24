"""ops 17223 - nothing of ours runs outside us-east-1 and the backup region us-west-2, so the engines' roles and the release sign-in may no longer make anything
elsewhere (Khalid, 2026-12-24 16:00 UTC: "Do all three"; choice 1, tighten old access).  One policy that only denies; reading, listing and stopping engines stay
possible everywhere, because the second spending guard looks at every region.  Proven by IAM's own simulation before and after, for what must stay possible too.
Undo: --undo detaches it."""
from pathlib import Path
import json
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
ACC, NAME, GROUP = "857687956942", "justhodl-deny-other-regions", "jh-automation"
ARN = "arn:aws:iam::%s:policy/%s" % (ACC, NAME)
ROLES = ["lambda-execution-role", "liquidity-agent-role-v2", "chatgpt-agent-self-modify", "daily-liquidity-role", "MacroFinancialIntelligenceRole", "openbb-lambda-role", "economyapi-lambda-role"]
HOMES = ["us-east-1", "us-west-2"]
FREE = ["iam:*", "sts:*", "s3:Get*", "s3:List*", "s3:HeadBucket", "lambda:Get*", "lambda:List*", "lambda:PutFunctionConcurrency", "ec2:Describe*", "ec2:Get*", "logs:Describe*", "logs:Get*", "logs:Filter*",
        "cloudwatch:Get*", "cloudwatch:List*", "cloudwatch:Describe*", "dynamodb:List*", "dynamodb:Describe*", "es:List*", "es:Describe*", "elasticloadbalancing:Describe*", "sagemaker:List*", "sagemaker:Describe*",
        "secretsmanager:ListSecrets", "servicequotas:Get*", "servicequotas:List*", "tag:Get*", "sns:List*", "sns:Get*", "sqs:List*", "sqs:Get*", "ssm:Describe*", "ssm:Get*", "states:List*", "states:Describe*",
        "cloudfront:*", "route53:*", "budgets:*", "ce:*", "cur:*", "pricing:*", "support:*", "health:*", "trustedadvisor:*", "account:*", "organizations:*", "dataexchange:*", "aws-marketplace:*",
        "compute-optimizer:Get*", "cloudtrail:LookupEvents", "cloudtrail:Describe*", "globalaccelerator:Describe*", "globalaccelerator:List*"]
DOC = {"Version": "2012-10-17", "Statement": [{"Sid": "OnlyOurRegions", "Effect": "Deny", "NotAction": FREE, "Resource": "*", "Condition": {"StringNotEquals": {"aws:RequestedRegion": HOMES}}}]}


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    iam = boto3.client("iam", region_name="us-east-1", config=Config(retries={"max_attempts": 10, "mode": "adaptive"}))
    lam = boto3.client("lambda", region_name="us-east-1")
    who = {"release": "arn:aws:iam::%s:user/github-actions-justhodl" % ACC, "engines": "arn:aws:iam::%s:role/lambda-execution-role" % ACC}

    def may(arn, actions, region):
        got = iam.simulate_principal_policy(PolicySourceArn=arn, ActionNames=actions, ContextEntries=[{"ContextKeyName": "aws:RequestedRegion", "ContextKeyValues": [region], "ContextKeyType": "string"}])
        return {e["EvalActionName"]: e["EvalDecision"] for e in got["EvaluationResults"]}
    with report("ops_17223_our_regions_only") as r:
        r.heading("ops 17223 - our two regions only")

        def off():
            for n in ROLES:
                if ARN in [p["PolicyArn"] for p in iam.list_attached_role_policies(RoleName=n)["AttachedPolicies"]]:
                    iam.detach_role_policy(RoleName=n, PolicyArn=ARN)
            if ARN in [p["PolicyArn"] for p in iam.list_attached_group_policies(GroupName=GROUP)["AttachedPolicies"]]:
                iam.detach_group_policy(GroupName=GROUP, PolicyArn=ARN)
        if "--undo" in sys.argv:
            off()
            r.ok("detached everywhere")
            return 0
        home = {k: {g: may(a, ["lambda:UpdateFunctionCode", "lambda:InvokeFunction", "s3:PutObject", "dynamodb:PutItem", "sns:Publish", "ssm:GetParameter", "logs:PutLogEvents", "events:PutRule"], g) for g in HOMES} for k, a in who.items()}
        try:
            iam.create_policy(PolicyName=NAME, PolicyDocument=json.dumps(DOC, separators=(",", ":")), Description="Deny making or running anything outside us-east-1 and us-west-2 (ops 17223)")
        except iam.exceptions.EntityAlreadyExistsException:
            r.log("the policy is there already")
        for n in ROLES:                                             # the engines first, then the release sign-in
            iam.attach_role_policy(RoleName=n, PolicyArn=ARN)
        iam.attach_group_policy(GroupName=GROUP, PolicyArn=ARN)
        time.sleep(25)
        after = {k: {g: may(a, list(home[k][g]), g) for g in HOMES} for k, a in who.items()}
        away = {k: may(a, ["lambda:CreateFunction", "lambda:InvokeFunction", "s3:CreateBucket", "dynamodb:CreateTable", "sns:Publish", "events:PutRule"], "eu-west-1") for k, a in who.items()}
        guard = may(who["release"], ["lambda:ListFunctions", "lambda:GetFunctionConcurrency", "lambda:PutFunctionConcurrency"], "eu-west-1")
        live = lam.list_functions(MaxItems=1)["Functions"] and boto3.client("lambda", region_name="eu-west-1").list_functions(MaxItems=1)["Functions"] == []
        good = after == home and not any(v == "allowed" for x in away.values() for v in x.values()) and all(v == "allowed" for v in guard.values()) and live
        r.log("at home everything as before: %s; elsewhere nothing can be made or run: %s; the guard can still look and stop: %s" % (
            after == home, not any(v == "allowed" for x in away.values() for v in x.values()), all(v == "allowed" for v in guard.values())))
        if not good:
            off()
            r.fail("not as planned, taken off again")
            return 1
        r.ok("on for %d roles and the release sign-in" % len(ROLES))


if __name__ == "__main__":
    raise SystemExit(main())
