#!/usr/bin/env python3
"""ops 7120 - a role of its own for justhodl-etf-global: it may read what the account is entitled to on AWS Data Exchange
and keep it in its own corner of the warehouse, and nothing else. APPLY, re-runnable.

Khalid subscribed to ETF Global's three free products on 2026-11-30 (16:35 ET) and asked that everything be made good on
this end. Something on this side has to be allowed to read them. Who - three tries, each recorded:

  1. NOT the ops runner. It is the IAM user github-actions-justhodl; the sealed guardrail justhodl-deny-rogue-compute
     (2026-10-20, docs/ops/RUNAWAY_GUARDRAILS.md Layer 0) forbids it to change a user's policies. Tried, refused. The
     seal is Khalid's and is not gone around: no policy on the runner's own groups (IAM would allow that - a gap he
     is told of), no role for the runner to take.
  2. Not the engines' shared role (lambda-execution-role): its inline policies are full (LimitExceeded) and it carries
     ten managed policies, the most a role may. And 160 engines have no business reading Data Exchange.
  3. A role for the ONE engine that reads it - what this op makes. The seal keeps role and policy management with the
     runner "for ops" (ops 6578's own words; ops 6574 made a role the same way), and this role is sealed like the rest.

justhodl-etf-global-role
  trusted by    lambda.amazonaws.com
  SEALED like every engine role: justhodl-deny-rogue-compute and justhodl-deny-fleet-self-modify attached (so it can
                start no billable service, change no function, role or policy, pass or assume no role)
  logs          AWSLambdaBasicExecutionRole
  inline dataexchange-entitled-read
                dataexchange: List/Get of data sets, revisions and assets; Get/Start/Cancel of a job;
                CreateJob ONLY for the three EXPORT job types. No subscribing, publishing, import, create or delete.
  inline etf-global-warehouse
                s3: Get/Put objects under data/warm/etf-global/ and etf-global/ of the live bucket, and listing those
                two prefixes. No other key of the bucket, no delete.
It prints policy NAMES and decisions, then proves by simulation what the role can and cannot do. Reversible: detach the
three policies, delete the two inline ones, delete the role. No key involved.
"""
from pathlib import Path
import json
import sys
import time

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

NAME = "ops_7120_data_exchange_read_grant"
ACCOUNT, LIVE = "857687956942", "justhodl-dashboard-live"
ROLE = "justhodl-etf-global-role"
TRUST = {"Version": "2012-10-17", "Statement": [{"Effect": "Allow", "Principal": {"Service": "lambda.amazonaws.com"}, "Action": "sts:AssumeRole"}]}
ATTACH = ("arn:aws:iam::%s:policy/justhodl-deny-rogue-compute" % ACCOUNT, "arn:aws:iam::%s:policy/justhodl-deny-fleet-self-modify" % ACCOUNT,
          "arn:aws:iam::aws:policy/service-role/AWSLambdaBasicExecutionRole")
READ = ["dataexchange:ListDataSets", "dataexchange:GetDataSet", "dataexchange:ListDataSetRevisions", "dataexchange:GetRevision", "dataexchange:ListRevisionAssets", "dataexchange:GetAsset",
        "dataexchange:GetJob", "dataexchange:StartJob", "dataexchange:CancelJob"]
PREFIXES = ("data/warm/etf-global/", "etf-global/")
INLINE = {
    "dataexchange-entitled-read": {"Version": "2012-10-17", "Statement": [
        {"Sid": "EntitledDataRead", "Effect": "Allow", "Action": READ, "Resource": "*"},
        {"Sid": "ExportJobsOnly", "Effect": "Allow", "Action": "dataexchange:CreateJob", "Resource": "*",
         "Condition": {"StringEquals": {"dataexchange:JobType": ["EXPORT_ASSET_TO_SIGNED_URL", "EXPORT_ASSETS_TO_S3", "EXPORT_REVISIONS_TO_S3"]}}}]},
    "etf-global-warehouse": {"Version": "2012-10-17", "Statement": [
        {"Sid": "ItsOwnCorner", "Effect": "Allow", "Action": ["s3:GetObject", "s3:PutObject"], "Resource": ["arn:aws:s3:::%s/%s*" % (LIVE, p) for p in PREFIXES]},
        {"Sid": "ListItsOwnCorner", "Effect": "Allow", "Action": "s3:ListBucket", "Resource": "arn:aws:s3:::%s" % LIVE, "Condition": {"StringLike": {"s3:prefix": ["%s*" % p for p in PREFIXES]}}}]},
}
CFG = Config(retries={"max_attempts": 8, "mode": "standard"})


def main():
    iam = boto3.client("iam", config=CFG)
    fails = []
    with report(NAME) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(text[:900])
            if not ok:
                fails.append(text)
            return ok

        r.heading("7120 - justhodl-etf-global-role: reads Data Exchange, keeps its own corner of the warehouse, sealed like every engine role")
        try:
            role = iam.get_role(RoleName=ROLE)["Role"]
            r.log("the role exists (made %s)" % str(role.get("CreateDate"))[:19])
        except ClientError as exc:
            if exc.response.get("Error", {}).get("Code") != "NoSuchEntity":
                raise
            role = iam.create_role(RoleName=ROLE, AssumeRolePolicyDocument=json.dumps(TRUST), MaxSessionDuration=3600,
                                   Description="justhodl-etf-global: reads the account's entitled AWS Data Exchange data sets (ETF Global) into its own warehouse prefix; sealed (ops 7120)")["Role"]
            r.ok("the role is made, trusted by lambda.amazonaws.com only")
        arn = role["Arn"]
        trust = role.get("AssumeRolePolicyDocument") or TRUST
        principals = [st.get("Principal") for st in trust.get("Statement") or []]
        check(principals == [{"Service": "lambda.amazonaws.com"}], "it is trusted by Lambda and no one else: %s" % principals)
        have = [p["PolicyArn"] for p in iam.list_attached_role_policies(RoleName=ROLE)["AttachedPolicies"]]
        for parn in ATTACH:
            if parn not in have:
                iam.attach_role_policy(RoleName=ROLE, PolicyArn=parn)
        have = sorted(p["PolicyName"] for p in iam.list_attached_role_policies(RoleName=ROLE)["AttachedPolicies"])
        check(have == sorted(a.rsplit("/", 1)[-1] for a in ATTACH), "attached, and nothing else: %s" % have)
        for name, doc in INLINE.items():
            iam.put_role_policy(RoleName=ROLE, PolicyName=name, PolicyDocument=json.dumps(doc, separators=(",", ":")))
        inline = sorted(iam.list_role_policies(RoleName=ROLE)["PolicyNames"])
        check(inline == sorted(INLINE), "inline, and nothing else: %s" % inline)
        for name, doc in INLINE.items():
            r.log("%s: %s" % (name, json.dumps(doc)))

        r.section("Proved by simulation")

        def sim(actions, resources=None, context=None):
            kw = {"PolicySourceArn": arn, "ActionNames": actions}
            if resources:
                kw["ResourceArns"] = resources
            if context:
                kw["ContextEntries"] = context
            return {e["EvalActionName"]: e["EvalDecision"] for e in iam.simulate_principal_policy(**kw)["EvaluationResults"]}
        read = {}
        for _ in range(12):
            read = sim(READ)
            if all(v == "allowed" for v in read.values()):
                break
            time.sleep(10)
        job = lambda kind: sim(["dataexchange:CreateJob"], context=[{"ContextKeyName": "dataexchange:JobType", "ContextKeyValues": [kind], "ContextKeyType": "string"}])["dataexchange:CreateJob"]      # noqa: E731
        check(all(v == "allowed" for v in read.values()) and job("EXPORT_ASSET_TO_SIGNED_URL") == "allowed" and job("EXPORT_ASSETS_TO_S3") == "allowed",
              "it may read Data Exchange and run export jobs: %s" % ("all nine read actions allowed" if all(v == "allowed" for v in read.values()) else read))
        no = sim(["dataexchange:CreateDataSet", "dataexchange:DeleteDataSet", "dataexchange:CreateRevision", "dataexchange:PublishDataSet", "aws-marketplace:Subscribe"])
        check(all(v != "allowed" for v in no.values()) and job("IMPORT_ASSETS_FROM_S3") != "allowed", "it may not publish, delete, import or subscribe: %s; an import job %s" % (no, job("IMPORT_ASSETS_FROM_S3")))
        own = sim(["s3:GetObject", "s3:PutObject"], ["arn:aws:s3:::%s/data/warm/etf-global/flows/2026/2026-11-27.csv.gz" % LIVE, "arn:aws:s3:::%s/etf-global/raw/x.csv.gz" % LIVE])
        other = sim(["s3:GetObject", "s3:PutObject", "s3:DeleteObject"], ["arn:aws:s3:::%s/data/etf-universe.json" % LIVE, "arn:aws:s3:::%s/data/warm/polygon-bank/x.json.gz" % LIVE])
        gone = sim(["s3:DeleteObject"], ["arn:aws:s3:::%s/data/warm/etf-global/x" % LIVE])
        check(all(v == "allowed" for v in own.values()) and all(v != "allowed" for v in other.values()) and all(v != "allowed" for v in gone.values()),
              "it reads and writes its own corner %s, no other key of the bucket %s, and deletes nothing %s" % (own, other, gone))
        sealed = sim(["sagemaker:CreateEndpoint", "ec2:RunInstances", "bedrock:InvokeModel", "iam:PutRolePolicy", "iam:CreateRole", "iam:PassRole", "lambda:UpdateFunctionCode", "sts:AssumeRole", "iam:CreateAccessKey"])
        check(all(v == "explicitDeny" for v in sealed.values()), "the seals hold on it as on every engine role (explicit deny): %s" % sealed)
        beyond = sim(["lambda:InvokeFunction", "ssm:GetParameter", "dynamodb:PutItem", "events:PutEvents", "sns:Publish", "sqs:SendMessage"])
        check(all(v != "allowed" for v in beyond.values()), "it can start no engine, read no key, publish no event: %s" % beyond)
        r.kv(role=ROLE, failed=len(fails))
        if fails:
            raise SystemExit(1)


if __name__ == "__main__":
    main()
