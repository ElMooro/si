#!/usr/bin/env python3
"""ops 7120 - let the ops runner READ what the account is entitled to on AWS Data Exchange (one inline grant). APPLY.

Khalid subscribed to ETF Global's three free products on 2026-11-30 (16:35 ET) and asked that everything be made good on
this end. ops 7119 could not look: the runner's role (github-actions-justhodl) is answered AccessDenied by Data Exchange.

This adds ONE inline policy to the role(s) named in ROLES:
  dataexchange-entitled-read
      Allow  dataexchange: ListDataSets, GetDataSet, ListDataSetRevisions, GetRevision, ListRevisionAssets, GetAsset,
             GetJob, StartJob, CancelJob                                      (reading, and running an export it made)
      Allow  dataexchange: CreateJob  ONLY for the three EXPORT job types     (a file out to a signed address or to S3)
It allows no subscribing, no publishing, no data set / revision / asset to be made, changed or deleted, and no import.
It prints the role's existing statements (actions and resources only), puts the policy, and simulates until IAM agrees -
and that a publishing action stays denied. Reversible: delete the inline policy. Re-runnable (the same document again).
No key involved.
"""
from pathlib import Path
import json
import sys
import time

import boto3
from botocore.config import Config

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

NAME = "ops_7120_data_exchange_read_grant"
ROLES = ("github-actions-justhodl",)
POLICY = "dataexchange-entitled-read"
READ = ["dataexchange:ListDataSets", "dataexchange:GetDataSet", "dataexchange:ListDataSetRevisions", "dataexchange:GetRevision", "dataexchange:ListRevisionAssets", "dataexchange:GetAsset",
        "dataexchange:GetJob", "dataexchange:StartJob", "dataexchange:CancelJob"]
DOC = {"Version": "2012-10-17", "Statement": [
    {"Sid": "EntitledDataRead", "Effect": "Allow", "Action": READ, "Resource": "*"},
    {"Sid": "ExportJobsOnly", "Effect": "Allow", "Action": "dataexchange:CreateJob", "Resource": "*",
     "Condition": {"StringEquals": {"dataexchange:JobType": ["EXPORT_ASSET_TO_SIGNED_URL", "EXPORT_ASSETS_TO_S3", "EXPORT_REVISIONS_TO_S3"]}}}]}
MUST_STAY_DENIED = ["dataexchange:CreateDataSet", "dataexchange:DeleteDataSet", "dataexchange:CreateRevision", "dataexchange:PublishDataSet", "dataexchange:SendApiAsset"]
CFG = Config(retries={"max_attempts": 8, "mode": "standard"})


def main():
    iam = boto3.client("iam", config=CFG)
    fails = 0
    with report(NAME) as r:
        r.heading("7120 - the ops runner may read what the account is entitled to on AWS Data Exchange (one inline grant)")
        for role_name in ROLES:
            r.section(role_name)
            role = iam.get_role(RoleName=role_name)["Role"]
            attached = [p["PolicyName"] for p in iam.list_attached_role_policies(RoleName=role_name)["AttachedPolicies"]]
            inline = iam.list_role_policies(RoleName=role_name)["PolicyNames"]
            r.log("attached policies: %s" % attached)
            r.log("inline policies before: %s" % inline)
            had = None
            if POLICY in inline:
                had = iam.get_role_policy(RoleName=role_name, PolicyName=POLICY)["PolicyDocument"]
                r.log("%s is already there: %s" % (POLICY, "the same document" if had == DOC else "another document, replaced by this one"))
            before = {e["EvalActionName"]: e["EvalDecision"] for e in iam.simulate_principal_policy(PolicySourceArn=role["Arn"], ActionNames=READ[:6] + MUST_STAY_DENIED)["EvaluationResults"]}
            r.log("before: %s" % before)
            iam.put_role_policy(RoleName=role_name, PolicyName=POLICY, PolicyDocument=json.dumps(DOC))
            r.log("put inline %s: %s" % (POLICY, json.dumps(DOC)))
            after = {}
            for _ in range(12):
                after = {e["EvalActionName"]: e["EvalDecision"] for e in iam.simulate_principal_policy(PolicySourceArn=role["Arn"], ActionNames=READ + MUST_STAY_DENIED)["EvaluationResults"]}
                if all(after.get(a) == "allowed" for a in READ):
                    break
                time.sleep(10)
            export = iam.simulate_principal_policy(PolicySourceArn=role["Arn"], ActionNames=["dataexchange:CreateJob"],
                                                   ContextEntries=[{"ContextKeyName": "dataexchange:JobType", "ContextKeyValues": ["EXPORT_ASSET_TO_SIGNED_URL"], "ContextKeyType": "string"}])["EvaluationResults"][0]["EvalDecision"]
            imp = iam.simulate_principal_policy(PolicySourceArn=role["Arn"], ActionNames=["dataexchange:CreateJob"],
                                                ContextEntries=[{"ContextKeyName": "dataexchange:JobType", "ContextKeyValues": ["IMPORT_ASSETS_FROM_S3"], "ContextKeyType": "string"}])["EvaluationResults"][0]["EvalDecision"]
            ok = all(after.get(a) == "allowed" for a in READ) and export == "allowed" and imp != "allowed" and all(after.get(a) != "allowed" for a in MUST_STAY_DENIED if before.get(a) != "allowed")
            (r.ok if ok else r.fail)("reading: %s; an export job %s; an import job %s; publishing and deleting: %s" % (
                "allowed" if all(after.get(a) == "allowed" for a in READ) else {a: after.get(a) for a in READ if after.get(a) != "allowed"}, export, imp, {a.split(":")[1]: after.get(a) for a in MUST_STAY_DENIED}))
            fails += not ok
        r.kv(roles=len(ROLES), failed=fails, policy=POLICY)
        if fails:
            raise SystemExit(1)


if __name__ == "__main__":
    main()
