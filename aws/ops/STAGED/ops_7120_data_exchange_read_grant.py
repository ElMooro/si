#!/usr/bin/env python3
"""ops 7120 - let the ENGINES' role read what the account is entitled to on AWS Data Exchange (one inline grant). APPLY.

Khalid subscribed to ETF Global's three free products on 2026-11-30 (16:35 ET) and asked that everything be made good on
this end. Something on this side has to be allowed to read them. Who:

  * NOT the ops runner. It is the IAM user github-actions-justhodl, and the sealed guardrail justhodl-deny-rogue-compute
    (2026-10-20, docs/ops/RUNAWAY_GUARDRAILS.md Layer 0) forbids it to change a user's policies - this op's first
    version tried and was refused. That seal is Khalid's; it is not gone around (no group policy, no new role).
  * The engines' role, lambda-execution-role: the guardrails leave a narrow inline grant on a role open (ops 7121 by
    simulation; ops 6715 and 6717 did the same), and no seal names Data Exchange. justhodl-etf-global runs under it.

This adds ONE inline policy to that role:
  dataexchange-entitled-read
      Allow  dataexchange: ListDataSets, GetDataSet, ListDataSetRevisions, GetRevision, ListRevisionAssets, GetAsset,
             GetJob, StartJob, CancelJob                                      (reading, and running an export it made)
      Allow  dataexchange: CreateJob  ONLY for the three EXPORT job types     (a file out to a signed address or to S3)
It allows no subscribing (the seal denies that too), no publishing, no data set / revision / asset to be made, changed or
deleted, and no import. It prints the role's policy NAMES, puts the policy, and simulates until IAM agrees - and that
publishing stays denied. Reversible: delete the inline policy. Re-runnable (the same document again). No key involved.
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
ROLES = ("lambda-execution-role",)
POLICY = "dataexchange-entitled-read"
READ = ["dataexchange:ListDataSets", "dataexchange:GetDataSet", "dataexchange:ListDataSetRevisions", "dataexchange:GetRevision", "dataexchange:ListRevisionAssets", "dataexchange:GetAsset",
        "dataexchange:GetJob", "dataexchange:StartJob", "dataexchange:CancelJob"]
DOC = {"Version": "2012-10-17", "Statement": [
    {"Sid": "EntitledDataRead", "Effect": "Allow", "Action": READ, "Resource": "*"},
    {"Sid": "ExportJobsOnly", "Effect": "Allow", "Action": "dataexchange:CreateJob", "Resource": "*",
     "Condition": {"StringEquals": {"dataexchange:JobType": ["EXPORT_ASSET_TO_SIGNED_URL", "EXPORT_ASSETS_TO_S3", "EXPORT_REVISIONS_TO_S3"]}}}]}
MUST_STAY_DENIED = ["dataexchange:CreateDataSet", "dataexchange:DeleteDataSet", "dataexchange:CreateRevision", "dataexchange:PublishDataSet", "dataexchange:SendApiAsset"]
CFG = Config(retries={"max_attempts": 8, "mode": "standard"})


def statements(doc):
    return [(st.get("Effect"), st.get("Action"), st.get("Resource") if isinstance(st.get("Resource"), str) else "%d resources" % len(st.get("Resource") or [])) for st in doc.get("Statement") or []]


def grant(iam, r, kind, name, arn):
    """Put the inline policy on a role and prove by simulation what it lets through. A user is never granted here."""
    from botocore.exceptions import ClientError
    r.section("%s %s" % (kind, name))
    if kind == "user":
        attached = [p["PolicyName"] for p in iam.list_attached_user_policies(UserName=name)["AttachedPolicies"]]
        inline = iam.list_user_policies(UserName=name)["PolicyNames"]
        groups = [g["GroupName"] for g in iam.list_groups_for_user(UserName=name)["Groups"]]
        r.log("groups: %s" % groups)
    else:
        attached = [p["PolicyName"] for p in iam.list_attached_role_policies(RoleName=name)["AttachedPolicies"]]
        inline = iam.list_role_policies(RoleName=name)["PolicyNames"]
    r.log("attached policies: %s" % attached)
    r.log("inline policies before: %s" % inline)
    before = {e["EvalActionName"]: e["EvalDecision"] for e in iam.simulate_principal_policy(PolicySourceArn=arn, ActionNames=READ[:6] + MUST_STAY_DENIED)["EvaluationResults"]}
    r.log("before: %s" % before)
    how = "inline"
    doc_text = json.dumps(DOC, separators=(",", ":"))
    try:
        if kind == "user":
            raise SystemExit("a user is not granted here: the sealed guardrails forbid it")
        iam.put_role_policy(RoleName=name, PolicyName=POLICY, PolicyDocument=doc_text)
    except ClientError as exc:
        code = exc.response.get("Error", {}).get("Code")
        r.fail("the policy was not put (%s): nothing else is tried" % code)
        return False
    r.log("put %s %s: %s" % (how, POLICY, json.dumps(DOC)))
    after = {}
    for _ in range(12):
        after = {e["EvalActionName"]: e["EvalDecision"] for e in iam.simulate_principal_policy(PolicySourceArn=arn, ActionNames=READ + MUST_STAY_DENIED)["EvaluationResults"]}
        if all(after.get(a) == "allowed" for a in READ):
            break
        time.sleep(10)
    job = lambda kind_: iam.simulate_principal_policy(PolicySourceArn=arn, ActionNames=["dataexchange:CreateJob"], ContextEntries=[     # noqa: E731
        {"ContextKeyName": "dataexchange:JobType", "ContextKeyValues": [kind_], "ContextKeyType": "string"}])["EvaluationResults"][0]["EvalDecision"]
    export, imp = job("EXPORT_ASSET_TO_SIGNED_URL"), job("IMPORT_ASSETS_FROM_S3")
    widened = [a for a in MUST_STAY_DENIED if after.get(a) == "allowed" and before.get(a) != "allowed"]
    ok = all(after.get(a) == "allowed" for a in READ) and export == "allowed" and not widened and (imp != "allowed" or before.get("dataexchange:CreateDataSet") == "allowed")
    (r.ok if ok else r.fail)("reading: %s; an export job %s; an import job %s; publishing and deleting: %s" % (
        "allowed" if all(after.get(a) == "allowed" for a in READ) else {a: after.get(a) for a in READ if after.get(a) != "allowed"}, export, imp, {a.split(":")[1]: after.get(a) for a in MUST_STAY_DENIED}))
    return ok


def main():
    iam = boto3.client("iam", config=CFG)
    fails = 0
    with report(NAME) as r:
        r.heading("7120 - the engines' role may read what the account is entitled to on AWS Data Exchange (one inline grant)")
        for role_name in ROLES:
            fails += not grant(iam, r, "role", role_name, iam.get_role(RoleName=role_name)["Role"]["Arn"])
        r.kv(principals=len(ROLES), failed=fails, policy=POLICY)
        if fails:
            raise SystemExit(1)


if __name__ == "__main__":
    main()
