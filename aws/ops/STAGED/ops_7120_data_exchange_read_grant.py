#!/usr/bin/env python3
"""ops 7120 - let the ops runner READ what the account is entitled to on AWS Data Exchange (one inline grant). APPLY.

Khalid subscribed to ETF Global's three free products on 2026-11-30 (16:35 ET) and asked that everything be made good on
this end. ops 7119 could not look: the runner (github-actions-justhodl) is answered AccessDenied by Data Exchange.

The runner asks as the IAM user github-actions-justhodl. This adds ONE inline policy to it (and to any role named in ROLES):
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
ROLES = ()                         # roles granted beside the runner itself (the engine's, when it is born)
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
    """Put the inline policy on a user or a role; where a user's inline room is full, a managed policy of the same document is attached instead."""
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
    try:
        if kind == "user":
            iam.put_user_policy(UserName=name, PolicyName=POLICY, PolicyDocument=json.dumps(DOC))
        else:
            iam.put_role_policy(RoleName=name, PolicyName=POLICY, PolicyDocument=json.dumps(DOC))
    except ClientError as exc:
        code = exc.response.get("Error", {}).get("Code")
        if code != "LimitExceeded" and code != "LimitExceededException":
            raise
        # a user's inline policies share 2,048 characters: the same document as a managed policy, attached
        how = "managed"
        account = arn.split(":")[4]
        parn = "arn:aws:iam::%s:policy/justhodl-%s" % (account, POLICY)
        try:
            iam.create_policy(PolicyName="justhodl-" + POLICY, PolicyDocument=json.dumps(DOC), Description="Read what the account is entitled to on AWS Data Exchange; export jobs only (ops 7120)")
        except ClientError as exc2:
            if exc2.response.get("Error", {}).get("Code") != "EntityAlreadyExists":
                raise
        if kind == "user":
            iam.attach_user_policy(UserName=name, PolicyArn=parn)
        else:
            iam.attach_role_policy(RoleName=name, PolicyArn=parn)
        r.log("the inline room is full (%s): attached the managed policy justhodl-%s instead" % (code, POLICY))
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
        r.heading("7120 - the ops runner may read what the account is entitled to on AWS Data Exchange (one grant)")
        me = boto3.client("sts", region_name="us-east-1").get_caller_identity()["Arn"]
        targets = []
        if ":user/" in me:
            targets.append(("user", me.split(":user/")[1].split("/")[-1], me))
        elif ":assumed-role/" in me:
            role_name = me.split(":assumed-role/")[1].split("/")[0]
            targets.append(("role", role_name, iam.get_role(RoleName=role_name)["Role"]["Arn"]))
        r.log("the runner asks as a %s" % (targets[0][0] if targets else "principal of a kind this op does not know"))
        for role_name in ROLES:
            targets.append(("role", role_name, iam.get_role(RoleName=role_name)["Role"]["Arn"]))
        if not targets:
            r.fail("nobody to grant")
            raise SystemExit(1)
        for kind, name, arn in targets:
            fails += not grant(iam, r, kind, name, arn)
        r.kv(principals=len(targets), failed=fails, policy=POLICY)
        if fails:
            raise SystemExit(1)


if __name__ == "__main__":
    main()
