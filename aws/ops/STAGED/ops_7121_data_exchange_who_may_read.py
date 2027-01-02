#!/usr/bin/env python3
"""ops 7121 - who on this side may be let read AWS Data Exchange, inside the sealed guardrails (READ-ONLY; simulations only).

ops 7120 was refused: the runner (the IAM user github-actions-justhodl) may not change a user's policies - an explicit
deny in justhodl-deny-rogue-compute, one of the three sealed policies of 2026-10-20 (docs/ops/RUNAWAY_GUARDRAILS.md,
Layer 0). That seal is Khalid's and is not to be gone around. This op only LOOKS:

  1. what the three sealed policies deny (actions and resources, as written)
  2. by IAM simulation, with nothing changed:
       - may the runner give a ROLE an inline policy (as ops 6715 did for the Scheduler's role)?
       - what does the engines' role (lambda-execution-role) get today for Data Exchange's read actions - an implicit
         deny (nothing grants it) or an explicit one (a seal forbids it)?
It changes nothing and starts nothing.
"""
from pathlib import Path
import json
import sys

import boto3
from botocore.config import Config

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

NAME = "ops_7121_data_exchange_who_may_read"
ACCOUNT = "857687956942"
SEALED = ("justhodl-deny-rogue-compute", "justhodl-deny-fleet-self-modify", "justhodl-deny-runner-escape")
ENGINE_ROLE = "lambda-execution-role"
READ = ["dataexchange:ListDataSets", "dataexchange:GetDataSet", "dataexchange:ListDataSetRevisions", "dataexchange:GetRevision", "dataexchange:ListRevisionAssets", "dataexchange:GetAsset",
        "dataexchange:GetJob", "dataexchange:StartJob", "dataexchange:CreateJob"]
CFG = Config(retries={"max_attempts": 8, "mode": "standard"})


def main():
    iam = boto3.client("iam", config=CFG)
    with report(NAME) as r:
        r.heading("7121 - who may be let read AWS Data Exchange, inside the sealed guardrails (read-only)")
        me = boto3.client("sts", region_name="us-east-1").get_caller_identity()["Arn"]
        r.section("1. What the sealed policies deny")
        for name in SEALED:
            arn = "arn:aws:iam::%s:policy/%s" % (ACCOUNT, name)
            try:
                ver = iam.get_policy(PolicyArn=arn)["Policy"]["DefaultVersionId"]
                doc = iam.get_policy_version(PolicyArn=arn, VersionId=ver)["PolicyVersion"]["Document"]
            except Exception as exc:             # noqa: BLE001
                r.log("%s: not read (%s)" % (name, type(exc).__name__))
                continue
            for st in doc.get("Statement") or []:
                acts = st.get("Action") if isinstance(st.get("Action"), list) else [st.get("Action")]
                res = st.get("Resource") if isinstance(st.get("Resource"), list) else [st.get("Resource")]
                hits = [a for a in acts if a and (a.lower().startswith("iam:") or "marketplace" in a.lower() or "dataexchange" in a.lower())]
                r.log("%s / %s: %s, %d actions; the IAM, Marketplace and Data Exchange ones: %s; on %s%s" % (
                    name, st.get("Sid"), st.get("Effect"), len(acts), hits, [str(x).replace(ACCOUNT, "[account]")[:70] for x in res][:5], "; with a condition" if st.get("Condition") else ""))
        r.section("2. Simulations (nothing is changed)")
        role_arn = iam.get_role(RoleName=ENGINE_ROLE)["Role"]["Arn"]

        def sim(source, actions, resources=None):
            kw = {"PolicySourceArn": source, "ActionNames": actions}
            if resources:
                kw["ResourceArns"] = resources
            return {e["EvalActionName"]: e["EvalDecision"] for e in iam.simulate_principal_policy(**kw)["EvaluationResults"]}
        runner = sim(me, ["iam:PutRolePolicy", "iam:DeleteRolePolicy", "iam:GetRolePolicy"], [role_arn])
        r.log("the runner, on the engines' role %s: %s" % (ENGINE_ROLE, runner))
        runner_user = sim(me, ["iam:PutUserPolicy", "iam:AttachUserPolicy", "iam:PutGroupPolicy", "iam:AttachGroupPolicy"])
        r.log("the runner, on users and groups (the seal): %s" % runner_user)
        engine = sim(role_arn, READ)
        r.log("the engines' role today, for Data Exchange's read actions: %s" % engine)
        engine_other = sim(role_arn, ["aws-marketplace:Subscribe", "dataexchange:CreateDataSet", "dataexchange:PublishDataSet"])
        r.log("the engines' role, for subscribing and publishing: %s" % engine_other)
        attached = [p["PolicyName"] for p in iam.list_attached_role_policies(RoleName=ENGINE_ROLE)["AttachedPolicies"]]
        inline = iam.list_role_policies(RoleName=ENGINE_ROLE)["PolicyNames"]
        r.log("%s: attached %s; inline %s" % (ENGINE_ROLE, attached, inline))
        sealed_explicit = [a for a, d in engine.items() if d == "explicitDeny"]
        (r.ok if runner.get("iam:PutRolePolicy") == "allowed" and not sealed_explicit else r.warn if hasattr(r, "warn") else r.log)(
            "a narrow inline grant on the engines' role is %s by the guardrails as they stand; Data Exchange's read actions are %s for that role today" % (
                "left open" if runner.get("iam:PutRolePolicy") == "allowed" else "NOT open to the runner (%s)" % runner.get("iam:PutRolePolicy"),
                "forbidden by a seal (%s)" % sealed_explicit if sealed_explicit else "simply not granted (implicit deny): no seal names them"))
        r.kv(read_only=True, runner_may_grant_role=runner.get("iam:PutRolePolicy"), engine_read_today=json.dumps(sorted(set(engine.values()))))


if __name__ == "__main__":
    main()
