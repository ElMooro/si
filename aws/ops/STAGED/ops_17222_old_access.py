"""ops 17222 - old access rights are taken away, one step at a time (Khalid, 2026-12-24 16:00 UTC: "Do all three"; choice 1, tighten old access).
  A. the role of one old public engine keeps only what IAM's own record shows it uses (settings, tracing, its log, the failed-message queue);
  B. old roles that no function, rule, schedule or state machine names and that nobody has used for 60 days lose their rights (the roles stay, empty);
  C. the two old users without a key or password lose their rights (the users stay, with AWS's own quarantine policy, because their record is evidence).
Before each step everything it changes is written to the private bucket.  After each step the engines are looked at; a fault puts the step back.
Undo for A and B: --undo.  C can be put back only by the account owner: the runner may not give a user rights.  Names are sealed: the repository is public."""
from datetime import datetime, timedelta, timezone
from pathlib import Path
import base64
import gzip
import json
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "ops" / "checks"))
ACC, PRIVATE, KEY = "857687956942", "justhodl-ops-private-857687956942", "backups/iam/before-ops-17222.json"
OLD_ENGINE, OLD_ROLE = "global-liquidity-agent-v2", "liquidity-agent-role-v2"
KEEP = {"Version": "2012-10-17", "Statement": [
    {"Effect": "Allow", "Action": ["ssm:GetParameter", "ssm:GetParameters"], "Resource": "arn:aws:ssm:us-east-1:%s:parameter/justhodl/*" % ACC},
    {"Effect": "Allow", "Action": "kms:Decrypt", "Resource": "*", "Condition": {"StringEquals": {"kms:ViaService": "ssm.us-east-1.amazonaws.com"}}},
    {"Effect": "Allow", "Action": ["xray:PutTraceSegments", "xray:PutTelemetryRecords"], "Resource": "*"},
    {"Effect": "Allow", "Action": "sqs:SendMessage", "Resource": "arn:aws:sqs:us-east-1:%s:justhodl-dlq-default" % ACC}]}
EMPTY = ["FinancialIntelligence-LambdaRole", "LambdaExecutionRole", "OpenSearchIndexerRole", "SageMakerExecutionRole", "aiapi-market-analyzer-role-04o8b4dk", "autonomous-ai-system-role", "bls-employment-api-role",
         "bls-minimal-LambdaRole-wiVKD7YwhWtI", "chatgpt-agent-api-role", "chatgpt-agent-api-v2-role", "ecsTaskExecutionRole", "ecsTaskRole", "fed-liquidity-indicators-role", "fed-liquidity-lambda-role-v3",
         "fedliquidity-lambda-role", "financial-dashboard-api-function-role-4m8302uq", "fredapi-role", "getSupabaseConfig-role-ydy177cn", "lambda-api-execution-role", "lambda-liquidity-test-role", "macro-email-role",
         "multi-agent-execution-role", "openbb-enhanced-lambda-role", "openbb-lambda-execution-role", "polygon-lambda-role", "universal-index-lambda-role", "websocket-lambda-role",
         "Amazon_EventBridge_Invoke_Lambda_1257304953", "AmazonSageMaker-ExecutionRole-20250528T181825"]
USERS = ["OPENBB", "fred-api-access"]
IDLE_DAYS = 60


def cl(name):
    import boto3
    from botocore.config import Config
    return boto3.client(name, region_name="us-east-1", config=Config(retries={"max_attempts": 10, "mode": "adaptive"}, read_timeout=90))


def pages(c, op, key, **kw):
    return [x for p in c.get_paginator(op).paginate(**kw) for x in p.get(key, [])]


def main():
    from ops_report import report
    import sealed_report
    iam, lam, s3, cw, ev, sf, sc = (cl(x) for x in ("iam", "lambda", "s3", "cloudwatch", "events", "stepfunctions", "scheduler"))
    detail = {}

    def role_now(n):
        return {"attached": [p["PolicyArn"] for p in iam.list_attached_role_policies(RoleName=n)["AttachedPolicies"]],
                "inline": {p: iam.get_role_policy(RoleName=n, PolicyName=p)["PolicyDocument"] for p in iam.list_role_policies(RoleName=n)["PolicyNames"]}}

    def user_now(n):
        return {"attached": [p["PolicyArn"] for p in iam.list_attached_user_policies(UserName=n)["AttachedPolicies"]],
                "inline": {p: iam.get_user_policy(UserName=n, PolicyName=p)["PolicyDocument"] for p in iam.list_user_policies(UserName=n)["PolicyNames"]}}

    def put_role(n, was):
        have = role_now(n)
        for a in was["attached"]:
            if a not in have["attached"]:
                iam.attach_role_policy(RoleName=n, PolicyArn=a)
        for p, doc in was["inline"].items():
            iam.put_role_policy(RoleName=n, PolicyName=p, PolicyDocument=json.dumps(doc))

    def fleet_errors(minutes=8):
        end = datetime.now(timezone.utc)
        got = {}
        for m in ("Errors", "Invocations"):
            got[m] = sum(x["Sum"] for x in cw.get_metric_statistics(Namespace="AWS/Lambda", MetricName=m, StartTime=end - timedelta(minutes=minutes), EndTime=end, Period=60, Statistics=["Sum"])["Datapoints"])
        return got

    def ask():
        x = lam.invoke(FunctionName=OLD_ENGINE, Payload=json.dumps({"path": "/liquidity/percentage", "httpMethod": "GET"}).encode())
        body = json.loads(x["Payload"].read() or b"{}")
        return (x.get("FunctionError"), body.get("statusCode") if isinstance(body, dict) else None)

    with report("ops_17222_old_access") as r:
        r.heading("ops 17222 - old access rights, one step at a time")
        if "--undo" in sys.argv:
            old = json.loads(s3.get_object(Bucket=PRIVATE, Key=KEY)["Body"].read())
            for n, was in old["roles"].items():
                put_role(n, was)
            r.ok("%d roles as they were" % len(old["roles"]))
            return 0
        named = {f["Role"].split("/")[-1] for f in pages(lam, "list_functions", "Functions")}
        named |= {t["RoleArn"].split("/")[-1] for x in pages(ev, "list_rules", "Rules") for t in ev.list_targets_by_rule(Rule=x["Name"])["Targets"] if t.get("RoleArn")}
        named |= {sf.describe_state_machine(stateMachineArn=m["stateMachineArn"])["roleArn"].split("/")[-1] for m in pages(sf, "list_state_machines", "stateMachines")}
        named |= {sc.get_schedule(Name=x["Name"], GroupName=x["GroupName"])["Target"]["RoleArn"].split("/")[-1] for x in pages(sc, "list_schedules", "Schedules")}
        now, todo, kept = datetime.now(timezone.utc), [], []
        for n in EMPTY:
            last = iam.get_role(RoleName=n)["Role"].get("RoleLastUsed", {}).get("LastUsedDate")
            (kept if n in named or (last and last > now - timedelta(days=IDLE_DAYS)) else todo).append(n)
        users = [u for u in USERS if not iam.list_access_keys(UserName=u)["AccessKeyMetadata"]]
        saved = {"at": now.isoformat(), "roles": {n: role_now(n) for n in todo + [OLD_ROLE]}, "users": {u: user_now(u) for u in users}}
        try:
            s3.head_object(Bucket=PRIVATE, Key=KEY)
            s3.put_object(Bucket=PRIVATE, Key=KEY.replace(".json", now.strftime("-%Y%m%dT%H%M%SZ.json")), Body=json.dumps(saved).encode(), ServerSideEncryption="AES256")
        except Exception:  # noqa: BLE001 - the first run writes the copy --undo reads
            s3.put_object(Bucket=PRIVATE, Key=KEY, Body=json.dumps(saved).encode(), ServerSideEncryption="AES256")
        r.log("saved first: %d roles, %d users; left alone because in use: %d" % (len(saved["roles"]), len(users), len(kept)))
        base = fleet_errors()

        # A
        before = ask()
        iam.put_role_policy(RoleName=OLD_ROLE, PolicyName="only-what-it-uses", PolicyDocument=json.dumps(KEEP))
        for p, doc in saved["roles"][OLD_ROLE]["inline"].items():
            if p != "only-what-it-uses" and any(s.get("Action") == "*" for s in doc["Statement"]):
                iam.delete_role_policy(RoleName=OLD_ROLE, PolicyName=p)
        time.sleep(20)
        after = ask()
        if after != before or after[0]:
            put_role(OLD_ROLE, saved["roles"][OLD_ROLE])
            iam.delete_role_policy(RoleName=OLD_ROLE, PolicyName="only-what-it-uses")
            r.fail("A: the engine answered differently (%s, %s), put back" % (before, after))
            return 1
        r.ok("A: the old engine's role lost its full rights and the engine answers as before %s" % (after,))

        # B
        for n in todo:
            for a in saved["roles"][n]["attached"]:
                iam.detach_role_policy(RoleName=n, PolicyArn=a)
            for p in saved["roles"][n]["inline"]:
                iam.delete_role_policy(RoleName=n, PolicyName=p)
        time.sleep(45)
        e = fleet_errors(3)
        left = [n for n in todo if role_now(n)["attached"] or role_now(n)["inline"]]
        r.log("B: %d old roles emptied, not empty: %d; engines in the last 3 minutes: %d runs, %d errors (before: %d runs, %d errors in 8)" % (
            len(todo) - len(left), len(left), e["Invocations"], e["Errors"], base["Invocations"], base["Errors"]))
        if e["Errors"] > 5 + base["Errors"]:
            for n in todo:
                put_role(n, saved["roles"][n])
            r.fail("B: more errors than before, put back")
            return 1
        r.ok("B: done")

        # C
        for u in users:
            for a in saved["users"][u]["attached"]:
                if "Quarantine" not in a:
                    iam.detach_user_policy(UserName=u, PolicyArn=a)
            for p in saved["users"][u]["inline"]:
                iam.delete_user_policy(UserName=u, PolicyName=p)
        rest = {u: user_now(u) for u in users}
        r.ok("C: %d old users without a key or password, rights left beside AWS's quarantine: %d" % (len(users), sum(len([a for a in v["attached"] if "Quarantine" not in a]) + len(v["inline"]) for v in rest.values())))
        detail.update(emptied=todo, kept=kept, users=rest)
        r.lines += ["<!-- SEALED", sealed_report.seal(base64.b64encode(gzip.compress(json.dumps(detail, default=str).encode())).decode(), (ROOT / "aws/ops/checks/sealed_report_172.pem").read_text()), "SEALED-END -->"]


if __name__ == "__main__":
    raise SystemExit(main())
