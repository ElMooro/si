"""ops 16049 - read-only: the hosting roles of the account's other site, whole (trust, rights, tags, last use, what Amazon says they used), and the names of everything in the account
that holds data or keys, so a block can name JustHodl's and only JustHodl's. Reads no content. Findings sealed."""
from collections import Counter
from pathlib import Path
import json
import re
import sys
import time

import boto3

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "aws/ops/checks"), str(ROOT / "aws/ops")]
import sealed_report  # noqa: E402
from ops_report import report  # noqa: E402

out = {}


def tried(what, f):
    try:
        out[what] = f()
    except Exception as e:  # noqa: BLE001
        out[what] = "NO: %s %s" % (type(e).__name__, str(e)[:220])
    return out[what]


def main():
    s = boto3.Session(region_name="us-east-1")
    c = lambda n: s.client(n)  # noqa: E731
    iam = c("iam")
    pages = lambda cl, op, key, **k: [x for p in cl.get_paginator(op).paginate(**k) for x in p[key]]  # noqa: E731
    with report("ops_16049_hosting_roles_today") as rep:
        roles = [r["RoleName"] for r in pages(iam, "list_roles", "Roles") if r["RoleName"].startswith("AmplifyGen3Execution")]
        for r in roles:
            d = tried("role " + r, lambda: iam.get_role(RoleName=r)["Role"])
            tried("inline " + r, lambda: {n: iam.get_role_policy(RoleName=r, PolicyName=n)["PolicyDocument"] for n in iam.list_role_policies(RoleName=r)["PolicyNames"]})
            tried("attached " + r, lambda: iam.list_attached_role_policies(RoleName=r)["AttachedPolicies"])

            def used():
                j = iam.generate_service_last_accessed_details(Arn=d["Arn"], Granularity="ACTION_LEVEL")["JobId"]
                for _ in range(20):
                    x = iam.get_service_last_accessed_details(JobId=j)
                    if x["JobStatus"] != "IN_PROGRESS":
                        break
                    time.sleep(2)
                return [(q["ServiceNamespace"], q.get("LastAuthenticated"), [(a["ActionName"], a.get("LastAccessedTime")) for a in q.get("TrackedActionsLastAccessed", []) if a.get("LastAccessedTime")]) for q in x["ServicesLastAccessed"] if q.get("LastAuthenticated")]
            tried("used " + r, used)
        for arn in {a["PolicyArn"] for r in roles for a in (out["attached " + r] if isinstance(out["attached " + r], list) else [])}:
            tried("policy " + arn, lambda: iam.get_policy_version(PolicyArn=arn, VersionId=iam.get_policy(PolicyArn=arn)["Policy"]["DefaultVersionId"])["PolicyVersion"]["Document"])
        me = tried("me", lambda: c("sts").get_caller_identity()["Arn"])
        tried("may I", lambda: {(x["EvalActionName"], x["EvalResourceName"][-30:]).__str__(): x["EvalDecision"] for r in roles for x in iam.simulate_principal_policy(PolicySourceArn=me, ActionNames=["iam:PutRolePolicy", "iam:DeleteRolePolicy", "iam:AttachRolePolicy"], ResourceArns=[out["role " + r]["Arn"]])["EvaluationResults"]})
        ours = re.compile(r"^/?justhodl", re.I)
        for what, f in {"buckets": lambda: [b["Name"] for b in c("s3").list_buckets()["Buckets"]], "tables": lambda: pages(c("dynamodb"), "list_tables", "TableNames"),
                        "parameters": lambda: [p["Name"] for p in pages(c("ssm"), "describe_parameters", "Parameters")], "secrets": lambda: [p["Name"] for p in pages(c("secretsmanager"), "list_secrets", "SecretList")],
                        "functions": lambda: [p["FunctionName"] for p in pages(c("lambda"), "list_functions", "Functions")], "layers": lambda: [p["LayerName"] for p in pages(c("lambda"), "list_layers", "Layers")],
                        "queues": lambda: [q.split("/")[-1] for q in c("sqs").list_queues().get("QueueUrls", [])], "topics": lambda: [t["TopicArn"].split(":")[-1] for t in pages(c("sns"), "list_topics", "Topics")],
                        "log groups": lambda: dict(Counter(re.split(r"[-_]", g["logGroupName"].replace("/aws/lambda/", ""))[0] for g in pages(c("logs"), "describe_log_groups", "logGroups"))),
                        "keys": lambda: [a["AliasName"] for a in pages(c("kms"), "list_aliases", "Aliases") if "TargetKeyId" in a], "repositories": lambda: [x["repositoryName"] for x in pages(c("ecr"), "describe_repositories", "repositories")],
                        "gateways": lambda: [(x["ApiId"], x["Name"]) for x in pages(c("apigatewayv2"), "get_apis", "Items")], "old gateways": lambda: [(x["id"], x["name"]) for x in pages(c("apigateway"), "get_rest_apis", "items")],
                        "machines": lambda: [(i["InstanceId"], i["State"]["Name"], i.get("IamInstanceProfile")) for x in pages(c("ec2"), "describe_instances", "Reservations") for i in x["Instances"]],
                        "roles others may take": lambda: [r["RoleName"] for r in pages(iam, "list_roles", "Roles") if ":root" in json.dumps(r["AssumeRolePolicyDocument"]) or '"AWS": "*"' in json.dumps(r["AssumeRolePolicyDocument"])]}.items():
            x = tried(what, f)
            if isinstance(x, list) and x and isinstance(x[0], str):
                out[what] = {"named ours": sum(bool(ours.search(n)) for n in x), "others": [n for n in x if not ours.search(n)][:150]}
        rep.lines.append("```\n" + sealed_report.seal(json.dumps(out, default=str, indent=1)) + "```\n")
        rep.log("done, sealed: %d questions, %d not allowed to this lane" % (len(out), sum(str(v).startswith("NO:") for v in out.values())))


if __name__ == "__main__":
    main()
