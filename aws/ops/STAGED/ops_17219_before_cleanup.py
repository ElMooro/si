"""ops 17219 - READ-ONLY look before the cleanup Khalid approved on 2026-12-24 16:00 UTC ("Do all three"): who used what and when (IAM's own record of last use,
by service, for every user and role, and the credential report), what still refers to an old role, the stopped servers, the container images and the saved secrets
(names and dates only, never a value).  Findings are sealed: the repository is public."""
from pathlib import Path
import base64
import concurrent.futures as cf
import csv
import gzip
import io
import json
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "ops" / "checks"))
ACC, OUT = "857687956942", {}


def cl(name, region="us-east-1"):
    import boto3
    from botocore.config import Config
    return boto3.client(name, region_name=region, config=Config(retries={"max_attempts": 10, "mode": "adaptive"}, read_timeout=60, max_pool_connections=24))


def pages(c, op, key, **kw):
    return [x for p in c.get_paginator(op).paginate(**kw) for x in p.get(key, [])]


def do(k, f):
    try:
        OUT[k] = f()
    except Exception as ex:  # noqa: BLE001 - what may not be read is a finding too
        OUT[k] = "%s: %s" % (type(ex).__name__, str(ex)[:200])


def main():
    from ops_report import report
    import sealed_report
    iam, lam, ec2, sm = cl("iam"), cl("lambda"), cl("ec2"), cl("secretsmanager")
    with report("ops_17219_before_cleanup") as r:
        r.heading("ops 17219 - before the cleanup (read-only, findings sealed)")

        def cred():
            for _ in range(20):
                if iam.generate_credential_report()["State"] == "COMPLETE":
                    break
                time.sleep(2)
            rows = list(csv.DictReader(io.StringIO(iam.get_credential_report()["Content"].decode())))
            return [{k: v for k, v in x.items() if k not in ("arn",)} for x in rows]
        do("cred", cred)
        users = pages(iam, "list_users", "Users")
        roles = [x for x in pages(iam, "list_roles", "Roles") if not x["Path"].startswith("/aws-service-role/")]
        service_roles = [x["RoleName"] for x in pages(iam, "list_roles", "Roles") if x["Path"].startswith("/aws-service-role/")]
        OUT["service_roles"] = service_roles

        def used(x):
            arn = x["Arn"]
            try:
                j = iam.generate_service_last_accessed_details(Arn=arn, Granularity="ACTION_LEVEL")["JobId"]
                for _ in range(40):
                    g = iam.get_service_last_accessed_details(JobId=j)
                    if g["JobStatus"] != "IN_PROGRESS":
                        break
                    time.sleep(1.5)
                rows, d = [], g
                while True:
                    rows += d.get("ServicesLastAccessed", [])
                    if not d.get("IsTruncated"):
                        break
                    d = iam.get_service_last_accessed_details(JobId=j, Marker=d["Marker"])
                return arn.split(":", 5)[-1], [[s["ServiceNamespace"], str(s["LastAuthenticated"])[:16], s.get("LastAuthenticatedRegion"), [[a["ActionName"], str(a["LastAccessedTime"])[:16], a.get("LastAccessedRegion")]
                                               for a in s.get("TrackedActionsLastAccessed", []) if a.get("LastAccessedTime")]] for s in rows if s.get("LastAuthenticated")]
            except Exception as ex:  # noqa: BLE001
                return arn.split(":", 5)[-1], "%s" % str(ex)[:160]
        with cf.ThreadPoolExecutor(8) as ex:
            OUT["used"] = dict(ex.map(used, users + roles))
        do("roles", lambda: {x["RoleName"]: [str(x["CreateDate"])[:10], x["Path"], x.get("Description"), str(iam.get_role(RoleName=x["RoleName"])["Role"].get("RoleLastUsed"))] for x in roles})
        do("profiles", lambda: [p["InstanceProfileName"] for p in pages(iam, "list_instance_profiles", "InstanceProfiles")])
        do("secrets", lambda: [{k: str(v)[:200] for k, v in s.items() if k in ("Name", "Description", "LastAccessedDate", "LastChangedDate", "CreatedDate", "DeletedDate", "OwningService", "Tags")} for s in pages(sm, "list_secrets", "SecretList", IncludePlannedDeletion=True)])
        do("instances", lambda: [{k: str(v)[:600] for k, v in i.items() if k in ("InstanceId", "State", "StateTransitionReason", "Tags", "ImageId", "LaunchTime", "BlockDeviceMappings", "IamInstanceProfile", "KeyName", "SecurityGroups", "PlatformDetails")}
                                 for x in pages(ec2, "describe_instances", "Reservations") for i in x["Instances"]])
        do("volumes", lambda: [{k: str(v)[:300] for k, v in i.items()} for i in pages(ec2, "describe_volumes", "Volumes")])
        do("snapshots", lambda: [s["SnapshotId"] for s in pages(ec2, "describe_snapshots", "Snapshots", OwnerIds=["self"])])
        do("may", lambda: {e["EvalActionName"]: e["EvalDecision"] for e in iam.simulate_principal_policy(PolicySourceArn="arn:aws:iam::%s:user/github-actions-justhodl" % ACC, ActionNames=[
            "secretsmanager:DeleteSecret", "ec2:TerminateInstances", "ec2:DeleteVolume", "ecr:BatchDeleteImage", "ecr:DeleteRepository", "iam:DetachUserPolicy", "iam:DeleteUserPolicy", "iam:DetachRolePolicy", "iam:DeleteRolePolicy",
            "iam:DeleteRole", "iam:CreateRole", "iam:PutRolePolicy", "iam:CreatePolicy", "iam:AttachRolePolicy", "s3:PutLifecycleConfiguration", "s3:GetBucketPolicy"])["EvaluationResults"]})
        fns = pages(lam, "list_functions", "Functions")
        OUT["images"] = [f["FunctionName"] for f in fns if f.get("PackageType") == "Image"]
        text = json.dumps([[f["FunctionName"], f.get("Environment", {}).get("Variables", {})] for f in fns])
        OUT["env_names_a_secret"] = [n for n in ("economic-data-api-keys", "polygon-api-key", "liquidity-agent-keys", "multi-agent-api-keys", "alphavantage-api-key", "newsapi-key", "ai-assistant/api-keys", "autonomous-ai/keys", "secretsmanager") if n in text]
        do("ecr_train", lambda: [[str(i.get("imagePushedAt"))[:10], str(i.get("lastRecordedPullTime"))[:10], i.get("imageSizeInBytes"), i.get("imageTags")] for i in pages(cl("ecr"), "describe_images", "imageDetails", repositoryName="justhodl/factory-train")])
        do("apprunner", lambda: [[s["ServiceName"], s["Status"]] for s in cl("apprunner").list_services()["ServiceSummaryList"]])
        do("ecs", lambda: cl("ecs").list_clusters()["clusterArns"])
        smk = cl("sagemaker")
        for k, op, key in (("sm_domains", "list_domains", "Domains"), ("sm_spaces", "list_spaces", "Spaces"), ("sm_apps", "list_apps", "Apps"), ("sm_endpoints", "list_endpoints", "Endpoints"), ("sm_models", "list_models", "Models"), ("sm_notebooks", "list_notebook_instances", "NotebookInstances")):
            do(k, lambda op=op, key=key: json.loads(json.dumps(pages(smk, op, key), default=str))[:40])
        do("sm_domain", lambda: [json.loads(json.dumps(smk.describe_domain(DomainId=d["DomainId"]), default=str)) for d in pages(smk, "list_domains", "Domains")])
        do("sm_models_detail", lambda: [[m["ModelName"], smk.describe_model(ModelName=m["ModelName"]).get("ExecutionRoleArn"), smk.describe_model(ModelName=m["ModelName"]).get("PrimaryContainer", {}).get("Image")] for m in pages(smk, "list_models", "Models")])
        ev, sf, sc = cl("events"), cl("stepfunctions"), cl("scheduler")
        do("ref_events", lambda: sorted({t["RoleArn"].split("/")[-1] for x in pages(ev, "list_rules", "Rules") for t in ev.list_targets_by_rule(Rule=x["Name"])["Targets"] if t.get("RoleArn")}))
        do("ref_sfn", lambda: [[m["name"], sf.describe_state_machine(stateMachineArn=m["stateMachineArn"])["roleArn"].split("/")[-1]] for m in pages(sf, "list_state_machines", "stateMachines")])
        do("ref_sched", lambda: sorted({sc.get_schedule(Name=x["Name"], GroupName=x["GroupName"])["Target"]["RoleArn"].split("/")[-1] for x in pages(sc, "list_schedules", "Schedules")}))
        OUT["ref_lambda"] = sorted({f["Role"].split("/")[-1] for f in fns})
        r.log("parts read: %d, not readable: %d" % (len(OUT), sum(isinstance(v, str) for v in OUT.values())))
        r.lines += ["<!-- SEALED", sealed_report.seal(base64.b64encode(gzip.compress(json.dumps(OUT, default=str).encode())).decode(), (ROOT / "aws/ops/checks/sealed_report_172.pem").read_text()), "SEALED-END -->"]
        r.ok("read-only; nothing changed")


if __name__ == "__main__":
    main()
