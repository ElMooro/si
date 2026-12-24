"""ops 17202 - READ-ONLY: who and what may act in the AWS account, what answers strangers, and which limits stand between a
fault and the bill (Khalid 2026-12-24 13:54 UTC: "strengthen its security and operations so no anomaly would ever drive my monthly
spending above the $600 max budget"). Every finding is committed encrypted (checks/sealed_report.py): the repository is public.
Values of secrets are never read out: only names, kinds and lengths.
"""
from datetime import datetime, timedelta, timezone
from pathlib import Path
import base64
import concurrent.futures as cf
import gzip
import json
import re
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "ops" / "checks"))
ACC = "857687956942"
KEYISH = re.compile(r"(?i)(key|token|secret|passw|auth|pat$|credential)")
COSTLY = ["ec2:RunInstances", "lambda:CreateFunction", "lambda:UpdateFunctionConfiguration", "lambda:PutFunctionConcurrency", "lambda:PutProvisionedConcurrencyConfig", "s3:CreateBucket", "s3:PutObject",
          "s3:PutReplicationConfiguration", "s3:PutBucketPolicy", "s3:PutLifecycleConfiguration", "s3:CreateJob", "s3:RestoreObject", "sns:Publish", "ses:SendEmail", "sagemaker:CreateEndpoint", "bedrock:InvokeModel",
          "dynamodb:CreateTable", "kms:CreateKey", "logs:PutLogEvents", "cloudwatch:PutMetricData", "cloudwatch:PutMetricAlarm", "cloudwatch:DeleteAlarms", "ce:GetCostAndUsage", "states:StartExecution",
          "textract:StartDocumentAnalysis", "transcribe:StartTranscriptionJob", "polly:SynthesizeSpeech", "translate:TranslateText", "comprehend:DetectEntities", "rekognition:DetectLabels", "location:CreateMap",
          "route53domains:RegisterDomain", "lightsail:CreateInstances", "workspaces:CreateWorkspaces", "apprunner:CreateService", "codebuild:StartBuild", "batch:SubmitJob", "glue:StartJobRun", "athena:StartQueryExecution",
          "elasticmapreduce:RunJobFlow", "gamelift:CreateFleet", "ecs:RunTask", "cloudfront:CreateDistribution", "globalaccelerator:CreateAccelerator", "iam:CreateAccessKey", "iam:CreateUser", "iam:PutGroupPolicy",
          "iam:AttachGroupPolicy", "iam:PutRolePolicy", "iam:AttachRolePolicy", "iam:DetachRolePolicy", "iam:CreatePolicyVersion", "iam:CreateRole", "iam:PassRole", "budgets:ModifyBudget", "budgets:UpdateBudgetAction",
          "scheduler:CreateSchedule", "scheduler:DeleteSchedule", "scheduler:UpdateSchedule", "sns:DeleteTopic", "sns:Unsubscribe", "ssm:GetParameter", "ssm:PutParameter", "secretsmanager:GetSecretValue", "s3:DeleteObject", "s3:DeleteObjectVersion", "sts:AssumeRole"]


def cl(name, region="us-east-1"):
    import boto3
    from botocore.config import Config
    return boto3.client(name, region_name=region, config=Config(retries={"max_attempts": 8, "mode": "adaptive"}, read_timeout=60, max_pool_connections=24))


def pages(c, op, key, **kw):
    return [x for p in c.get_paginator(op).paginate(**kw) for x in p.get(key, [])]


OUT = {}


def do(k, f):
    try:
        OUT[k] = f()
    except Exception as ex:  # noqa: BLE001 - what the runner may not read is a finding too
        OUT[k] = "%s: %s" % (type(ex).__name__, str(ex)[:240])


def main():
    from ops_report import report
    import sealed_report
    iam, lam, s3, cw = cl("iam"), cl("lambda"), cl("s3"), cl("cloudwatch")
    with report("ops_17202_access_and_limits_survey") as r:
        r.heading("ops 17202 - access and limits survey (read-only, findings sealed)")

        def users():
            out = {}
            for u in pages(iam, "list_users", "Users"):
                n = u["UserName"]
                keys = []
                for k in iam.list_access_keys(UserName=n)["AccessKeyMetadata"]:
                    last = iam.get_access_key_last_used(AccessKeyId=k["AccessKeyId"])["AccessKeyLastUsed"]
                    keys.append([k["AccessKeyId"][-4:], k["Status"], str(k["CreateDate"])[:10], str(last.get("LastUsedDate"))[:16], last.get("ServiceName"), last.get("Region")])
                row = {"keys": keys, "made": str(u["CreateDate"])[:10], "pw_last": str(u.get("PasswordLastUsed"))[:10], "groups": [g["GroupName"] for g in iam.list_groups_for_user(UserName=n)["Groups"]],
                       "attached": [p["PolicyName"] for p in iam.list_attached_user_policies(UserName=n)["AttachedPolicies"]], "inline": iam.list_user_policies(UserName=n)["PolicyNames"], "mfa": len(iam.list_mfa_devices(UserName=n)["MFADevices"])}
                try:
                    iam.get_login_profile(UserName=n)
                    row["console"] = True
                except iam.exceptions.NoSuchEntityException:
                    row["console"] = False
                out[n] = row
            return out
        do("users", users)
        do("groups", lambda: {g["GroupName"]: {"attached": [p["PolicyName"] for p in iam.list_attached_group_policies(GroupName=g["GroupName"])["AttachedPolicies"]],
                                               "inline": {p: iam.get_group_policy(GroupName=g["GroupName"], PolicyName=p)["PolicyDocument"] for p in iam.list_group_policies(GroupName=g["GroupName"])["PolicyNames"]}} for g in pages(iam, "list_groups", "Groups")})
        do("summary", lambda: iam.get_account_summary()["SummaryMap"])

        def roles():
            out = {}
            for x in pages(iam, "list_roles", "Roles"):
                if x["Path"].startswith("/aws-service-role/"):
                    continue
                n = x["RoleName"]
                out[n] = {"trust": x["AssumeRolePolicyDocument"], "attached": [p["PolicyName"] for p in iam.list_attached_role_policies(RoleName=n)["AttachedPolicies"]],
                          "inline": {p: iam.get_role_policy(RoleName=n, PolicyName=p)["PolicyDocument"] for p in iam.list_role_policies(RoleName=n)["PolicyNames"]}, "last": str(iam.get_role(RoleName=n)["Role"].get("RoleLastUsed", {}).get("LastUsedDate"))[:10]}
            return out
        do("roles", roles)
        do("policies", lambda: {p["PolicyName"]: iam.get_policy_version(PolicyArn=p["Arn"], VersionId=p["DefaultVersionId"])["PolicyVersion"]["Document"] for p in pages(iam, "list_policies", "Policies", Scope="Local")})

        def simulate():
            out = {}
            who = ["arn:aws:iam::%s:user/%s" % (ACC, u) for u in OUT["users"]] + ["arn:aws:iam::%s:role/%s" % (ACC, n) for n in sorted({f["role"] for f in OUT["fn"].values()})]
            for arn in who:
                for region in ("us-east-1", "eu-west-1"):
                    try:
                        got = iam.simulate_principal_policy(PolicySourceArn=arn, ActionNames=COSTLY, ContextEntries=[{"ContextKeyName": "aws:RequestedRegion", "ContextKeyValues": [region], "ContextKeyType": "string"}], MaxItems=200)["EvaluationResults"]
                        out[arn.split(":", 5)[-1] + "@" + region] = {"allowed": [e["EvalActionName"] for e in got if e["EvalDecision"] == "allowed"], "sealed": [e["EvalActionName"] for e in got if e["EvalDecision"] == "explicitDeny"]}
                    except Exception as ex:  # noqa: BLE001
                        out[arn.split(":", 5)[-1] + "@" + region] = str(ex)[:160]
            return out

        def fns():
            base = {f["FunctionName"]: f for f in pages(lam, "list_functions", "Functions")}

            def one(n):
                f = base[n]
                env = f.get("Environment", {}).get("Variables", {})
                row = {"role": f["Role"].split("/")[-1], "mem": f["MemorySize"], "to": f["Timeout"], "h": f.get("Handler"), "env_secretish": sorted(k for k, v in env.items() if KEYISH.search(k) and len(v) >= 12 and not v.startswith("/"))}
                row["reserved"] = lam.get_function_concurrency(FunctionName=n).get("ReservedConcurrentExecutions")
                try:
                    u = lam.get_function_url_config(FunctionName=n)
                    row["url"] = [u["AuthType"], (u.get("Cors") or {}).get("AllowOrigins"), u.get("InvokeMode")]
                except lam.exceptions.ResourceNotFoundException:
                    pass
                try:
                    pol = json.loads(lam.get_policy(FunctionName=n)["Policy"])
                    row["open"] = [[s.get("Sid"), s.get("Principal"), s.get("Action"), s.get("Condition")] for s in pol["Statement"] if s.get("Principal") in ("*", {"AWS": "*"}) or (isinstance(s.get("Principal"), dict) and s["Principal"].get("AWS") not in (None,) and ACC not in str(s["Principal"].get("AWS")))]
                except lam.exceptions.ResourceNotFoundException:
                    pass
                return n, row
            with cf.ThreadPoolExecutor(12) as ex:
                return dict(ex.map(one, sorted(base)))
        do("fn", fns)
        do("simulate", simulate)
        do("lambda_account", lambda: {k: v for k, v in lam.get_account_settings().items() if k != "ResponseMetadata"})

        def bkts():
            out = {}
            for b in s3.list_buckets()["Buckets"]:
                n, row = b["Name"], {}
                for k, f in (("policy", lambda: json.loads(s3.get_bucket_policy(Bucket=n)["Policy"])), ("status", lambda: s3.get_bucket_policy_status(Bucket=n)["PolicyStatus"]), ("pab", lambda: s3.get_public_access_block(Bucket=n)["PublicAccessBlockConfiguration"]),
                             ("enc", lambda: s3.get_bucket_encryption(Bucket=n)["ServerSideEncryptionConfiguration"]), ("own", lambda: s3.get_bucket_ownership_controls(Bucket=n)["OwnershipControls"]), ("web", lambda: bool(s3.get_bucket_website(Bucket=n))),
                             ("repl", lambda: s3.get_bucket_replication(Bucket=n)["ReplicationConfiguration"]), ("notif", lambda: {k: v for k, v in s3.get_bucket_notification_configuration(Bucket=n).items() if k != "ResponseMetadata"}), ("metrics", lambda: [m["Id"] for m in s3.list_bucket_metrics_configurations(Bucket=n).get("MetricsConfigurationList", [])]), ("accel", lambda: s3.get_bucket_accelerate_configuration(Bucket=n).get("Status")), ("payer", lambda: s3.get_bucket_request_payment(Bucket=n)["Payer"])):
                    try:
                        row[k] = f()
                    except Exception as ex:  # noqa: BLE001
                        row[k] = getattr(ex, "response", {}).get("Error", {}).get("Code") or type(ex).__name__
                out[n] = row
            return out
        do("buckets", bkts)
        ssm = cl("ssm")
        do("ssm", lambda: [[p["Name"], p["Type"], str(p["LastModifiedDate"])[:10]] for p in pages(ssm, "describe_parameters", "Parameters")])
        sns, sqs = cl("sns"), cl("sqs")
        do("sns", lambda: {t["TopicArn"].split(":")[-1]: {"policy": json.loads(sns.get_topic_attributes(TopicArn=t["TopicArn"])["Attributes"]["Policy"]), "subs": [[s["Protocol"], s["SubscriptionArn"][-12:] if s["SubscriptionArn"].startswith("arn") else s["SubscriptionArn"], s["Endpoint"].split(":")[-1] if s["Protocol"] == "lambda" else "(address)"] for s in sns.list_subscriptions_by_topic(TopicArn=t["TopicArn"])["Subscriptions"]]} for t in pages(sns, "list_topics", "Topics")})
        do("sms", lambda: sns.get_sms_attributes()["attributes"])
        do("sqs", lambda: {u.split("/")[-1]: {k: v for k, v in sqs.get_queue_attributes(QueueUrl=u, AttributeNames=["All"])["Attributes"].items() if k in ("Policy", "ApproximateNumberOfMessages", "MessageRetentionPeriod", "CreatedTimestamp", "LastModifiedTimestamp")} for u in sqs.list_queues().get("QueueUrls", [])})
        do("ses", lambda: {k: v for k, v in cl("sesv2").get_account().items() if k in ("ProductionAccessEnabled", "SendQuota", "SendingEnabled")})
        do("trails", lambda: [[t["Name"], t.get("IsMultiRegionTrail"), t.get("S3BucketName")] for t in cl("cloudtrail").describe_trails()["trailList"]])
        do("events", lambda: [[str(e["EventTime"])[:16], e["EventName"], e.get("Username")] for n in ("ConsoleLogin", "CreateAccessKey", "CreateUser", "PutGroupPolicy", "AttachGroupPolicy") for e in cl("cloudtrail").lookup_events(LookupAttributes=[{"AttributeKey": "EventName", "AttributeValue": n}], MaxResults=20)["Events"]])
        do("guardduty", lambda: cl("guardduty").list_detectors()["DetectorIds"])
        do("analyzer", lambda: [a["name"] for a in cl("accessanalyzer").list_analyzers()["analyzers"]])
        do("alarms", lambda: [{k: (str(v) if k == "StateUpdatedTimestamp" else v) for k, v in a.items() if k in ("AlarmName", "StateValue", "ActionsEnabled", "AlarmActions", "MetricName", "Namespace", "Threshold", "Period", "EvaluationPeriods", "TreatMissingData", "Statistic", "ComparisonOperator", "StateUpdatedTimestamp")} for a in pages(cw, "describe_alarms", "MetricAlarms")])
        bd = cl("budgets")
        do("budgets", lambda: [{"n": b["BudgetName"], "lim": b.get("BudgetLimit"), "unit": b["TimeUnit"], "spend": b.get("CalculatedSpend"), "upd": str(b.get("LastUpdatedTime")), "notes": [[n["NotificationType"], n["Threshold"], n["ThresholdType"]] for n in bd.describe_notifications_for_budget(AccountId=ACC, BudgetName=b["BudgetName"]).get("Notifications", [])]} for b in bd.describe_budgets(AccountId=ACC).get("Budgets", [])])
        do("budget_actions", lambda: [[a["BudgetName"], a["ActionType"], a["Status"], a["ActionThreshold"], a["ApprovalModel"]] for a in bd.describe_budget_actions_for_account(AccountId=ACC)["Actions"]])
        now = datetime.now(timezone.utc)

        def peak():
            out = {}
            for m, st in (("ConcurrentExecutions", "Maximum"), ("UnreservedConcurrentExecutions", "Maximum"), ("Throttles", "Sum"), ("Invocations", "Sum"), ("Errors", "Sum")):
                p = cw.get_metric_statistics(Namespace="AWS/Lambda", MetricName=m, StartTime=now - timedelta(days=53), EndTime=now, Period=86400, Statistics=[st])["Datapoints"]
                out[m] = {x["Timestamp"].strftime("%m-%d"): x[st] for x in p}
            return out
        do("lambda_daily", peak)

        def regions():
            out = {}
            for rg in [x["RegionName"] for x in cl("ec2").describe_regions()["Regions"]]:
                row = {}
                for k, f in (("lambda", lambda: len(pages(cl("lambda", rg), "list_functions", "Functions"))), ("ec2", lambda: [[i["State"]["Name"], i["InstanceType"]] for x in pages(cl("ec2", rg), "describe_instances", "Reservations") for i in x["Instances"]]),
                             ("vol", lambda: [v["Size"] for v in pages(cl("ec2", rg), "describe_volumes", "Volumes")])):
                    try:
                        row[k] = f()
                    except Exception as ex:  # noqa: BLE001
                        row[k] = getattr(ex, "response", {}).get("Error", {}).get("Code") or type(ex).__name__
                out[rg] = row
            return out
        do("regions", regions)
        do("layers", lambda: [x["LayerName"] for x in pages(lam, "list_layers", "Layers")])
        do("whoami", lambda: cl("sts").get_caller_identity()["Arn"].split("/")[-1])
        do("governor_control", lambda: json.loads(s3.get_object(Bucket="justhodl-ops-private-%s" % ACC, Key="spend-governor/control.json")["Body"].read()))
        do("governor_state", lambda: {k: v for k, v in json.loads(s3.get_object(Bucket="justhodl-ops-private-%s" % ACC, Key="spend-governor/state.json")["Body"].read()).items() if k not in ("meter",)})
        do("esm", lambda: [[e.get("FunctionArn", "").split(":")[-1], e.get("EventSourceArn", "").split(":")[-1], e["State"]] for e in pages(lam, "list_event_source_mappings", "EventSourceMappings")])
        r.log("parts read: %d; not readable by the runner: %d" % (len(OUT), sum(isinstance(v, str) for v in OUT.values())))
        r.lines.append("<!-- SEALED")
        r.lines.append(sealed_report.seal(base64.b64encode(gzip.compress(json.dumps(OUT, default=str).encode())).decode(), (ROOT / "aws/ops/checks/sealed_report_172.pem").read_text()))
        r.lines.append("SEALED-END -->")
        r.ok("read-only; nothing changed")


if __name__ == "__main__":
    main()
