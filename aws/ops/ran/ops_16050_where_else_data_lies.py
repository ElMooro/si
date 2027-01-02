"""ops 16050 - read-only: names of what else in the account can hold data or keys or act with an engine's rights (builders, notebooks, jobs, machines' disks, streams, databases),
so that a block for another project can name it. Names only, no content; what this lane may not read is said. Findings sealed."""
from pathlib import Path
import json
import re
import sys

import boto3

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "aws/ops/checks"), str(ROOT / "aws/ops")]
import sealed_report  # noqa: E402
from ops_report import report  # noqa: E402

ASKS = (("codebuild", "list_projects", "projects"), ("sagemaker", "list_domains", "Domains"), ("sagemaker", "list_notebook_instances", "NotebookInstances"), ("sagemaker", "list_endpoints", "Endpoints"),
        ("sagemaker", "list_user_profiles", "UserProfiles"), ("glue", "get_jobs", "Jobs"), ("glue", "get_databases", "DatabaseList"), ("stepfunctions", "list_state_machines", "stateMachines"), ("ecs", "list_clusters", "clusterArns"),
        ("ecs", "list_task_definition_families", "families"), ("apprunner", "list_services", "ServiceSummaryList"), ("athena", "list_work_groups", "WorkGroups"), ("rds", "describe_db_instances", "DBInstances"),
        ("ec2", "describe_volumes", "Volumes"), ("ec2", "describe_snapshots", "Snapshots"), ("ec2", "describe_images", "Images"), ("kinesis", "list_streams", "StreamNames"), ("firehose", "list_delivery_streams", "DeliveryStreamNames"),
        ("opensearch", "list_domain_names", "DomainNames"), ("cognito-idp", "list_user_pools", "UserPools"), ("cognito-identity", "list_identity_pools", "IdentityPools"), ("efs", "describe_file_systems", "FileSystems"),
        ("events", "list_connections", "Connections"), ("events", "list_event_buses", "EventBuses"), ("cloudformation", "list_stacks", "StackSummaries"), ("s3control", "list_access_points", "AccessPointList"),
        ("dynamodb", "list_backups", "BackupSummaries"), ("backup", "list_backup_vaults", "BackupVaultList"), ("kms", "list_keys", "Keys"), ("dataexchange", "list_data_sets", "DataSets"), ("batch", "describe_job_queues", "jobQueues"),
        ("redshift-serverless", "list_workgroups", "workgroups"), ("timestream-write", "list_databases", "Databases"), ("ssm", "describe_instance_information", "InstanceInformationList"), ("ssm", "list_documents", "DocumentIdentifiers"))
MORE = {"list_user_pools": {"MaxResults": 20}, "list_identity_pools": {"MaxResults": 20}, "describe_snapshots": {"OwnerIds": ["self"]}, "describe_images": {"Owners": ["self"]}, "list_access_points": {"AccountId": "857687956942"},
        "list_documents": {"Filters": [{"Key": "Owner", "Values": ["Self"]}]}}


def main():
    s, out = boto3.Session(region_name="us-east-1"), {}
    with report("ops_16050_where_else_data_lies") as rep:
        for service, op, key in ASKS:
            try:
                got = getattr(s.client(service), op)(**MORE.get(op, {})).get(key, [])
                out[service + " " + op] = [x if isinstance(x, str) else next((str(x[k]) for k in x if re.search(r"(name|id|arn)$", k, re.I)), "?") for x in got][:60]
            except Exception as e:  # noqa: BLE001
                out[service + " " + op] = "NO: " + type(e).__name__ + " " + re.sub(r".*(AccessDenied\w*|not authorized).*", r"\1", str(e))[:90]
        iam = s.client("iam")
        try:
            out["who may be taken on"] = [(r["RoleName"], sorted({str(v)[:80] for st in r["AssumeRolePolicyDocument"]["Statement"] for v in st["Principal"].values()})) for p in iam.get_paginator("list_roles").paginate() for r in p["Roles"]
                                          if not r["RoleName"].startswith("AWSServiceRole")]
        except Exception as e:  # noqa: BLE001
            out["who may be taken on"] = "NO: " + type(e).__name__
        rep.lines.append("```\n" + sealed_report.seal(json.dumps(out, default=str, indent=0)) + "```\n")
        rep.log("done, sealed: %d questions, %d not allowed to this lane" % (len(out), sum(str(v).startswith("NO:") for v in out.values())))


if __name__ == "__main__":
    main()
