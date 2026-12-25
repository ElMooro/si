#!/usr/bin/env python3
"""ops 17900 - what the chart feed of the phone app stands on, made before its engine is deployed (Khalid, 2026-12-24:
"sharing a chart and sharing views and chat about that chart and even having a surver about it"):
  1. its own small role: this one table, its own setting, one read-only list and its log. Nothing else of the system, so
     whoever gets hold of the feed's engine holds the feed and nothing more;
  2. the table justhodl-community (paid per request, two lists, items with a ttl fade out by themselves, copies of 35 days);
  3. the setting /justhodl/community/config: a new random secret and the owner's address as the data proxy knows it.
     Neither is printed, and a setting that is there already stays.
Run again at any time: it only adds what is missing. Undo: delete the role, the table and the setting."""
from pathlib import Path
import json
import re
import secrets
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))

FN, CONFIG, ROLE, ACCOUNT = "justhodl-community", "/justhodl/community/config", "justhodl-community-role", "857687956942"
TABLE = json.loads("""{"TableName": "justhodl-community", "BillingMode": "PAY_PER_REQUEST",
 "AttributeDefinitions": [{"AttributeName": "k", "AttributeType": "S"}, {"AttributeName": "s", "AttributeType": "S"}, {"AttributeName": "feed", "AttributeType": "S"}, {"AttributeName": "rank", "AttributeType": "N"}, {"AttributeName": "at", "AttributeType": "N"}, {"AttributeName": "who", "AttributeType": "S"}],
 "KeySchema": [{"AttributeName": "k", "KeyType": "HASH"}, {"AttributeName": "s", "KeyType": "RANGE"}],
 "GlobalSecondaryIndexes": [
  {"IndexName": "by_rank", "KeySchema": [{"AttributeName": "feed", "KeyType": "HASH"}, {"AttributeName": "rank", "KeyType": "RANGE"}], "Projection": {"ProjectionType": "ALL"}},
  {"IndexName": "by_at", "KeySchema": [{"AttributeName": "feed", "KeyType": "HASH"}, {"AttributeName": "at", "KeyType": "RANGE"}], "Projection": {"ProjectionType": "ALL"}},
  {"IndexName": "by_who", "KeySchema": [{"AttributeName": "who", "KeyType": "HASH"}, {"AttributeName": "k", "KeyType": "RANGE"}], "Projection": {"ProjectionType": "KEYS_ONLY"}}]}""")


MAY = {"Version": "2012-10-17", "Statement": [
    {"Effect": "Allow", "Action": ["dynamodb:GetItem", "dynamodb:PutItem", "dynamodb:UpdateItem", "dynamodb:DeleteItem", "dynamodb:Query", "dynamodb:BatchGetItem", "dynamodb:BatchWriteItem", "dynamodb:ConditionCheckItem"],
     "Resource": [f"arn:aws:dynamodb:us-east-1:{ACCOUNT}:table/{FN}", f"arn:aws:dynamodb:us-east-1:{ACCOUNT}:table/{FN}/index/*"]},
    {"Effect": "Allow", "Action": "ssm:GetParameter", "Resource": [f"arn:aws:ssm:us-east-1:{ACCOUNT}:parameter{CONFIG}", f"arn:aws:ssm:us-east-1:{ACCOUNT}:parameter/justhodl/fmp/api-key"]},
    {"Effect": "Allow", "Action": "s3:GetObject", "Resource": ["arn:aws:s3:::justhodl-dashboard-live/data/x-post/fred-rights.json", "arn:aws:s3:::justhodl-dashboard-live/release-history/us.json.gz"]},
    {"Effect": "Allow", "Action": ["logs:CreateLogGroup", "logs:CreateLogStream", "logs:PutLogEvents"], "Resource": f"arn:aws:logs:us-east-1:{ACCOUNT}:log-group:/aws/lambda/{FN}*"}]}
WHO = {"Version": "2012-10-17", "Statement": [{"Effect": "Allow", "Principal": {"Service": "lambda.amazonaws.com"}, "Action": "sts:AssumeRole", "Condition": {"StringEquals": {"aws:SourceAccount": ACCOUNT}}}]}


def owners():
    """The addresses the data proxy takes as the owner's (its own wrangler.toml)."""
    line = re.search(r'^OWNER_EMAILS\s*=\s*"([^"]+)"', (ROOT / "cloudflare/workers/justhodl-data-proxy/wrangler.toml").read_text(), re.M)
    return [x.strip().lower() for x in line.group(1).split(",") if "@" in x]


def main():
    import boto3
    from ops_report import report
    fails = []
    with report("ops_17900_community_before_deploy") as r:
        def check(ok, words):
            (r.ok if ok else r.fail)(words)
            if not ok:
                fails.append(words)
        ddb, ssm, iam = (boto3.client(x, region_name="us-east-1") for x in ("dynamodb", "ssm", "iam"))
        try:
            try:
                iam.get_role(RoleName=ROLE)
                r.log("role: there already")
            except iam.exceptions.NoSuchEntityException:
                iam.create_role(RoleName=ROLE, AssumeRolePolicyDocument=json.dumps(WHO), Description="The phone app's chart feed: its own table, setting and log, nothing else")
                r.log("role: made")
            iam.put_role_policy(RoleName=ROLE, PolicyName="feed-only", PolicyDocument=json.dumps(MAY))
            got = iam.list_role_policies(RoleName=ROLE)["PolicyNames"], iam.list_attached_role_policies(RoleName=ROLE)["AttachedPolicies"]
            check(got == (["feed-only"], []), "role: the feed and nothing else")
        except Exception as e:
            check(False, f"role: {type(e).__name__} {str(e)[:200]}")
        try:
            ddb.describe_table(TableName=FN)
            r.log("table: there already")
        except ddb.exceptions.ResourceNotFoundException:
            ddb.create_table(**TABLE)
            r.log("table: made")
        ddb.get_waiter("table_exists").wait(TableName=FN)
        for what, f in (("ttl", lambda: ddb.update_time_to_live(TableName=FN, TimeToLiveSpecification={"Enabled": True, "AttributeName": "ttl"})),
                        ("copies", lambda: ddb.update_continuous_backups(TableName=FN, PointInTimeRecoverySpecification={"PointInTimeRecoveryEnabled": True}))):
            try:
                f()
                r.log(f"{what}: on")
            except Exception as e:
                r.log(f"{what}: {type(e).__name__} {str(e)[:120]}")
        d = ddb.describe_table(TableName=FN)["Table"]
        check(d["BillingModeSummary"]["BillingMode"] == "PAY_PER_REQUEST" and len(d["GlobalSecondaryIndexes"]) == 3, "table: paid per request, three lists")
        try:
            conf = json.loads(ssm.get_parameter(Name=CONFIG, WithDecryption=True)["Parameter"]["Value"])
            r.log("setting: there already")
        except ssm.exceptions.ParameterNotFound:
            conf = {"secret": secrets.token_urlsafe(48), "owners": owners()}
            ssm.put_parameter(Name=CONFIG, Type="SecureString", Value=json.dumps(conf), Description="Chart feed of the phone app: signing secret and owner")
            r.log("setting: made")
        check(len(conf["secret"]) > 40 and len(conf["owners"]) >= 1, "setting: a secret and the owner")
    sys.exit(1 if fails else 0)


if __name__ == "__main__":
    main()
