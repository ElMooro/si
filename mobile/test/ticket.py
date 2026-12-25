#!/usr/bin/env python3
"""A seat in the feed's test room for the phone test: prints FLOOR (address) and SEAT (a session good for an hour, hidden in
the log). "clear" empties the room again. The real feed is never touched."""
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "aws/lambdas/justhodl-community/source"))
import boto3  # noqa: E402
import cf_core as C  # noqa: E402
from cf_store import Dynamo  # noqa: E402

if sys.argv[1:] == ["clear"]:
    db, ddb = Dynamo("justhodl-community", boto3.client("dynamodb", "us-east-1")), boto3.client("dynamodb", "us-east-1")
    ks = {i["k"]["S"] for p in ddb.get_paginator("scan").paginate(TableName="justhodl-community", FilterExpression="begins_with(#k, :t)", ExpressionAttributeNames={"#k": "k"}, ExpressionAttributeValues={":t": {"S": "test/"}}, ProjectionExpression="#k") for i in p["Items"]}
    print("cleared", sum(db.clear(k) for k in ks))
else:
    secret = json.loads(boto3.client("ssm", "us-east-1").get_parameter(Name="/justhodl/community/config", WithDecryption=True)["Parameter"]["Value"])["secret"]
    a, b = (C.mint(secret, f"phone-{n}", "test", days=1 / 24, n=n.title(), o=int(n == "tester")) for n in ("tester", "friend"))
    for x in (a, b):
        print(f"::add-mask::{x}", file=sys.stderr)
    print(f"export SEAT={a} FRIEND={b} FLOOR={boto3.client('lambda', 'us-east-1').get_function_url_config(FunctionName='justhodl-community')['FunctionUrl']}")
