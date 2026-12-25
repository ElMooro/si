#!/usr/bin/env python3
"""A seat in the feed's test room for the phone test: prints FLOOR (address) and SEAT (a session good for an hour, hidden in
the log). "clear" empties the room again. The real feed is never touched."""
import hashlib
import hmac
import base64
import json
import os
import sys
import urllib.request
import uuid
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
    # The site is locked (2026-12-25): the pretend phone gets the site's own cookie for an hour, by a code only this test knows
    # (justhodl-door, checkCode). It can read; it can allow no computer.
    sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "aws/shared"))
    import jh_pass
    door, code = str(uuid.uuid4()), "".join("ABCDEFGHJKLMNPQRSTUVWXYZ23456789"[x & 31] for x in os.urandom(8))
    mark = base64.urlsafe_b64encode(hmac.new(jh_pass.value("key").encode(), f"code:{door}:{code}".encode(), hashlib.sha256).digest()).decode().rstrip("=")
    urllib.request.urlopen(urllib.request.Request("https://api.cloudflare.com/client/v4/accounts/%s/storage/kv/namespaces/43a046649f05407dac2b9e50a489e2e9/values/door:code:%s?expiration_ttl=900" % (os.environ["CLOUDFLARE_ACCOUNT_ID"], door),
                           data=(mark + ".proof").encode(), method="PUT", headers={"Authorization": "Bearer " + os.environ["CLOUDFLARE_API_TOKEN"]}), timeout=30).read()
    for x in (a, b, code):
        print(f"::add-mask::{x}", file=sys.stderr)
    print(f"export DOOR_ID={door} DOOR_CODE={code} SEAT={a} FRIEND={b} FLOOR={boto3.client('lambda', 'us-east-1').get_function_url_config(FunctionName='justhodl-community')['FunctionUrl']}")
