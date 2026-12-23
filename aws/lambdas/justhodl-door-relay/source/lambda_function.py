"""justhodl-door-relay 1.0.1 - the part of the site's sign-in door that lives on AWS (Khalid, 2026-12-23: "Yes, add a
sign-in"; 2026-11-29: "i dont wanna get locked out of it").

{"op": "code", "code": "ABCD-EFGH"}: e-mails the one-time code to the owner, so the site can be opened when the sign-in
service is paused or down. It goes through an alert topic that already reaches the owner's inbox, and only while that
topic has exactly one reader, so that a code can never reach anybody else. The Worker (justhodl-door) makes and checks
the code; nothing is kept here.

Asked only by the Worker: the call must carry the door key (jh_pass.value("key")). {"ping": true} from inside AWS says
whether a code could be sent, without sending one."""
import hmac
import json
import os
import re

import boto3

import jh_pass

VERSION = "1.0.1"
# Topics that already reach the owner's inbox. The first one with exactly one reader, an e-mail address, is used.
TOPICS = ["arn:aws:sns:us-east-1:857687956942:" + t for t in os.environ.get("CODE_TOPICS", "liquidity-alerts-v2,liquidity").split(",")]
CODE = re.compile(r"^[A-Z0-9]{4}-[A-Z0-9]{4}$")
sns = boto3.client("sns", region_name="us-east-1")


def answer(status, **body):
    return {"statusCode": status, "headers": {"Content-Type": "application/json", "Cache-Control": "no-store"}, "body": json.dumps(body)}


def one_reader():
    """The topic that reaches one confirmed e-mail address and nothing else, or None."""
    for topic in TOPICS:
        subs = [s for page in sns.get_paginator("list_subscriptions_by_topic").paginate(TopicArn=topic) for s in page["Subscriptions"]]
        live = [s for s in subs if s.get("SubscriptionArn") not in ("PendingConfirmation", "Deleted")]
        if len(live) == 1 and live[0]["Protocol"] == "email":
            return topic
    return None


def lambda_handler(event, context):
    event = event or {}
    if "requestContext" not in event:                                        # invoked from inside the account
        return {"version": VERSION, "can_send": bool(one_reader())} if event.get("ping") else {"error": "nothing to do"}
    given = {str(k).lower(): str(v) for k, v in (event.get("headers") or {}).items()}.get("x-jh-door", "")
    key = jh_pass.value("key")
    if not key or not hmac.compare_digest(given.encode(), key.encode()):
        return answer(403, error="not for you")
    try:
        body = json.loads(event.get("body") or "{}")
    except ValueError:
        return answer(400, error="unreadable")
    if body.get("op") != "code" or not CODE.match(str(body.get("code") or "")):
        return answer(400, error="unknown request")
    topic = one_reader()
    if not topic:
        print("code not sent: no topic has exactly one reader")
        return answer(503, error="mail not available")
    sns.publish(TopicArn=topic, Subject="Your justhodl.ai sign-in code", Message=(
        "Your justhodl.ai sign-in code is %s\n\nIt works once, for 15 minutes. Type it on the sign-in page that asked for it.\n\n"
        "If you did not ask for a code, somebody opened your sign-in page. Without the code they stay out, so there is nothing to do."
        % body["code"]))
    return answer(200, ok=True)
