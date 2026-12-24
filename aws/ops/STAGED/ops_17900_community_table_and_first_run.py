#!/usr/bin/env python3
"""ops 17900 - the chart feed of the phone app (Khalid, 2026-12-24: "sharing a chart and sharing views and chat about that chart
and even having a surver about it with most chart with thumbs up moving top"). Makes what justhodl-community needs and shows
that several people can use it:
  1. the table justhodl-community (paid per request, two lists, items with a ttl fade out by themselves);
  2. the setting /justhodl/community/config: a new random secret and the owner's address as the data proxy knows it.
     Neither is printed, and a setting that is there already stays;
  3. the engine's address, then a feed of three made-up people in the room "test", over the real address: posting, thumbs
     up and the order, survey, chat, report, remove, ban. The room is emptied at the end, whatever happened;
  4. the real room: joining is closed and nobody is in it who should not be.
Run again at any time: it only adds what is missing. Undo: delete the function, the table and the setting."""
from pathlib import Path
import base64
import json
import re
import secrets
import sys
import time
import urllib.error
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "aws" / "ops"), str(ROOT / "aws" / "lambdas" / "justhodl-community" / "source")]

FN, CONFIG = "justhodl-community", "/justhodl/community/config"
TABLE = json.loads("""{"TableName": "justhodl-community", "BillingMode": "PAY_PER_REQUEST",
 "AttributeDefinitions": [{"AttributeName": "k", "AttributeType": "S"}, {"AttributeName": "s", "AttributeType": "S"}, {"AttributeName": "feed", "AttributeType": "S"}, {"AttributeName": "rank", "AttributeType": "N"}, {"AttributeName": "at", "AttributeType": "N"}, {"AttributeName": "who", "AttributeType": "S"}],
 "KeySchema": [{"AttributeName": "k", "KeyType": "HASH"}, {"AttributeName": "s", "KeyType": "RANGE"}],
 "GlobalSecondaryIndexes": [
  {"IndexName": "by_rank", "KeySchema": [{"AttributeName": "feed", "KeyType": "HASH"}, {"AttributeName": "rank", "KeyType": "RANGE"}], "Projection": {"ProjectionType": "ALL"}},
  {"IndexName": "by_at", "KeySchema": [{"AttributeName": "feed", "KeyType": "HASH"}, {"AttributeName": "at", "KeyType": "RANGE"}], "Projection": {"ProjectionType": "ALL"}},
  {"IndexName": "by_who", "KeySchema": [{"AttributeName": "who", "KeyType": "HASH"}, {"AttributeName": "k", "KeyType": "RANGE"}], "Projection": {"ProjectionType": "KEYS_ONLY"}}]}""")


def owners():
    """The addresses the data proxy takes as the owner's (its own wrangler.toml)."""
    line = re.search(r'^OWNER_EMAILS\s*=\s*"([^"]+)"', (ROOT / "cloudflare/workers/justhodl-data-proxy/wrangler.toml").read_text(), re.M)
    return [x.strip().lower() for x in line.group(1).split(",") if "@" in x]


def main():
    import boto3
    from ops_report import report
    import cf_core as C
    fails = []
    with report("ops_17900_community_table_and_first_run") as r:
        def check(ok, words):
            (r.ok if ok else r.fail)(words)
            if not ok:
                fails.append(words)
            return ok
        ddb, ssm, lam = (boto3.client(x, region_name="us-east-1") for x in ("dynamodb", "ssm", "lambda"))
        try:
            ddb.describe_table(TableName=FN)
            r.log("table: there already")
        except ddb.exceptions.ResourceNotFoundException:
            ddb.create_table(**TABLE)
            r.log("table: made")
        ddb.get_waiter("table_exists").wait(TableName=FN)
        try:
            ddb.update_time_to_live(TableName=FN, TimeToLiveSpecification={"Enabled": True, "AttributeName": "ttl"})
        except Exception as e:
            r.log(f"ttl: {type(e).__name__} (on already)")
        d = ddb.describe_table(TableName=FN)["Table"]
        check(d["BillingModeSummary"]["BillingMode"] == "PAY_PER_REQUEST" and len(d["GlobalSecondaryIndexes"]) == 2, "table: paid per request, two lists")
        try:
            conf = json.loads(ssm.get_parameter(Name=CONFIG, WithDecryption=True)["Parameter"]["Value"])
            r.log("setting: there already")
        except ssm.exceptions.ParameterNotFound:
            conf = {"secret": secrets.token_urlsafe(48), "owners": owners()}
            ssm.put_parameter(Name=CONFIG, Type="SecureString", Value=json.dumps(conf), Description="Chart feed of the phone app: signing secret and owner")
            r.log("setting: made")
        check(len(conf["secret"]) > 40 and len(conf["owners"]) >= 1, "setting: a secret and the owner")
        url = None
        for _ in range(60):
            try:
                url = lam.get_function_url_config(FunctionName=FN)["FunctionUrl"]
                if lam.get_function_configuration(FunctionName=FN)["LastUpdateStatus"] == "Successful":
                    break
            except lam.exceptions.ResourceNotFoundException:
                pass
            time.sleep(10)
        if not check(bool(url), "engine: it has an address"):
            sys.exit(1)
        try:                                   # a small ceiling: a flood of strangers can never cost more than cents
            lam.put_function_concurrency(FunctionName=FN, ReservedConcurrentExecutions=5)
        except Exception as e:
            r.log(f"ceiling not set: {type(e).__name__} {str(e)[:120]}")
        for sid, act, extra in (("public-url", "lambda:InvokeFunctionUrl", {"FunctionUrlAuthType": "NONE"}), ("public-url-invoke", "lambda:InvokeFunction", {"InvokedViaFunctionUrl": True})):
            try:
                lam.add_permission(FunctionName=FN, StatementId=sid, Action=act, Principal="*", **extra)
            except lam.exceptions.ResourceConflictException:
                pass
        time.sleep(6)
        c = lam.get_function_configuration(FunctionName=FN)
        r.log(f"engine: {c['Architectures'][0]}, {c['MemorySize']} MB, {c['Timeout']} s, at most {lam.get_function_concurrency(FunctionName=FN).get('ReservedConcurrentExecutions')} at once")

        def ask(op, who=None, **a):
            h = {"Content-Type": "application/json", "User-Agent": "JustHodl ops", **({"Authorization": "Bearer " + who} if who else {})}
            try:
                x = urllib.request.urlopen(urllib.request.Request(url, data=json.dumps({"op": op, **a}).encode(), headers=h), timeout=30)
                return x.status, json.loads(x.read())
            except urllib.error.HTTPError as e:
                try:
                    return e.code, json.loads(e.read())
                except ValueError:
                    return e.code, {}

        tag = "test-" + secrets.token_hex(3)
        people = {n: C.mint(conf["secret"], f"{tag}-{n}", "test", days=1, n=f"{n.title()} {tag[-3:]}", **({"o": 1} if n == "one" else {})) for n in ("one", "two", "three")}
        from cf_store import Dynamo
        db = Dynamo(FN, ddb)
        try:
            check(ask("me")[0] == 401 and ask("hello", token="a.b.c")[0] == 401 and ask("feed", "x.y")[0] == 401, "a stranger is turned away")
            took, ids = [], {}
            pic = base64.b64encode(b"RIFF\0\0\0\0WEBP" + secrets.token_bytes(90000)).decode()
            for n in people:
                t = time.time()
                s, j = ask("post", people[n], sym="NVDA" if n == "one" else "fred:UNRATE", name="Test chart", view="A test", stance="up", px=10, r="1Y", w=1080, h=1100, type="image/webp", pic=pic, sv={"q": "Up?", "o": ["Yes", "No"], "hours": 24})
                took.append(time.time() - t)
                check(s == 200, f"{n} posts a chart: {s} {j.get('say', '')}")
                ids[n] = j["post"]["id"]
            for who, what in (("one", "two"), ("three", "two"), ("two", "one")):
                ask("up", people[who], id=ids[what], on=True)
            time.sleep(1)
            t = time.time()
            s, j = ask("feed", people["three"], sort="top")
            took.append(time.time() - t)
            check([p["id"] for p in j["list"]] == [ids["two"], ids["one"], ids["three"]] and [p["up"] for p in j["list"]] == [2, 1, 0], "the most thumbs up is on top, the least at the bottom")
            nv = next(p for p in j["list"] if p["id"] == ids["one"])
            check("pic" not in nv and nv.get("held") and ask("pic", people["three"], id=ids["one"])[0] == 403, "a picture of licensed prices is held back from others")
            check(ask("pic", people["one"], id=ids["one"])[1].get("data") == pic and ask("pic", people["three"], id=ids["two"])[1].get("data") == pic, "its author sees it, and everybody sees an open one whole")
            check(ask("answer", people["three"], id=ids["one"], k=1)[1] == {"n": [0, 1], "mine": 1} and ask("answer", people["three"], id=ids["one"], k=0)[1] == {"n": [1, 0], "mine": 0}, "survey: one answer each, changeable")
            m = ask("say", people["two"], id=ids["one"], text="Hello from the test")[1]["msg"]
            check([x["text"] for x in ask("talk", people["one"], id=ids["one"])[1]["list"]] == ["Hello from the test"] and ask("news", people["one"])[1]["list"][0]["text"] == "Hello from the test", "chat reaches the others, and the author hears of it")
            ask("report", people["three"], id=ids["one"], msg=m["id"], why="spam")
            desk = ask("desk", people["one"])[1]
            check(len(desk["reports"]) == 1 and ask("desk", people["two"])[0] == 403, "a report reaches the owner only")
            ask("settle", people["one"], report=desk["reports"][0]["id"], do="ban")
            check(ask("me", people["two"])[0] == 403 and not ask("talk", people["one"], id=ids["one"])[1]["list"], "removed and banned in one step")
            r.log("seconds per question: " + " ".join(f"{x:.2f}" for x in took))
        finally:
            n = 0
            for page in ddb.get_paginator("scan").paginate(TableName=FN, FilterExpression="begins_with(#k, :t)", ExpressionAttributeNames={"#k": "k"}, ExpressionAttributeValues={":t": {"S": "test/"}}, ProjectionExpression="#k"):
                for k in {i["k"]["S"] for i in page["Items"]}:
                    n += db.clear(k)
            left = sum(p["Count"] for p in ddb.get_paginator("scan").paginate(TableName=FN, FilterExpression="begins_with(#k, :t)", ExpressionAttributeNames={"#k": "k"}, ExpressionAttributeValues={":t": {"S": "test/"}}, Select="COUNT"))
            check(left == 0, f"the test room is empty again ({n} entries cleared)")
        s = db.get("SET", "set") or {"joining": "closed"}
        real = db.query("U", limit=50)
        check(s["joining"] == "closed" and all(p.get("owner") for p in real), f"the real room: joining {s['joining']}, {len(real)} in it, {len(db.query('I'))} codes")
    sys.exit(1 if fails else 0)


if __name__ == "__main__":
    main()
