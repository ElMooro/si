#!/usr/bin/env python3
"""ops 17901 - the first run of the phone app's chart feed, after its engine is deployed (ops 17900 made what it stands on):
the public address with a ceiling of 5 at once, the feed's own open charts fetched from their sources, then three made-up
people in the room "test" over the real address: posting, thumbs up and the order, survey, chat, report, remove, ban.
The test room is emptied at the end, whatever happened. The real room is only looked at: joining is closed."""
from pathlib import Path
import base64
import json
import secrets
import sys
import time
import urllib.error
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "aws" / "ops"), str(ROOT / "aws" / "lambdas" / "justhodl-community" / "source")]
FN, CONFIG = "justhodl-community", "/justhodl/community/config"


def main():
    import boto3
    from ops_report import report
    import cf_core as C
    from cf_store import Dynamo
    fails = []
    with report("ops_17901_community_first_run") as r:
        def check(ok, words):
            (r.ok if ok else r.fail)(words)
            if not ok:
                fails.append(words)
            return ok
        ddb, ssm, lam, sch = (boto3.client(x, region_name="us-east-1") for x in ("dynamodb", "ssm", "lambda", "scheduler"))
        conf = json.loads(ssm.get_parameter(Name=CONFIG, WithDecryption=True)["Parameter"]["Value"])
        url = lam.get_function_url_config(FunctionName=FN)["FunctionUrl"]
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
        c, most = lam.get_function_configuration(FunctionName=FN), lam.get_function_concurrency(FunctionName=FN).get("ReservedConcurrentExecutions")
        r.log(f"engine: {c['Architectures'][0]}, {c['MemorySize']} MB, {c['Timeout']} s, at most {most} at once, role {c['Role'].split('/')[-1]}")
        check(c["Role"].endswith("/justhodl-community-role") and most == 5, "the engine has its own small role and a ceiling")
        try:
            e = sch.get_schedule(Name="justhodl-community-charts-daily")
            check(e["State"] == "ENABLED" and json.loads(e["Target"]["Input"]) == {"job": "charts"}, "its charts are renewed once a day: " + e["ScheduleExpression"])
        except Exception as e:
            check(False, f"schedule: {type(e).__name__} {str(e)[:120]}")
        t = time.time()
        j = json.loads(boto3.client("lambda", region_name="us-east-1", config=__import__("botocore.config", fromlist=["Config"]).Config(read_timeout=310, retries={"max_attempts": 0})).invoke(FunctionName=FN, Payload=b'{"job": "charts"}')["Payload"].read())
        check(j.get("charts", 0) >= 20, f"the feed's own charts: {j} in {time.time() - t:.0f} s")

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
        people = {n: C.mint(conf["secret"], f"{tag}-{n}", "test", days=1 / 24, n=f"{n.title()} {tag[-3:]}", **({"o": 1} if n == "one" else {})) for n in ("one", "two", "three")}
        db = Dynamo(FN, ddb)
        try:
            check(ask("me")[0] == 401 and ask("hello", token="a.b.c")[0] == 401 and ask("feed", "x.y")[0] == 401, "a stranger is turned away")
            took, ids = [], {}
            pic = base64.b64encode(b"RIFF\0\0\0\0WEBP" + secrets.token_bytes(90000)).decode()
            survey = {"q": "Up?", "o": ["Yes", "No"], "hours": 24}
            mine = {"one": {"sym": "NVDA", "name": "Test chart", "w": 1080, "h": 1100, "type": "image/webp", "pic": pic}, "two": {"sym": "feed:btc", "how": {"r": "1Y", "style": "area"}}, "three": {"sym": "feed:us10y", "how": {"r": "5Y"}}}
            for n in people:
                t = time.time()
                s, j = ask("post", people[n], view="A test", stance="up", px=10, r="1Y", sv=survey, **mine[n])
                took.append(time.time() - t)
                if not check(s == 200, f"{n} posts a chart: {s} {j.get('say', '')}"):
                    raise SystemExit(1)
                ids[n] = j["post"]["id"]
            check(ask("post", people["two"], view="x", **mine["one"])[0] == 400 and ask("post", people["two"], sym="fred:SP500", view="x")[0] == 400, "a member cannot post licensed prices or a picture")
            s, j = ask("post", people["two"], sym="AAPL", view="Words only", px=5)
            check(s == 200 and j["post"]["px"] is None and "pic" not in j["post"], "a member's view on a stock travels as words")
            ask("remove", people["two"], id=j["post"]["id"])
            s, j = ask("chart", people["two"], id="feed:btc")
            check(s == 200 and len(j["obs"]) > 3000 and len(ask("charts", people["two"])[1]["list"]) >= 20, f"a member opens the feed's own Bitcoin chart: {len(j.get('obs', []))} days, last {j.get('obs', [['?']])[-1][0]}")
            for who, what in (("one", "two"), ("three", "two"), ("two", "one")):
                ask("up", people[who], id=ids[what], on=True)
            time.sleep(1)
            t = time.time()
            s, j = ask("feed", people["three"], sort="top")
            took.append(time.time() - t)
            check([p["id"] for p in j["list"]] == [ids["two"], ids["one"], ids["three"]] and [p["up"] for p in j["list"]] == [2, 1, 0], "the most thumbs up is on top, the least at the bottom")
            nv = next(p for p in j["list"] if p["id"] == ids["one"])
            check("pic" not in nv and nv.get("held") and ask("pic", people["three"], id=ids["one"])[0] == 403, "a picture of licensed prices is held back from others")
            check(ask("pic", people["one"], id=ids["one"])[1].get("data") == pic, "its author sees it whole")
            check(ask("answer", people["three"], id=ids["one"], k=1)[1] == {"n": [0, 1], "mine": 1} and ask("answer", people["three"], id=ids["one"], k=0)[1] == {"n": [1, 0], "mine": 0}, "survey: one answer each, changeable")
            m = ask("say", people["two"], id=ids["one"], text="Hello from the test")[1]["msg"]
            check([x["text"] for x in ask("talk", people["one"], id=ids["one"])[1]["list"]] == ["Hello from the test"] and ask("news", people["one"])[1]["list"][0]["text"] == "Hello from the test", "chat reaches the others, and the author hears of it")
            check(all(ask(op, people["two"])[0] == 403 for op in ("desk", "find", "joining", "invite", "ban", "settle")), "the owner's steps are refused to a member")
            ask("report", people["three"], id=ids["one"], msg=m["id"], why="spam")
            desk = ask("desk", people["one"])[1]
            check(len(desk["reports"]) == 1, "a report reaches the owner")
            ask("settle", people["one"], report=desk["reports"][0]["id"], do="ban")
            check(ask("me", people["two"])[0] == 403 and not ask("talk", people["one"], id=ids["one"])[1]["list"], "removed and banned in one step")
            r.log("seconds per question: " + " ".join(f"{x:.2f}" for x in took))
        finally:
            scan = {"TableName": FN, "FilterExpression": "begins_with(#k, :t)", "ExpressionAttributeNames": {"#k": "k"}, "ExpressionAttributeValues": {":t": {"S": "test/"}}, "ProjectionExpression": "#k", "ConsistentRead": True}
            rows = lambda: [i["k"]["S"] for page in ddb.get_paginator("scan").paginate(**scan) for i in page["Items"]]
            n = sum(db.clear(k) for k in set(rows()))
            left = len(rows())
            check(left == 0, f"the test room is empty again ({n} entries cleared)")
        s = db.get("SET", "set") or {"joining": "closed"}
        real = db.query("U", limit=50)
        check(s["joining"] == "closed" and all(p.get("owner") for p in real), f"the real room: joining {s['joining']}, {len(real)} in it")
    sys.exit(1 if fails else 0)


if __name__ == "__main__":
    main()
