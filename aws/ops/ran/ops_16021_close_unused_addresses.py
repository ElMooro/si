"""ops 16021 - "No outer system should.be able to scrap it or retrieve any kind of sata from it" (Khalid, 2026-12-25). Closes the
addresses nobody asks: engine addresses with no reader in the system and no question in 14 days answer signed AWS callers only
(the engines run on their schedules as before), and API gateways left from 2025 stop answering. Nothing is deleted. What each was
is kept in the private ops bucket first; UNDO = True puts it all back. Findings sealed."""
from pathlib import Path
import http.client
import json
import sys
import time

import boto3
from botocore.config import Config

HERE = Path(__file__).resolve()
for p in (HERE.parents[1], HERE.parents[1] / "checks"):
    sys.path.insert(0, str(p))
from ops_report import report  # noqa: E402
import sealed_report  # noqa: E402

UNDO = False
R, BUCKET, KEY = "us-east-1", "justhodl-ops-private-857687956942", "sign-in-door/ops-16021-before.json"
# They ask who is calling themselves: the phone feed, the Sharadar desk, the door's own mail relay, the notes button in Chrome.
OWN_LOCK = {"justhodl-community", "justhodl-sharadar-desk", "justhodl-door-relay", "justhodl-tv-notes-ingest"}
# Our own engines and pages ask these, and the engine behind each one asks who is calling (door_guard).
USED = {"q7vco36knh", "i5msak7bhk", "klehdyiwrl", "i1hgpjotq7", "r9ywtw4dj3", "fjf6t3ne4h"}
C = Config(retries={"max_attempts": 10, "mode": "adaptive"})
lam, a2, a1, s3 = (boto3.client(n, region_name=R, config=C) for n in ("lambda", "apigatewayv2", "apigateway", "s3"))
out, bad = [], 0


def say(*a):
    out.append(" ".join(str(x) for x in a))


def status(host, path="/"):
    c = http.client.HTTPSConnection(host, timeout=20)
    try:
        c.request("GET", path, headers={"User-Agent": "Mozilla/5.0"})
        return c.getresponse().status
    except Exception as e:  # noqa: BLE001
        return type(e).__name__
    finally:
        c.close()


def rest(api, closed):
    a1.update_rest_api(restApiId=api, patchOperations=[{"op": "replace", "path": "/disableExecuteApiEndpoint", "value": "true" if closed else "false"}])
    for s in a1.get_stages(restApiId=api)["item"]:          # a REST gateway takes the change at its next deployment
        a1.create_deployment(restApiId=api, stageName=s["stageName"], description="ops 16021 " + ("closed" if closed else "opened again"))
        time.sleep(6)


with report("ops_16021_close_unused_addresses") as rep:
    if UNDO:
        was = json.loads(s3.get_object(Bucket=BUCKET, Key=KEY)["Body"].read())
        for fn in was["urls"]:
            lam.update_function_url_config(FunctionName=fn, AuthType="NONE")
        for i in was["api2"]:
            a2.update_api(ApiId=i, DisableExecuteApiEndpoint=False)
        for i in was["api1"]:
            rest(i, False)
        rep.log("put back: %d engine addresses, %d gateways" % (len(was["urls"]), len(was["api2"]) + len(was["api1"])))
        sys.exit(0)
    urls = []
    for page in lam.get_paginator("list_functions").paginate():
        for f in page["Functions"]:
            if f["Handler"].startswith("door_guard.") or f["FunctionName"] in OWN_LOCK:
                continue
            for u in lam.list_function_url_configs(FunctionName=f["FunctionName"])["FunctionUrlConfigs"]:
                if u["AuthType"] == "NONE":
                    urls.append((f["FunctionName"], u["FunctionUrl"].split("//")[1].strip("/")))
    waiting = {"justhodl-equity-prewarm", "justhodl-fx-intelligence", "justhodl-signal-logger", "justhodl-daily-report-v3"}
    urls = [u for u in urls if u[0] not in waiting]
    two = [x for x in a2.get_apis(MaxResults="500")["Items"] if x["ApiId"] not in USED and not x.get("DisableExecuteApiEndpoint")]
    one = [x for x in a1.get_rest_apis(limit=500)["items"] if x["id"] not in USED and not x.get("disableExecuteApiEndpoint")]
    try:
        s3.head_object(Bucket=BUCKET, Key=KEY)
        old = json.loads(s3.get_object(Bucket=BUCKET, Key=KEY)["Body"].read())
    except Exception:  # noqa: BLE001
        old = {"urls": [], "api2": [], "api1": []}
    now = {"urls": [u[0] for u in urls], "api2": [x["ApiId"] for x in two], "api1": [x["id"] for x in one]}
    s3.put_object(Bucket=BUCKET, Key=KEY, Body=json.dumps({k: sorted(set(old[k]) | set(now[k])) for k in now}).encode())
    for fn, host in urls:
        try:
            lam.update_function_url_config(FunctionName=fn, AuthType="AWS_IAM")
        except Exception as e:  # noqa: BLE001
            bad += 1
            say("NOT CLOSED url", fn, type(e).__name__, str(e)[:200])
    for x in two:
        try:
            a2.update_api(ApiId=x["ApiId"], DisableExecuteApiEndpoint=True)
        except Exception as e:  # noqa: BLE001
            bad += 1
            say("NOT CLOSED api2", x["ApiId"], x["ProtocolType"], type(e).__name__, str(e)[:200])
    for x in one:
        try:
            rest(x["id"], True)
        except Exception as e:  # noqa: BLE001
            bad += 1
            say("NOT CLOSED api1", x["id"], type(e).__name__, str(e)[:200])
    time.sleep(20)
    for fn, host in urls:
        st = status(host)
        bad += st != 403
        say("url", fn, "stranger gets", st)
    for x in two:
        st = status("%s.execute-api.%s.amazonaws.com" % (x["ApiId"], R))
        say("api2", x["ApiId"], x["ProtocolType"], "stranger gets", st)
    for x in one:
        stages = [s["stageName"] for s in a1.get_stages(restApiId=x["id"])["item"]]
        say("api1", x["id"], [status("%s.execute-api.%s.amazonaws.com" % (x["id"], R), "/%s/" % s) for s in stages])
    try:
        for s in boto3.client("apprunner", region_name=R).list_services()["ServiceSummaryList"]:
            say("apprunner", s["ServiceName"], s["Status"], status(s["ServiceUrl"]))
    except Exception as e:  # noqa: BLE001
        say("apprunner", type(e).__name__)
    rep.lines.append("```\n" + sealed_report.seal("\n".join(out)) + "```\n")
    rep.log("closed: %d engine addresses nobody asks, %d old gateways; %d to look at" % (len(urls), len(two) + len(one), bad))
sys.exit(1 if bad else 0)
