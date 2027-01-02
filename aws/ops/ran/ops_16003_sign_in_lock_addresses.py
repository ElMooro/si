"""ops 16003 - read-only: which alert topic reaches only the owner, and what each engine address belongs to.

For the sign-in lock (Khalid, 2026-12-23: "Yes, add a sign-in"). Nothing is changed. Findings are committed encrypted
(checks/sealed_report.py): addresses of people are counted, never written."""
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import json
import re
import sys
import traceback

ROOT = Path(__file__).resolve().parents[3]
for p in ("aws/ops", "aws/ops/checks"):
    sys.path.insert(0, str(ROOT / p))
from ops_report import report  # noqa: E402
import boto3  # noqa: E402
from botocore.config import Config  # noqa: E402

R = "us-east-1"
CFG = Config(max_pool_connections=30, retries={"max_attempts": 10, "mode": "adaptive"}, read_timeout=60)
out = []


def say(*a):
    out.append(" ".join(str(x) for x in a))


def topics():
    owners = {x.strip().lower() for x in re.search(r'OWNER_EMAILS\s*=\s*"([^"]+)"', (ROOT / "cloudflare/workers/justhodl-data-proxy/wrangler.toml").read_text()).group(1).split(",")}
    sns = boto3.client("sns", region_name=R, config=CFG)
    by = {}
    for page in sns.get_paginator("list_subscriptions").paginate():
        for s in page["Subscriptions"]:
            who = "owner" if s["Endpoint"].lower() in owners else ("other" if s["Protocol"].startswith("email") else s["Endpoint"][-40:] if s["Protocol"] == "lambda" else "")
            by.setdefault(s["TopicArn"].split(":")[-1], Counter())[(s["Protocol"], who, s["SubscriptionArn"] if ":" not in s["SubscriptionArn"] else "confirmed")] += 1
    for t in sns.get_paginator("list_topics").paginate().build_full_result()["Topics"]:
        n = t["TopicArn"].split(":")[-1]
        say("topic", n, dict(by.get(n, {})))


def addresses():
    lam = boto3.client("lambda", region_name=R, config=CFG)
    fns = [f for page in lam.get_paginator("list_functions").paginate() for f in page["Functions"]]

    def one(f):
        try:
            u = lam.get_function_url_config(FunctionName=f["FunctionName"])
        except lam.exceptions.ResourceNotFoundException:
            return None
        return "url %s %s %s handler=%s role=%s runtime=%s cors=%s" % (f["FunctionName"], u["FunctionUrl"].split("//")[1].split(".")[0], u["AuthType"], f["Handler"], f["Role"].split("/")[-1], f.get("Runtime"), json.dumps(u.get("Cors") or {})[:160])
    with ThreadPoolExecutor(16) as ex:
        for x in ex.map(one, fns):
            if x:
                say(x)
    v2 = boto3.client("apigatewayv2", region_name=R, config=CFG)
    v1 = boto3.client("apigateway", region_name=R, config=CFG)
    for a in v2.get_apis(MaxResults="200")["Items"]:
        try:
            say("api2", a["ApiId"], a["ProtocolType"], a["Name"], [i.get("IntegrationUri", "")[-60:] for i in v2.get_integrations(ApiId=a["ApiId"])["Items"]][:4], "routes", [(r["RouteKey"], r.get("AuthorizationType")) for r in v2.get_routes(ApiId=a["ApiId"])["Items"]][:6])
        except Exception as e:
            say("api2", a["ApiId"], a["Name"], type(e).__name__)
    for a in v1.get_rest_apis(limit=200)["items"]:
        try:
            res = v1.get_resources(restApiId=a["id"], embed=["methods"], limit=200)["items"]
            say("api1", a["id"], a["name"], "stages", [s["stageName"] for s in v1.get_stages(restApiId=a["id"])["item"]], [(x["path"], m, d.get("authorizationType"), d.get("apiKeyRequired"), (d.get("methodIntegration") or {}).get("uri", "")[-70:]) for x in res for m, d in (x.get("resourceMethods") or {}).items() if m != "OPTIONS"][:5])
        except Exception as e:
            say("api1", a["id"], a["name"], type(e).__name__)


def traffic():
    from datetime import datetime, timedelta, timezone
    cw = boto3.client("cloudwatch", region_name=R, config=CFG)
    now = datetime.now(timezone.utc)
    for dim in ("ApiId", "ApiName"):
        ms = [m for page in cw.get_paginator("list_metrics").paginate(Namespace="AWS/ApiGateway", MetricName="Count") for m in page["Metrics"] if [d["Name"] for d in m["Dimensions"]] == [dim]]
        for m in ms:
            pts = cw.get_metric_statistics(Namespace="AWS/ApiGateway", MetricName="Count", Dimensions=m["Dimensions"], StartTime=now - timedelta(days=14), EndTime=now, Period=86400 * 14, Statistics=["Sum"])["Datapoints"]
            if pts:
                say("api asked", m["Dimensions"][0]["Value"], round(pts[0]["Sum"]))


def main():
    import sealed_report
    bad = 0
    with report("ops_16003_sign_in_lock_addresses") as rep:
        rep.heading("16003 - topics and engine addresses (read-only)")
        for f in (topics, addresses, traffic):
            try:
                f()
            except Exception:
                bad += 1
                say(f.__name__, "stopped", traceback.format_exc()[-700:])
        rep.lines.append("```\n" + sealed_report.seal("\n".join(out)) + "```\n")
        rep.log("read, findings sealed, nothing changed")
    if bad:
        sys.exit(1)


if __name__ == "__main__":
    main()
