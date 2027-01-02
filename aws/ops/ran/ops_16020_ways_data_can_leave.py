"""ops 16020 - every address of this account that answers the web, and who asked it lately (read-only, findings sealed): engine
addresses, API gateways, buckets, CDN, and how many times each was asked in 14 days."""
from datetime import datetime, timedelta, timezone
from pathlib import Path
import http.client
import json
import sys
import traceback
from urllib.parse import urlsplit

import boto3

HERE = Path(__file__).resolve()
for p in (HERE.parents[1], HERE.parents[1] / "checks"):
    sys.path.insert(0, str(p))
from ops_report import report  # noqa: E402
import sealed_report  # noqa: E402

out, R = [], "us-east-1"
END = datetime.now(timezone.utc)


def say(*a):
    out.append(" ".join(str(x) for x in a))


def ask(url, headers=None):
    u = urlsplit(url)
    c = http.client.HTTPSConnection(u.netloc, timeout=20)
    try:
        c.request("GET", (u.path or "/") + ("?" + u.query if u.query else ""), headers={"User-Agent": "Mozilla/5.0", **(headers or {})})
        r = c.getresponse()
        return r.status, len(r.read())
    except Exception as e:  # noqa: BLE001
        return type(e).__name__, 0
    finally:
        c.close()


def sums(queries):
    """[(id, namespace, metric, dims)] -> {id: 14-day sum}"""
    cw, got = boto3.client("cloudwatch", region_name=R), {}
    for i in range(0, len(queries), 400):
        part = queries[i:i + 400]
        ids = {"q%d" % n: q[0] for n, q in enumerate(part)}
        page = cw.get_metric_data(StartTime=END - timedelta(days=14), EndTime=END, MetricDataQueries=[
            {"Id": "q%d" % n, "MetricStat": {"Metric": {"Namespace": q[1], "MetricName": q[2], "Dimensions": [{"Name": k, "Value": v} for k, v in q[3].items()]}, "Period": 86400 * 14, "Stat": "Sum"}} for n, q in enumerate(part)])
        for m in page["MetricDataResults"]:
            got[ids[m["Id"]]] = got.get(ids[m["Id"]], 0) + int(sum(m["Values"]))
    return got


def tried(name, f):
    try:
        f()
    except Exception as e:  # noqa: BLE001
        say("NOT READ", name, type(e).__name__, str(getattr(e, "response", {}).get("Error", {}).get("Code", "")) or traceback.format_exc()[-300:])


def engines():
    lam, urls = boto3.client("lambda", region_name=R), []
    for page in lam.get_paginator("list_functions").paginate():
        for f in page["Functions"]:
            for u in lam.list_function_url_configs(FunctionName=f["FunctionName"])["FunctionUrlConfigs"]:
                urls.append((f["FunctionName"], u["FunctionUrl"].split("//")[1].split(".")[0], u["AuthType"], f["Handler"]))
    asked = sums([(n, "AWS/Lambda", "UrlRequestCount", {"FunctionName": n}) for n, *_ in urls])
    for n, i, a, h in sorted(urls):
        say("url", n, i, a, h, asked.get(n, 0))


def gateways():
    a2, a1 = boto3.client("apigatewayv2", region_name=R), boto3.client("apigateway", region_name=R)
    l2 = a2.get_apis(MaxResults="500")["Items"]
    l1 = a1.get_rest_apis(limit=500)["items"]
    asked = sums([(x["ApiId"], "AWS/ApiGateway", "Count", {"ApiId": x["ApiId"]}) for x in l2] + [(x["id"], "AWS/ApiGateway", "Count", {"ApiName": x["name"]}) for x in l1])
    for x in l2:
        st = [s["StageName"] for s in a2.get_stages(ApiId=x["ApiId"])["Items"]]
        say("api2", x["ApiId"], x["ProtocolType"], x["Name"], "closed" if x.get("DisableExecuteApiEndpoint") else "open", st, asked.get(x["ApiId"], 0))
    for x in l1:
        say("api1", x["id"], x["name"], "closed" if x.get("disableExecuteApiEndpoint") else "open", [s["stageName"] for s in a1.get_stages(restApiId=x["id"])["item"]], asked.get(x["id"], 0))
    say("custom domains", [d["DomainName"] for d in a2.get_domain_names().get("Items", [])])


def buckets():
    s3 = boto3.client("s3", region_name=R)
    for b in s3.list_buckets()["Buckets"]:
        n, row = b["Name"], {}
        for what, f, pick in (("policy", s3.get_bucket_policy_status, lambda r: r["PolicyStatus"]["IsPublic"]), ("website", s3.get_bucket_website, lambda r: True), ("block", s3.get_public_access_block, lambda r: "".join("1" if v else "0" for v in r["PublicAccessBlockConfiguration"].values())),
                              ("acl", s3.get_bucket_acl, lambda r: any("AllUsers" in g["Grantee"].get("URI", "") or "AuthenticatedUsers" in g["Grantee"].get("URI", "") for g in r["Grants"])), ("owner", s3.get_bucket_ownership_controls, lambda r: r["OwnershipControls"]["Rules"][0]["ObjectOwnership"])):
            try:
                row[what] = pick(f(Bucket=n))
            except Exception as e:  # noqa: BLE001
                row[what] = "-" if "NoSuch" in str(e) or "NotFound" in str(e) else type(e).__name__
        first = ""
        if row["policy"] is True or row["acl"] is True:
            try:
                page = s3.list_objects_v2(Bucket=n, MaxKeys=1000)
                keys = page.get("Contents", [])
                row["objects"] = str(len(keys)) + ("+" if page.get("IsTruncated") else "")
                row["newest"] = str(max((k["LastModified"] for k in keys), default=""))[:10]
                row["list"] = ask("https://%s.s3.amazonaws.com/?list-type=2&max-keys=1" % n)[0]
                if keys:
                    from urllib.parse import quote
                    first = ask("https://%s.s3.amazonaws.com/%s" % (n, quote(keys[0]["Key"])))
                p = json.loads(s3.get_bucket_policy(Bucket=n)["Policy"]) if row["policy"] is True else {}
                row["statements"] = [(s.get("Sid"), s["Effect"], s.get("Principal"), s.get("Action"), s.get("Resource"), s.get("Condition")) for s in p.get("Statement", [])]
            except Exception as e:  # noqa: BLE001
                row["look"] = type(e).__name__
        say("bucket", n, row, first)


def others():
    for name, call in (("cloudfront", lambda: [(d["Id"], d["Enabled"], [o["DomainName"] for o in d["Origins"]["Items"]]) for d in boto3.client("cloudfront").list_distributions().get("DistributionList", {}).get("Items", [])]),
                       ("appsync", lambda: [a["name"] for a in boto3.client("appsync", region_name=R).list_graphql_apis()["graphqlApis"]]),
                       ("amplify", lambda: [a["name"] for a in boto3.client("amplify", region_name=R).list_apps()["apps"]]),
                       ("load balancers", lambda: [a["DNSName"] for a in boto3.client("elbv2", region_name=R).describe_load_balancers()["LoadBalancers"]]),
                       ("instances", lambda: [(i["InstanceId"], i["State"]["Name"], bool(i.get("PublicIpAddress"))) for r in boto3.client("ec2", region_name=R).describe_instances()["Reservations"] for i in r["Instances"]]),
                       ("apprunner", lambda: [a["ServiceName"] for a in boto3.client("apprunner", region_name=R).list_services()["ServiceSummaryList"]]),
                       ("opensearch", lambda: [a["DomainName"] for a in boto3.client("opensearch", region_name=R).list_domain_names()["DomainNames"]]),
                       ("identity pools", lambda: [a["IdentityPoolName"] for a in boto3.client("cognito-identity", region_name=R).list_identity_pools(MaxResults=20)["IdentityPools"]])):
        tried(name, lambda: say(name, call()))
    for u in ("https://justhodl-nq-proxy.raafouis.workers.dev/", "https://justhodl-yahoo-proxy.raafouis.workers.dev/quote/SPY", "https://justhodl-yahoo-proxy.raafouis.workers.dev/chart/SPY", "https://justhodl-door.raafouis.workers.dev/", "https://justhodl-second-address.raafouis.workers.dev/"):
        say("worker", u, ask(u), "from our page", ask(u, {"Origin": "https://justhodl.ai", "Referer": "https://justhodl.ai/"}))


with report("ops_16020_ways_data_can_leave") as rep:
    rep.heading("16020 - every address that answers the web")
    for name, f in (("engines", engines), ("gateways", gateways), ("buckets", buckets), ("others", others)):
        tried(name, f)
    rep.lines.append("```\n" + sealed_report.seal("\n".join(out)) + "```\n")
    rep.log("read only, findings sealed")
