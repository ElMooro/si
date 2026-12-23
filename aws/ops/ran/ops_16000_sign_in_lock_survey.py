"""ops 16000 - read-only survey before the sign-in lock (Khalid, 2026-12-23: "Yes, add a sign-in").

What Cloudflare, the sign-in service and AWS look like today: the Workers plan and its request counts, routes, records,
the owner's account state at the sign-in service (yes/no facts only: no address is printed), every function URL that
answers without a key and how often it is asked, API gateways, public buckets, and whether access logs exist.
Changes nothing. The findings are committed encrypted (checks/sealed_report.py), because this repository is public and the
lock is not on yet: neither the run's log nor the report says in the clear what is open."""
from collections import Counter
from datetime import datetime, timedelta, timezone
from pathlib import Path
import json
import os
import re
import sys
import urllib.error
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "ops" / "checks"))
REGION = "us-east-1"
BUCKET = "justhodl-dashboard-live"
CF = "https://api.cloudflare.com/client/v4"
PROXY = "https://justhodl-data-proxy.raafouis.workers.dev"


def call(url, headers=None, body=None, timeout=40):
    data = json.dumps(body).encode() if body is not None else None
    h = {"User-Agent": "justhodl-ops", "Content-Type": "application/json", **(headers or {})}
    try:
        with urllib.request.urlopen(urllib.request.Request(url, data=data, headers=h), timeout=timeout) as resp:
            return resp.status, json.loads(resp.read() or b"{}")
    except urllib.error.HTTPError as e:
        try:
            return e.code, json.loads(e.read() or b"{}")
        except Exception:
            return e.code, {}
    except Exception as e:
        return 0, {"error": type(e).__name__}


class Kept:
    """Takes the same calls as a report, prints nothing."""
    def __init__(self):
        self.lines = []

    def section(self, text):
        self.lines.append("## " + text)

    def log(self, text):
        self.lines.append(str(text))


def cloudflare(r):
    r.section("Cloudflare")
    tok, acc = os.environ.get("CLOUDFLARE_API_TOKEN", ""), os.environ.get("CLOUDFLARE_ACCOUNT_ID", "")
    if not tok or not acc:
        return r.log("no Cloudflare token in this lane")
    h = {"Authorization": "Bearer " + tok}
    def ask(label, path, pick):
        s, j = call(CF + path, h)
        try:
            r.log("%s: HTTP %s %s" % (label, s, pick(j.get("result")) if s == 200 else [e.get("message") for e in (j.get("errors") or [])][:2]))
        except Exception as e:
            r.log("%s: HTTP %s unreadable (%s)" % (label, s, type(e).__name__))
        return j.get("result") if s == 200 else None
    ask("token", "/user/tokens/verify", lambda x: x.get("status"))
    ask("subscriptions", "/accounts/%s/subscriptions" % acc, lambda x: [(i.get("rate_plan", {}).get("id"), i.get("price"), i.get("frequency")) for i in x or []])
    ask("workers account settings", "/accounts/%s/workers/account-settings" % acc, lambda x: x)
    ask("workers subdomain", "/accounts/%s/workers/subdomain" % acc, lambda x: "set" if x else "none")
    ask("workers", "/accounts/%s/workers/scripts" % acc, lambda x: [(i.get("id"), i.get("usage_model"), str(i.get("modified_on"))[:16]) for i in x or []])
    ask("worker domains", "/accounts/%s/workers/domains" % acc, lambda x: [(i.get("hostname"), i.get("service")) for i in x or []])
    ask("access organization", "/accounts/%s/access/organizations" % acc, lambda x: "exists" if x else "none")
    ask("pages projects", "/accounts/%s/pages/projects" % acc, lambda x: [i.get("name") for i in x or []])
    zones = ask("zone", "/zones?name=justhodl.ai", lambda x: [(z.get("plan", {}).get("name"), z.get("status")) for z in x or []])
    if not zones:
        return
    z = zones[0]["id"]
    ask("routes", "/zones/%s/workers/routes" % z, lambda x: [(i.get("pattern"), i.get("script")) for i in x or []])
    ask("records", "/zones/%s/dns_records?per_page=200" % z, lambda x: [(i.get("type"), i.get("name"), i.get("proxied")) for i in x or []])
    ask("page rules", "/zones/%s/pagerules" % z, lambda x: len(x or []))
    ask("rulesets", "/zones/%s/rulesets" % z, lambda x: [(i.get("name"), i.get("phase")) for i in x or []])
    ask("ssl", "/zones/%s/settings/ssl" % z, lambda x: x.get("value"))
    since = (datetime.now(timezone.utc) - timedelta(days=8)).strftime("%Y-%m-%dT00:00:00Z")
    now = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    q = ('query{viewer{accounts(filter:{accountTag:"%s"}){workersInvocationsAdaptive(limit:5000,filter:{datetime_geq:"%s",datetime_leq:"%s"})'
         '{sum{requests errors subrequests} dimensions{scriptName date}}}}}') % (acc, since, now)
    s, j = call(CF + "/graphql", h, {"query": q})
    rows = (((j.get("data") or {}).get("viewer") or {}).get("accounts") or [{}])[0].get("workersInvocationsAdaptive") if s == 200 else None
    if rows:
        day = Counter()
        for x in rows:
            day[(x["dimensions"]["date"], x["dimensions"]["scriptName"])] += x["sum"]["requests"]
        for k in sorted(day):
            r.log("worker requests %s %s: %d" % (k[0], k[1], day[k]))
    else:
        r.log("worker request counts: HTTP %s %s" % (s, [e.get("message") for e in (j.get("errors") or [])][:2]))
    d0 = (datetime.now(timezone.utc) - timedelta(days=1)).strftime("%Y-%m-%dT%H:%M:%SZ")
    for dims, lim in (("clientRequestHTTPHost edgeResponseStatus", 40), ("userAgent", 45)):
        q = ('query{viewer{zones(filter:{zoneTag:"%s"}){httpRequestsAdaptiveGroups(limit:%d,orderBy:[count_DESC],filter:{datetime_geq:"%s",datetime_leq:"%s"})'
             '{count dimensions{%s}}}}}') % (z, lim, d0, now, dims)
        s, j = call(CF + "/graphql", h, {"query": q})
        rows = (((j.get("data") or {}).get("viewer") or {}).get("zones") or [{}])[0].get("httpRequestsAdaptiveGroups") if s == 200 else None
        if rows is None:
            r.log("site requests by %s: HTTP %s %s" % (dims, s, [e.get("message") for e in (j.get("errors") or [])][:2]))
        for x in rows or []:
            r.log("site 24h %s: %d" % (" | ".join(str(v)[:90] for v in x["dimensions"].values()), x["count"]))


def sign_in(r, ssm):
    r.section("sign-in service")
    s, j = call("https://bdmjenqcyvzouusfcgow.supabase.co/auth/v1/health")
    r.log("sign-in service health HTTP %s" % s)
    tok = ssm.get_parameter(Name="/justhodl/api-admin/token", WithDecryption=True)["Parameter"]["Value"]
    s, j = call(PROXY + "/admin/users", {"X-JH-Service-Token": tok})
    users = j.get("users") or j.get("rows") or []
    s2, b = call(PROXY + "/admin/owner", {"X-JH-Service-Token": tok})
    emails = [e.lower() for e in (b.get("owner_emails") or [])]
    uids = b.get("owner_uids") or []
    r.log("accounts HTTP %s: %d accounts; owner list HTTP %s: %d address(es), %d extra account id(s)" % (s, len(users), s2, len(emails), len(uids)))
    if users:
        r.log("fields told per account: %s" % sorted(users[0].keys()))
    for u in users:
        mine = (u.get("email") or "").lower() in emails or u.get("id") in uids
        r.log("account: owner=%s, by=%s, created %s, last sign-in %s, confirmed %s" % (
            mine, "e-mail" if (u.get("email") or "").lower() in emails else ("id" if mine else "-"),
            str(u.get("created_at"))[:10], str(u.get("last_sign_in_at"))[:16], bool(u.get("email_confirmed_at") or u.get("confirmed_at"))))


def aws(r):
    import boto3
    lam, cw, s3 = (boto3.client(n, region_name=REGION) for n in ("lambda", "cloudwatch", "s3"))
    r.section("function URLs")
    html = "\n".join(p.read_text(errors="replace") for p in list(ROOT.glob("*.html")) + list(ROOT.glob("*.js")) + list(ROOT.glob("*/index.html")))
    names = [f["FunctionName"] for page in lam.get_paginator("list_functions").paginate() for f in page["Functions"]]
    from concurrent.futures import ThreadPoolExecutor
    def urls(n):
        for _ in range(5):
            try:
                return [(n, u["FunctionUrl"], u["AuthType"]) for u in lam.list_function_url_configs(FunctionName=n)["FunctionUrlConfigs"]]
            except Exception as e:
                last = type(e).__name__
                __import__("time").sleep(1)
        return [(n, last, "ERROR")]
    with ThreadPoolExecutor(6) as ex:
        found = [x for xs in ex.map(urls, names) for x in xs]
    r.log("%d functions, %d function URLs: %s" % (len(names), len(found), dict(Counter(x[2] for x in found))))
    end = datetime.now(timezone.utc)
    for n, u, a in sorted(found):
        host = re.sub(r"^https://|/$", "", u)
        try:
            m = cw.get_metric_statistics(Namespace="AWS/Lambda", MetricName="UrlRequestCount", Dimensions=[{"Name": "FunctionName", "Value": n}],
                                         StartTime=end - timedelta(days=14), EndTime=end, Period=14 * 86400, Statistics=["Sum"])
            cnt = int(sum(p["Sum"] for p in m["Datapoints"]))
        except Exception:
            cnt = None
        r.log("url %s: %s, asked %s times in 14 days, in pages %s" % (n, a, cnt, host in html))
    r.section("API gateways")
    try:
        r.log("http: %s" % [(x["Name"], x["ProtocolType"]) for x in boto3.client("apigatewayv2", region_name=REGION).get_apis()["Items"]])
        r.log("rest: %s" % [x["name"] for x in boto3.client("apigateway", region_name=REGION).get_rest_apis(limit=100)["items"]])
    except Exception as e:
        r.log("gateways: %s" % type(e).__name__)
    r.section("buckets")
    for b in s3.list_buckets()["Buckets"]:
        n = b["Name"]
        out = []
        for label, f in (("policy public", lambda: s3.get_bucket_policy_status(Bucket=n)["PolicyStatus"]["IsPublic"]),
                         ("website", lambda: bool(s3.get_bucket_website(Bucket=n))),
                         ("logging", lambda: "LoggingEnabled" in s3.get_bucket_logging(Bucket=n)),
                         ("acl public", lambda: any("AllUsers" in str(g) for g in s3.get_bucket_acl(Bucket=n)["Grants"]))):
            try:
                out.append("%s=%s" % (label, f()))
            except Exception as e:
                code = getattr(e, "response", {}).get("Error", {}).get("Code", type(e).__name__)
                if not str(code).startswith("NoSuch"):
                    out.append("%s:%s" % (label, code))
        r.log("%s: %s" % (n, ", ".join(out)))
    pol = json.loads(s3.get_bucket_policy(Bucket=BUCKET)["Policy"])
    for st in pol["Statement"]:
        res = st.get("Resource")
        r.log("policy %s: %s %s, principal %s, %d resources, condition %s" % (st.get("Sid"), st["Effect"], st.get("Action"), "anyone" if st.get("Principal") in ("*", {"AWS": "*"}) else "named",
                                                                               len(res) if isinstance(res, list) else 1, list((st.get("Condition") or {}).keys())))
        if st["Effect"] == "Allow":
            r.log("  allows: %s" % [x.split(":::")[-1].replace(BUCKET, "") for x in (res if isinstance(res, list) else [res])])
    try:
        r.log("request metrics: %s" % [c["Id"] for c in s3.list_bucket_metrics_configurations(Bucket=BUCKET).get("MetricsConfigurationList", [])])
    except Exception as e:
        r.log("request metrics: %s" % type(e).__name__)
    r.section("what this lane may do")
    sts, iam, ses = boto3.client("sts"), boto3.client("iam"), boto3.client("ses", region_name=REGION)
    arn = sts.get_caller_identity()["Arn"]
    try:
        sim = iam.simulate_principal_policy(PolicySourceArn=arn, ActionNames=["iam:CreateUser", "iam:PutUserPolicy", "iam:CreateAccessKey", "s3:PutBucketPolicy", "lambda:UpdateFunctionUrlConfig",
                                                                            "ses:SendEmail", "s3:PutBucketLogging", "cloudtrail:LookupEvents", "athena:StartQueryExecution"])
        r.log("allowed: %s" % {x["EvalActionName"]: x["EvalDecision"] for x in sim["EvaluationResults"]})
    except Exception as e:
        r.log("simulate: %s" % getattr(e, "response", {}).get("Error", {}).get("Code", type(e).__name__))
    try:
        q = ses.get_send_quota()
        ids = ses.list_identities()["Identities"]
        ver = ses.get_identity_verification_attributes(Identities=ids)["VerificationAttributes"]
        r.log("mail service: quota %s/day; identities %s" % (q["Max24HourSend"], Counter(("address" if "@" in i else i, ver[i]["VerificationStatus"]) for i in ids if i in ver)))
    except Exception as e:
        r.log("mail service: %s" % getattr(e, "response", {}).get("Error", {}).get("Code", type(e).__name__))


def main():
    import boto3
    from ops_report import report, scrub
    from sealed_report import seal
    kept, stopped = Kept(), []
    with report("ops_16000_sign_in_lock_survey") as r:
        r.heading("ops 16000 - survey before the sign-in lock (read-only)")
        for name, f in (("cloudflare", lambda: cloudflare(kept)), ("sign-in", lambda: sign_in(kept, boto3.client("ssm", region_name=REGION))), ("aws", lambda: aws(kept))):
            try:
                f()
            except Exception as e:
                stopped.append(name)
                kept.log("%s part stopped: %s %s" % (name, type(e).__name__, str(e)[:160]))
        r.lines.append("```\n" + seal(scrub("\n".join(kept.lines))) + "```\n")
        r.log("%d lines sealed; nothing changed" % len(kept.lines))
        if stopped:
            r.fail("parts that could not run: %s" % stopped)
            sys.exit(1)
        r.ok("survey done")


if __name__ == "__main__":
    main()
