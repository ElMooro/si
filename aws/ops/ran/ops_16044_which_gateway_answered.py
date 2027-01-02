"""ops 16044 - read-only: for the gateways that answered since Dec 28, what each one is: when it was made and by which stack, its routes, the engine behind it, whether that
engine can read our bucket, the hourly counts and what its own logs say of the callers. Names no address here and prints none; findings sealed."""
from collections import Counter
from datetime import datetime, timedelta, timezone
from pathlib import Path
import json
import re
import sys

import boto3

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "aws/ops/checks"), str(ROOT / "aws/ops")]
import sealed_report  # noqa: E402
from ops_report import report  # noqa: E402

R = "us-east-1"
SINCE, NOW = datetime(2026, 12, 28, tzinfo=timezone.utc), datetime.now(timezone.utc)
out = []


def say(*a):
    out.append(" ".join(str(x) for x in a)[:1500])


def tried(what, f, *a, **k):
    try:
        return f(*a, **k)
    except Exception as e:  # noqa: BLE001
        say("  could not read", what, type(e).__name__, str(e)[:160])


def counts(cw, name, dim, val, period=3600):
    d = cw.get_metric_statistics(Namespace="AWS/ApiGateway", MetricName=name, Dimensions=[{"Name": dim, "Value": val}], StartTime=SINCE, EndTime=NOW, Period=period, Statistics=["Sum"])["Datapoints"]
    return {x["Timestamp"].strftime("%d %H"): int(x["Sum"]) for x in sorted(d, key=lambda x: x["Timestamp"]) if x["Sum"]}


def engine(lam, iam, logs, arn):
    name = arn.split(":function:")[-1].split("/")[0].split(":")[0]
    c = tried("engine", lam.get_function_configuration, FunctionName=name)
    if not c:
        return
    say("  engine", name, "| changed", c["LastModified"], "| starts at", c.get("Handler"), "|", c.get("Runtime"), "| settings' names", sorted((c.get("Environment") or {}).get("Variables", {})))
    t = tried("engine tags", lam.list_tags, Resource=c["FunctionArn"])
    say("  engine tags", (t or {}).get("Tags"))
    role = c["Role"].split("/")[-1]
    say("  role", role)
    for p in (tried("role rules", iam.list_role_policies, RoleName=role) or {}).get("PolicyNames", []):
        d = tried("rule", iam.get_role_policy, RoleName=role, PolicyName=p)
        say("   own rule", p, json.dumps((d or {}).get("PolicyDocument")))
    say("   shared rules", [p["PolicyName"] for p in (tried("role shared rules", iam.list_attached_role_policies, RoleName=role) or {}).get("AttachedPolicies", [])])
    group = (c.get("LoggingConfig") or {}).get("LogGroup") or "/aws/lambda/" + name
    logs_of(logs, group)


def logs_of(logs, group):
    seen, shapes, n, tok = [], Counter(), 0, None
    for _ in range(15):
        k = {"nextToken": tok} if tok else {}
        g = tried("log " + group, logs.filter_log_events, logGroupName=group, startTime=int(SINCE.timestamp() * 1000), limit=1000, **k)
        if not g:
            break
        for e in g["events"]:
            m = e["message"].strip()
            if re.match(r"(START|END|REPORT|INIT_START) ?", m):
                continue
            n += 1
            shapes[re.sub(r"[0-9a-f-]{16,}|\d+", "#", m)[:110]] += 1
            seen.append(m)
        tok = g.get("nextToken")
        if not tok:
            break
    say("  log", group, "lines of its own:", n, "more" if tok else "all")
    for s, c in shapes.most_common(25):
        say("   ", c, "x", s)
    for m in seen[:4] + seen[-8:]:
        say("    line:", m[:420])


def main():
    s = boto3.Session(region_name=R)
    cw, v2, v1, lam, iam, logs, cf = (s.client(x) for x in ("cloudwatch", "apigatewayv2", "apigateway", "lambda", "iam", "logs", "cloudformation"))
    with report("ops_16044_which_gateway_answered") as rep:
        found = 0
        for a in [x for p in v2.get_paginator("get_apis").paginate() for x in p["Items"]]:
            c = counts(cw, "Count", "ApiId", a["ApiId"])
            if not c and a["CreatedDate"] < datetime(2026, 12, 25, tzinfo=timezone.utc):
                continue
            found += 1
            i = a["ApiId"]
            say("\nGATEWAY", i, a["Name"], a["ProtocolType"], "made", a["CreatedDate"], "| default address off:", a.get("DisableExecuteApiEndpoint"), "|", a.get("Description"), "| tags", a.get("Tags"))
            say(" asked by the hour", c)
            say(" 4xx", counts(cw, "4xx", "ApiId", i), "5xx", counts(cw, "5xx", "ApiId", i))
            for st in (tried("stages", v2.get_stages, ApiId=i) or {}).get("Items", []):
                say(" stage", st["StageName"], "log", st.get("AccessLogSettings"), "limits", st.get("DefaultRouteSettings"), "changed", st.get("LastUpdatedDate"))
                g = (st.get("AccessLogSettings") or {}).get("DestinationArn", "").split("log-group:")[-1].replace(":*", "")
                if g:
                    logs_of(logs, g)
            for r in (tried("routes", v2.get_routes, ApiId=i) or {}).get("Items", []):
                say(" route", r["RouteKey"], "asks who:", r.get("AuthorizationType"), r.get("Target"))
            for g in (tried("integrations", v2.get_integrations, ApiId=i) or {}).get("Items", []):
                say(" goes to", g.get("IntegrationType"), str(g.get("IntegrationUri"))[-160:])
                if ":function:" in str(g.get("IntegrationUri")):
                    engine(lam, iam, logs, g["IntegrationUri"].split("/functions/")[-1].replace("/invocations", ""))
        old = [x for p in v1.get_paginator("get_rest_apis").paginate() for x in p["items"]]
        for a in old:
            c = counts(cw, "Count", "ApiName", a["name"])
            if c or a["createdDate"] > datetime(2026, 12, 25, tzinfo=timezone.utc):
                say("\nOLD KIND", a["id"], a["name"], a["createdDate"], c, "4xx", counts(cw, "4XXError", "ApiName", a["name"]))
        for p in (tried("stacks", lambda: list(cf.get_paginator("describe_stacks").paginate())) or []):
            for k in p["Stacks"]:
                if k["CreationTime"] > datetime(2026, 12, 25, tzinfo=timezone.utc):
                    say("stack", k["StackName"], k["CreationTime"], k.get("LastUpdatedTime"), k["StackStatus"], k.get("Description"))
        rep.lines.append("```\n" + sealed_report.seal("\n".join(out)) + "```\n")
        rep.log("done, sealed: %d lines" % len(out))


if __name__ == "__main__":
    main()
