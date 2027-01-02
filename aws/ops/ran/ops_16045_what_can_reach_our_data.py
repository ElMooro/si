"""ops 16045 - read-only: for every gateway and every engine with an address of its own, can it reach JustHodl's data or keys (aws/ops/checks/reach.py)? Also which of our
buckets lets a role of another project in, and the hourly counts of the gateways that can't reach anything of ours. Names no address here; findings sealed."""
from datetime import datetime, timezone
from pathlib import Path
import json
import sys

import boto3

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "aws/ops/checks"), str(ROOT / "aws/ops")]
import sealed_report  # noqa: E402
from ops_report import report  # noqa: E402
from reach import OURS, Reach  # noqa: E402

out = []


def say(*a):
    out.append(" ".join(str(x) for x in a)[:3000])


def main():
    s = boto3.Session(region_name="us-east-1")
    r, lam, cw, s3, v2 = Reach(s), *(s.client(x) for x in ("lambda", "cloudwatch", "s3", "apigatewayv2"))
    with report("ops_16045_what_can_reach_our_data") as rep:
        apart = []
        for a in [x for p in v2.get_paginator("get_apis").paginate() for x in p["Items"]]:
            why = r.gateway(a["ApiId"])
            say("gateway", a["ApiId"], a["Name"], a["CreatedDate"].date(), "APART" if not why else "counts: " + why)
            if not why:
                apart.append(a["ApiId"])
        roles = set()
        for f in [x for p in lam.get_paginator("list_functions").paginate() for x in p["Functions"]]:
            n = f["FunctionName"]
            if OURS.search(n):
                continue
            try:
                lam.get_function_url_config(FunctionName=n)
                url = True
            except lam.exceptions.ResourceNotFoundException:
                url = False
            why = r.engine(n)
            if url or not why or "no project" not in why:
                say("engine", n, "own address" if url else "no address", f.get("Handler"), "APART" if not why else "counts: " + why, "| settings", sorted((f.get("Environment") or {}).get("Variables", {})) if "no project" not in why else "")
            if "no project" not in why:
                roles.add(f["Role"].split("/")[-1])
        say("roles of other projects", sorted(roles))
        for b in s3.list_buckets()["Buckets"]:
            try:
                p = s3.get_bucket_policy(Bucket=b["Name"])["Policy"]
            except Exception as e:  # noqa: BLE001
                p = "" if "NoSuchBucketPolicy" in str(e) else "?" + type(e).__name__
            if p.startswith("?") or any(x in p for x in roles):
                say("bucket", b["Name"], "policy", p[:200] if p.startswith("?") else "names " + str([x for x in roles if x in p]))
        for i in apart:
            for m in ("Count", "4xx", "5xx"):
                d = cw.get_metric_statistics(Namespace="AWS/ApiGateway", MetricName=m, Dimensions=[{"Name": "ApiId", "Value": i}], StartTime=datetime(2026, 12, 25, tzinfo=timezone.utc), EndTime=datetime.now(timezone.utc), Period=3600, Statistics=["Sum"])["Datapoints"]
                say("count", json.dumps([i, m, {x["Timestamp"].strftime("%m-%d %H"): int(x["Sum"]) for x in sorted(d, key=lambda x: x["Timestamp"]) if x["Sum"]}]))
        rep.lines.append("```\n" + sealed_report.seal("\n".join(out)) + "```\n")
        rep.log("done, sealed: %d lines, %d gateways can't reach anything of ours" % (len(out), len(apart)))


if __name__ == "__main__":
    main()
