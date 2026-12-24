#!/usr/bin/env python3
"""ops 17001 - read only: how often every engine ran, failed and how long it took in 14 days, and what starts it, so engines that
do the same job can be told apart before anything is merged (Khalid 2026-12-24 01:36 UTC: "we should consolidate the system")."""
from datetime import datetime, timedelta, timezone
from pathlib import Path
import base64
import gzip
import json
import sys

import boto3

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
NAME = "ops_17001_engine_use_survey"


def main():
    from ops_report import report
    with report(NAME) as r:
        lam, cw, ev, sch = (boto3.client(x, region_name="us-east-1") for x in ("lambda", "cloudwatch", "events", "scheduler"))
        fns = {}
        for page in lam.get_paginator("list_functions").paginate():
            for f in page["Functions"]:
                fns[f["FunctionName"]] = {"mem": f["MemorySize"], "to": f["Timeout"], "mod": f["LastModified"][:10], "by": []}
        end = datetime.now(timezone.utc).replace(minute=0, second=0, microsecond=0)
        names = sorted(fns)
        for i in range(0, len(names), 160):
            q = []
            for j, n in enumerate(names[i:i + 160]):
                for m, k in (("Invocations", "i"), ("Errors", "e"), ("Duration", "d")):
                    q.append({"Id": "%s%d" % (k, i + j), "MetricStat": {"Metric": {"Namespace": "AWS/Lambda", "MetricName": m, "Dimensions": [{"Name": "FunctionName", "Value": n}]}, "Period": 14 * 86400, "Stat": "Sum"}})
            tok = {}
            while True:
                a = cw.get_metric_data(MetricDataQueries=q, StartTime=end - timedelta(days=14), EndTime=end, **tok)
                for x in a["MetricDataResults"]:
                    f = fns[names[int(x["Id"][1:])]]
                    f[x["Id"][0]] = round(f.get(x["Id"][0], 0) + sum(x["Values"]))
                if not a.get("NextToken"):
                    break
                tok = {"NextToken": a["NextToken"]}
        n = 0
        for page in ev.get_paginator("list_rules").paginate():
            for rule in page["Rules"]:
                if not rule.get("ScheduleExpression"):
                    continue
                for t in ev.list_targets_by_rule(Rule=rule["Name"])["Targets"]:
                    f = fns.get(t["Arn"].split(":function:")[-1].split(":")[0])
                    if f:
                        n += 1
                        f["by"].append(["rule", rule["Name"], rule["State"][:3], rule["ScheduleExpression"]])
        for page in sch.get_paginator("list_schedules").paginate():
            for s in page["Schedules"]:
                f = fns.get(str(s.get("Target", {}).get("Arn", "")).split(":function:")[-1].split(":")[0])
                if f:
                    n += 1
                    f["by"].append(["sched", s["Name"], s["State"][:3]])
        r.kv(functions=len(fns), starters=n, never_ran=sum(not f.get("i") for f in fns.values()))
        b = base64.b64encode(gzip.compress(json.dumps(fns, separators=(",", ":")).encode())).decode()
        r.lines.append("<!-- DATA")
        r.lines += [b[i:i + 3000] for i in range(0, len(b), 3000)]
        r.lines.append("DATA-END -->")


if __name__ == "__main__":
    main()
