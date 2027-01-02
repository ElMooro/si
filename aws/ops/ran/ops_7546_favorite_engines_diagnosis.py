#!/usr/bin/env python3
"""ops 7546 - read only: why engines behind his favourite pages are idle, erring or not writing their page feed.

Follows ops 7542 (audit of the 158 favourite pages). Per engine: its schedule rules (name, expression, state, target),
reserved concurrency, daily invocations and errors over 21 days, the last time it ran, and the last error lines in its
logs over 7 days (no event bodies, no secrets).  Writes only this report.
"""
from datetime import datetime, timedelta, timezone
from pathlib import Path
import json
import re
import sys

import boto3

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7546_favorite_engines_diagnosis"
ENGINES = """justhodl-ofr-stfm justhodl-treasury-noise justhodl-forward-returns justhodl-edge-discovery justhodl-whales
justhodl-playbook-engine justhodl-fundamental-census justhodl-bagger-engine justhodl-hiring-velocity
justhodl-inventory-drawdown justhodl-tv-notes-ingest justhodl-estimate-revisions justhodl-sector-rotation
justhodl-sector-tilt justhodl-credit-before-equity justhodl-market-extremes justhodl-capital-flow
justhodl-political-stocks justhodl-liquidity-inflection bls-labor-agent justhodl-momentum-scanner""".split()
SECRET = re.compile(r"(api[_-]?key|token|secret|password|apikey)=?[^\s&\"']*", re.I)


def main():
    from ops_report import report
    lam = boto3.client("lambda", region_name="us-east-1")
    ev = boto3.client("events", region_name="us-east-1")
    cw = boto3.client("cloudwatch", region_name="us-east-1")
    logs = boto3.client("logs", region_name="us-east-1")
    now = datetime.now(timezone.utc)
    with report(NAME) as r:
        r.heading("ops 7546 - engines behind his favourites: schedules, runs, last errors (read only)")
        for fn in ENGINES:
            r.section(fn)
            try:
                c = lam.get_function(FunctionName=fn)["Configuration"]
                r.log("modified %s, timeout %s, memory %s" % (c.get("LastModified"), c.get("Timeout"), c.get("MemorySize")))
                arn = c["FunctionArn"]
            except Exception as e:  # noqa: BLE001
                r.log("no function: %s" % str(e)[:120])
                continue
            try:
                rc = lam.get_function_concurrency(FunctionName=fn).get("ReservedConcurrentExecutions")
                r.log("reserved concurrency %s" % rc)
            except Exception as e:  # noqa: BLE001
                r.log("concurrency: %s" % str(e)[:100])
            try:
                names = ev.list_rule_names_by_target(TargetArn=arn).get("RuleNames", [])
                if not names:
                    r.log("NO SCHEDULE RULE targets it")
                for n in names:
                    d = ev.describe_rule(Name=n)
                    r.log("rule %s %s %s" % (n, d.get("ScheduleExpression") or d.get("EventPattern", "")[:120], d.get("State")))
            except Exception as e:  # noqa: BLE001
                r.log("rules: %s" % str(e)[:100])
            try:
                q = []
                for m in ("Invocations", "Errors"):
                    q.append({"Id": m.lower(), "MetricStat": {"Metric": {"Namespace": "AWS/Lambda", "MetricName": m,
                              "Dimensions": [{"Name": "FunctionName", "Value": fn}]}, "Period": 86400, "Stat": "Sum"}})
                res = cw.get_metric_data(MetricDataQueries=q, StartTime=now - timedelta(days=21), EndTime=now)
                for s in res["MetricDataResults"]:
                    pts = sorted(zip(s["Timestamps"], s["Values"]))
                    r.log("%s by day: %s" % (s["Id"], " ".join("%s:%d" % (t.strftime("%m-%d"), v) for t, v in pts if v)))
            except Exception as e:  # noqa: BLE001
                r.log("metrics: %s" % str(e)[:100])
            try:
                grp = "/aws/lambda/" + fn
                st = logs.describe_log_streams(logGroupName=grp, orderBy="LastEventTime", descending=True, limit=1).get("logStreams", [])
                if st:
                    r.log("last log event %s" % datetime.fromtimestamp(st[0].get("lastEventTimestamp", 0) / 1000, timezone.utc).isoformat())
                ev_ = logs.filter_log_events(logGroupName=grp, startTime=int((now - timedelta(days=7)).timestamp() * 1000),
                                             filterPattern='?ERROR ?Error ?Traceback ?Exception ?"Task timed out" ?refused ?FAIL', limit=200).get("events", [])
                seen = []
                for e in ev_[-60:]:
                    line = SECRET.sub("[hidden]", e["message"].strip())[:260]
                    if line and line not in seen:
                        seen.append(line)
                for line in seen[-12:]:
                    r.log("  " + line)
            except Exception as e:  # noqa: BLE001
                r.log("logs: %s" % str(e)[:100])
        r.kv(status="GREEN")


if __name__ == "__main__":
    main()
