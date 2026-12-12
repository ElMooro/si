#!/usr/bin/env python3
"""ops 7571 - read only: how often every engine behind his favourite pages ran in the last 7 days, and what
schedules it.

Khalid's standing rule: every engine runs at least once every 24 hours. Khalid, 2026-12-12: "On my favorites: Improve
what needs to be improved ...". Engines come from the ops 7542 audit (aws/ops/reports/latest/
ops_7542_favorites_engine_audit.json). For each: EventBridge rules (enabled/disabled, expression), EventBridge
Scheduler schedules, Lambda invocations and errors per UTC day (CloudWatch), retired flag
(config/retired-engines.json). Writes only this report and its JSON twin.
"""
from pathlib import Path
from datetime import datetime, timedelta, timezone
import json
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7571_favorite_engines_cadence"


def main():
    import boto3
    from ops_report import report
    audit = json.loads((ROOT / "aws/ops/reports/latest/ops_7542_favorites_engine_audit.json").read_text())
    retired = (ROOT / "config/retired-engines.json").read_text()
    engines = sorted(e for e in audit["engines"] if e)
    lam = boto3.client("lambda", region_name="us-east-1")
    ev = boto3.client("events", region_name="us-east-1")
    sch = boto3.client("scheduler", region_name="us-east-1")
    cw = boto3.client("cloudwatch", region_name="us-east-1")
    out = {"engines": {}}
    with report(NAME) as r:
        r.heading("ops 7571 - favourite engines: runs per day and schedules")
        # Scheduler schedules by target function name
        by_fn = {}
        for page in sch.get_paginator("list_schedules").paginate():
            for s in page["Schedules"]:
                arn = (s.get("Target") or {}).get("Arn", "")
                if ":function:" in arn:
                    try:
                        d = sch.get_schedule(Name=s["Name"], GroupName=s.get("GroupName", "default"))
                        by_fn.setdefault(arn.split(":function:")[1].split(":")[0], []).append(
                            "%s %s %s" % (s["Name"], d.get("ScheduleExpression"), d.get("State")))
                    except Exception as e:  # noqa: BLE001
                        by_fn.setdefault(arn.split(":function:")[1].split(":")[0], []).append("%s ? %s" % (s["Name"], e))
        end = datetime.now(timezone.utc).replace(hour=0, minute=0, second=0, microsecond=0) + timedelta(days=1)
        start = end - timedelta(days=8)
        # CloudWatch in batches of 250 queries (2 per engine)
        stats = {}
        for i in range(0, len(engines), 100):
            chunk = engines[i:i + 100]
            q = []
            for j, e in enumerate(chunk):
                for m in ("Invocations", "Errors"):
                    q.append({"Id": "%s%d" % (m[0].lower(), j), "MetricStat": {"Metric": {"Namespace": "AWS/Lambda", "MetricName": m,
                              "Dimensions": [{"Name": "FunctionName", "Value": e}]}, "Period": 86400, "Stat": "Sum"}})
            res = cw.get_metric_data(MetricDataQueries=q, StartTime=start, EndTime=end)
            for mr in res["MetricDataResults"]:
                j = int(mr["Id"][1:]); e = chunk[j]
                stats.setdefault(e, {})[mr["Id"][0]] = {t.strftime("%m-%d"): int(v) for t, v in zip(mr["Timestamps"], mr["Values"])}
        ACCT = boto3.client("sts").get_caller_identity()["Account"]
        days = [(start + timedelta(days=k)).strftime("%m-%d") for k in range(1, 8)]
        gaps = []
        for e in engines:
            rec = {"retired": ('"%s"' % e) in retired, "rules": [], "schedules": by_fn.get(e, [])}
            try:
                for name in ev.list_rule_names_by_target(TargetArn="arn:aws:lambda:us-east-1:%s:function:%s" % (
                        ACCT, e)).get("RuleNames", []):
                    d = ev.describe_rule(Name=name)
                    rec["rules"].append("%s %s %s" % (name, d.get("ScheduleExpression") or "event", d.get("State")))
            except Exception as ex:  # noqa: BLE001
                rec["rules"].append("? %s" % str(ex)[:80])
            inv = (stats.get(e) or {}).get("i", {}); err = (stats.get(e) or {}).get("e", {})
            rec["runs"] = [inv.get(d, 0) for d in days]
            rec["errors"] = [err.get(d, 0) for d in days]
            rec["days_without_run"] = sum(1 for x in rec["runs"] if not x)
            out["engines"][e] = rec
            if rec["days_without_run"] and not rec["retired"]:
                gaps.append(e)
        r.section("Not retired, missed at least one day of the last 7 (%s)" % ", ".join(days))
        for e in sorted(gaps, key=lambda e: -out["engines"][e]["days_without_run"]):
            x = out["engines"][e]
            r.log("%s: runs %s errors %s | rules %s | scheduler %s" % (e, x["runs"], x["errors"], x["rules"], x["schedules"]))
        r.section("Erroring on a day (not retired)")
        for e, x in out["engines"].items():
            if any(x["errors"]) and not x["retired"]:
                r.log("%s: runs %s errors %s" % (e, x["runs"], x["errors"]))
        r.kv(engines=len(engines), missed_a_day=len(gaps), retired=sum(1 for x in out["engines"].values() if x["retired"]))
        r.ok("read")
        (ROOT / "aws" / "ops" / "reports" / "latest" / (NAME + ".json")).write_text(json.dumps(out, indent=1))


if __name__ == "__main__":
    main()
