"""ops 7737 - which functions drove the 2026-12-13 21:41-22:41 UTC Lambda-invocations guard alarm.

Read-only.  The guard alarm justhodl-guard-lambda-invocations-1h went to ALARM at ~22:41 UTC (account Lambda
invocations 20,565 in one hour against a 20,000 line).  That hour overlaps the one-off watchlist fill runs
(ops 7734 / 7736 one id per symdir invoke) and the real-browser recount (ops 7735).  This op reads:
  1. the guard and runaway alarms' state and recent history;
  2. account-wide AWS/Lambda Invocations per hour and per 5 minutes from 18:00 UTC to now;
  3. every function's invocations per hour over the same window, top 25 for the alarm hour;
  4. what schedules or rules target justhodl-symdir (to tell whether the new lanes run on a schedule).
Changes nothing.
"""
from pathlib import Path
import datetime as dt
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))

GUARD = ["justhodl-guard-lambda-invocations-1h", "justhodl-guard-lambda-concurrency",
         "justhodl-guard-lambda-recursion-dropped-account", "justhodl-runaway-concurrency",
         "justhodl-runaway-invocations", "justhodl-runaway-duration", "justhodl-event-breaker-open"]


def main():
    from ops_report import report
    import boto3
    with report("ops_7737_invocation_alarm_check") as r:
        try:
            cw = boto3.client("cloudwatch", region_name="us-east-1")
            lam = boto3.client("lambda", region_name="us-east-1")
            now = dt.datetime.now(dt.timezone.utc).replace(second=0, microsecond=0)
            start = now.replace(hour=18, minute=0) if now.hour >= 18 else (now - dt.timedelta(hours=6))

            r.heading("1. Alarm state")
            for a in cw.describe_alarms(AlarmNames=GUARD).get("MetricAlarms", []):
                r.log(f"{a['AlarmName']}: {a['StateValue']} since {a['StateUpdatedTimestamp'].isoformat()} "
                      f"threshold {a.get('Threshold')} period {a.get('Period')} eval {a.get('EvaluationPeriods')}")
            hist = cw.describe_alarm_history(AlarmName=GUARD[0], HistoryItemType="StateUpdate",
                                             StartDate=now - dt.timedelta(hours=8), EndDate=now,
                                             MaxRecords=20).get("AlarmHistoryItems", [])
            for h in hist:
                r.log(f"  {h['Timestamp'].isoformat()} {h.get('HistorySummary')}")

            r.heading("2. Account-wide invocations")
            def acct(period):
                d = cw.get_metric_data(MetricDataQueries=[{"Id": "a", "MetricStat": {"Metric": {
                    "Namespace": "AWS/Lambda", "MetricName": "Invocations"}, "Period": period, "Stat": "Sum"}}],
                    StartTime=start, EndTime=now)["MetricDataResults"][0]
                return sorted(zip(d["Timestamps"], d["Values"]))
            for t, v in acct(3600):
                r.log(f"hour {t.isoformat()}: {int(v)}")
            five = acct(300)
            for i in range(len(five)):
                win = [v for t, v in five if five[i][0] - dt.timedelta(minutes=55) <= t <= five[i][0]]
                r.log(f"5m {five[i][0].strftime('%H:%M')}: {int(five[i][1])}  rolling60={int(sum(win))}")
            last60 = sum(v for t, v in five if t >= now - dt.timedelta(minutes=60))
            r.kv(rolling_last_60m=int(last60))

            r.heading("3. Per-function invocations")
            fns = []
            for p in lam.get_paginator("list_functions").paginate():
                fns += [f["FunctionName"] for f in p["Functions"]]
            per = {}
            for i in range(0, len(fns), 400):
                chunk = fns[i:i + 400]
                q = [{"Id": f"f{j}", "Label": n, "MetricStat": {"Metric": {"Namespace": "AWS/Lambda",
                      "MetricName": "Invocations", "Dimensions": [{"Name": "FunctionName", "Value": n}]},
                      "Period": 300, "Stat": "Sum"}} for j, n in enumerate(chunk)]
                tok = None
                while True:
                    kw = dict(MetricDataQueries=q, StartTime=start, EndTime=now)
                    if tok:
                        kw["NextToken"] = tok
                    d = cw.get_metric_data(**kw)
                    for res in d["MetricDataResults"]:
                        per.setdefault(res["Label"], []).extend(zip(res["Timestamps"], res["Values"]))
                    tok = d.get("NextToken")
                    if not tok:
                        break
            a0 = now.replace(hour=21, minute=40)
            a1 = a0 + dt.timedelta(hours=1)
            def window(s, e):
                return sorted(((n, int(sum(v for t, v in pts if s <= t < e))) for n, pts in per.items()),
                              key=lambda x: -x[1])
            alarm_hour = window(a0, a1)
            r.log(f"functions with data: {len(per)}; alarm hour total {sum(v for _, v in alarm_hour)}")
            for n, v in alarm_hour[:25]:
                r.log(f"  21:40-22:40 {n}: {v}")
            for n, v in window(start, start + dt.timedelta(hours=1))[:10]:
                r.log(f"  baseline first hour {n}: {v}")
            for n, v in window(now - dt.timedelta(minutes=60), now)[:15]:
                r.log(f"  last 60m {n}: {v}")
            sym = sorted(per.get("justhodl-symdir", []))
            r.log("symdir 5m: " + ", ".join(f"{t.strftime('%H:%M')}={int(v)}" for t, v in sym))

            r.heading("4. What triggers justhodl-symdir")
            ev = boto3.client("events", region_name="us-east-1")
            arn = lam.get_function(FunctionName="justhodl-symdir")["Configuration"]["FunctionArn"]
            for rn in ev.list_rule_names_by_target(TargetArn=arn).get("RuleNames", []):
                rd = ev.describe_rule(Name=rn)
                r.log(f"rule {rn}: {rd.get('ScheduleExpression') or 'event pattern'} {rd.get('State')}")
            sch = boto3.client("scheduler", region_name="us-east-1")
            for p in sch.get_paginator("list_schedules").paginate():
                for s in p["Schedules"]:
                    if "symdir" in s["Name"] or s.get("Target", {}).get("Arn", "").endswith("justhodl-symdir"):
                        r.log(f"schedule {s['Name']}: {s.get('State')}")
            try:
                for m in lam.list_event_source_mappings(FunctionName="justhodl-symdir")["EventSourceMappings"]:
                    r.log(f"event source {m.get('EventSourceArn')}: {m.get('State')}")
            except Exception as e:  # noqa: BLE001
                r.warn(f"event source list: {e}")
            r.ok("read only, nothing changed")
        except Exception as e:  # noqa: BLE001
            r.fail(f"{type(e).__name__}: {e}")
            sys.exit(1)
    sys.exit(0)


if __name__ == "__main__":
    main()
