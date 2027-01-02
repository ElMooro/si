"""ops 18407 (read only) - failing-engines task, Dec 26: why justhodl-ka-metrics shows no run after Dec 25 10:01 UTC,
and what symdir's failed runs were. Reads the function's reserved concurrency, its schedules, and CloudWatch
Invocations / Errors / Throttles / DeadLetterErrors per hour for both since Dec 24. Nothing is changed."""
from pathlib import Path
import sys
from datetime import datetime, timedelta, timezone

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "aws" / "ops"), str(ROOT / "aws" / "shared")]


def main():
    import boto3
    from ops_report import report
    lam = boto3.client("lambda", region_name="us-east-1")
    cw = boto3.client("cloudwatch", region_name="us-east-1")
    sch = boto3.client("scheduler", region_name="us-east-1")
    end = datetime.now(timezone.utc)
    start = end - timedelta(hours=60)
    with report("ops_18407_ka_symdir_runs_probe") as r:
        r.heading("ops 18407 - KA metrics runs and symdir failures")
        for fn in ("justhodl-ka-metrics", "justhodl-symdir"):
            r.section(fn)
            try:
                cc = lam.get_function_concurrency(FunctionName=fn).get("ReservedConcurrentExecutions")
            except Exception as e:
                cc = type(e).__name__
            try:
                tags = lam.list_tags(Resource=lam.get_function(FunctionName=fn)["Configuration"]["FunctionArn"]).get("Tags") or {}
            except Exception:
                tags = {}
            r.kv(fn=fn, reserved=cc, governor_tags=",".join(k for k in tags if "gov" in k.lower() or "hold" in k.lower())[:200])
            if fn == "justhodl-ka-metrics":
                for p in ("justhodl-ka-metrics", "ka-metrics"):
                    for s in sch.list_schedules(NamePrefix=p, MaxResults=20).get("Schedules") or []:
                        d = sch.get_schedule(Name=s["Name"], GroupName=s.get("GroupName") or "default")
                        r.kv(schedule=s["Name"], expr=d.get("ScheduleExpression"), state=d.get("State"))
            q = []
            for i, m in enumerate(("Invocations", "Errors", "Throttles", "DeadLetterErrors", "AsyncEventsDropped")):
                q.append({"Id": "m%d" % i, "Label": m, "ReturnData": True,
                          "MetricStat": {"Metric": {"Namespace": "AWS/Lambda", "MetricName": m, "Dimensions": [{"Name": "FunctionName", "Value": fn}]},
                                         "Period": 3600, "Stat": "Sum"}})
            res = cw.get_metric_data(MetricDataQueries=q, StartTime=start, EndTime=end)["MetricDataResults"]
            series = {x["Label"]: dict(zip([t.strftime("%m-%d %H") for t in x["Timestamps"]], x["Values"])) for x in res}
            hours = sorted(set().union(*[set(v) for v in series.values()]))
            tot = {k: int(sum(v.values())) for k, v in series.items()}
            r.kv(fn=fn, **{k.lower(): v for k, v in tot.items()})
            for h in hours:
                row = {k: int(series[k].get(h, 0)) for k in series}
                if fn == "justhodl-ka-metrics" or row.get("Errors") or row.get("Throttles") or row.get("DeadLetterErrors"):
                    r.log("%s inv %d err %d thr %d dlq %d" % (h, row.get("Invocations", 0), row.get("Errors", 0), row.get("Throttles", 0), row.get("DeadLetterErrors", 0)))


if __name__ == "__main__":
    main()
