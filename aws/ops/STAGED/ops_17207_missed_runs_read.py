"""ops 17207 (Khalid 2026-12-24 13:54 UTC) - read only: which engines are asked to run and never do (refused starts, dropped messages), last 24 hours,
what still asks them, and how many of them are switched off on purpose.  Numbers and names are sealed."""
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path
import base64
import concurrent.futures as cf
import gzip
import json
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "ops" / "checks"))


def cl(name):
    import boto3
    from botocore.config import Config
    return boto3.client(name, region_name="us-east-1", config=Config(retries={"max_attempts": 8, "mode": "adaptive"}, read_timeout=60, max_pool_connections=16))


def main():
    from ops_report import report
    import sealed_report
    lam, cw, ev, sch, s3 = cl("lambda"), cl("cloudwatch"), cl("events"), cl("scheduler"), cl("s3")
    now = datetime.now(timezone.utc)
    with report("ops_17207_missed_runs_read") as r:
        r.heading("ops 17207 - runs asked for and not made (read only)")
        names = [f["FunctionName"] for p in lam.get_paginator("list_functions").paginate() for f in p["Functions"]]
        got = defaultdict(dict)
        want = [(w, n) for w in ("Throttles", "AsyncEventsDropped", "Invocations") for n in names]
        for i in range(0, len(want), 450):
            q = [{"Id": "m%d" % j, "MetricStat": {"Metric": {"Namespace": "AWS/Lambda", "MetricName": w, "Dimensions": [{"Name": "FunctionName", "Value": n}]},
                                                 "Period": 86400, "Stat": "Sum"}} for j, (w, n) in enumerate(want[i:i + 450])]
            for p in cw.get_paginator("get_metric_data").paginate(MetricDataQueries=q, StartTime=now - timedelta(hours=24), EndTime=now):
                for x in p["MetricDataResults"]:
                    w, n = want[i:i + 450][int(x["Id"][1:])]
                    if sum(x["Values"]):
                        got[n][w] = sum(x["Values"])
        miss = {n: v for n, v in got.items() if v.get("Throttles") or v.get("AsyncEventsDropped")}
        with cf.ThreadPoolExecutor(8) as ex:
            res = dict(zip(miss, ex.map(lambda n: lam.get_function_concurrency(FunctionName=n).get("ReservedConcurrentExecutions"), miss)))

        def rules(n):
            arn = "arn:aws:lambda:us-east-1:857687956942:function:" + n
            return n, [[x, ev.describe_rule(Name=x).get("ScheduleExpression"), ev.describe_rule(Name=x)["State"]] for x in ev.list_rule_names_by_target(TargetArn=arn)["RuleNames"]]
        by = dict(rules(n) for n in list(miss)[:320])
        timed = defaultdict(list)
        for g in sch.get_paginator("list_schedules").paginate():
            for x in g["Schedules"]:
                timed[x["Target"]["Arn"].rsplit(":", 1)[1]].append([x["Name"], x["State"]])
        led = json.loads(s3.get_object(Bucket="justhodl-ops-private-857687956942", Key="spend-governor/state.json")["Body"].read()).get("ledger") or {}
        held = {e["id"]: e.get("stage") for e in led.values()}
        out = {"miss": {n: dict(v, reserved=res[n], rules=by.get(n), timed=timed.get(n), held=held.get(n)) for n, v in miss.items()}, "held": held}
        r.log("engines asked and refused or dropped in 24 hours: %d; of them switched off on purpose: %d" % (len(miss), sum(1 for n in miss if res[n] == 0)))
        r.lines.append("<!-- SEALED")
        r.lines.append(sealed_report.seal(base64.b64encode(gzip.compress(json.dumps(out, default=str).encode())).decode(), (ROOT / "aws/ops/checks/sealed_report_172.pem").read_text()))
        r.lines.append("SEALED-END -->")
        r.ok("read")


if __name__ == "__main__":
    main()
