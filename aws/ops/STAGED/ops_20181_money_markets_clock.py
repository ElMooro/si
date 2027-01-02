#!/usr/bin/env python3
"""ops 20181 - Money markets starts by itself (Khalid: everything updates by itself and smoothly). Reads the daily schedule, then lets the same
scheduler, with the same role, start the engine once a few minutes from now (a one-time schedule that removes itself), waits for the new files and
checks them; the spare start must then do nothing. Starts nothing by hand."""
from datetime import datetime, timedelta, timezone
from pathlib import Path
import gzip
import json
import subprocess
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
for p in ("aws/ops", "aws/shared"):
    sys.path.insert(0, str(ROOT / p))
NAME, BUCKET, FN = "ops_20181_money_markets_clock", "justhodl-dashboard-live", "justhodl-money-markets"


def main():
    from ops_report import report
    import boto3
    s3, sc, la, logs = (boto3.client(x, region_name="us-east-1") for x in ("s3", "scheduler", "lambda", "logs"))
    fails = []

    def js(key):
        b = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
        return json.loads(gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b)
    with report(NAME) as r:
        def check(ok, t):
            (r.ok if ok else r.fail)(str(t)[:900])
            if not ok:
                fails.append(t)
            return ok
        end = time.time() + 1500
        while time.time() < end:                                            # the deploy may still be on its way
            try:
                day = sc.get_schedule(Name=FN + "-daily")
                break
            except sc.exceptions.ResourceNotFoundException:
                time.sleep(20)
        else:
            check(False, "the daily schedule is not there yet")
            sys.exit(1)
        check(day["State"] == "ENABLED" and day["ScheduleExpression"] == "cron(50 23 * * ? *)" and day["Target"]["Arn"].split(":function:")[1].startswith(FN),
              "daily schedule: %s %s, %s" % (day["ScheduleExpression"], day["ScheduleExpressionTimezone"], day["State"]))
        la.get_waiter("function_active_v2").wait(FunctionName=FN)
        old, due = js("data/money-markets.json"), datetime.now(timezone.utc) + timedelta(minutes=2)
        sc.create_schedule(Name=FN + "-first-run", ScheduleExpression="at(%s)" % due.strftime("%Y-%m-%dT%H:%M:%S"), ScheduleExpressionTimezone="UTC",
                           FlexibleTimeWindow={"Mode": "OFF"}, ActionAfterCompletion="DELETE", Target={"Arn": day["Target"]["Arn"], "RoleArn": day["Target"]["RoleArn"], "Input": "{}",
                                                                                                         "RetryPolicy": {"MaximumRetryAttempts": 0, "MaximumEventAgeInSeconds": 300}})
        r.log("asked the scheduler for %s UTC; files were from %s" % (due.strftime("%H:%M:%S"), old["generated_at"]))
        new, end = old, time.time() + 900
        while new["generated_at"] == old["generated_at"] and time.time() < end:
            time.sleep(15)
            new = js("data/money-markets.json")
        check(new["generated_at"] > old["generated_at"], "new page file at %s, newest figure %s" % (new["generated_at"], new["as_of"]))
        ph = js("data/money-markets/phone.json")
        check(ph["generated_at"] == new["generated_at"], "the phone's file is from the same run")
        check(len(new["rows"]) >= len(old["rows"]) and len(new["lines"]) >= len(old["lines"]) and new["as_of"] >= old["as_of"] and len(new["abroad"]) >= len(old["abroad"]),
              "rows %d (were %d), lines %d (%d), countries %d (%d)" % (len(new["rows"]), len(old["rows"]), len(new["lines"]), len(old["lines"]), len(new["abroad"]), len(old["abroad"])))
        ok = [x["ok"] for x in new["sources"]]
        was = [x["ok"] for x in old["sources"]]
        check(sum(ok) >= len(ok) - 2, "%d of %d sources answered from AWS (GitHub: %d); kept copies: %s" % (sum(ok), len(ok), sum(was), ", ".join(x["k"] for x in new["sources"] if not x["ok"]) or "none"))
        a, b = {x["id"]: x for x in old["rows"]}, {x["id"]: x for x in new["rows"]}
        off = [k for k in a if k in b and a[k]["d"] == b[k]["d"] and a[k]["v"] != b[k]["v"]]
        check(len(off) <= 3, "same day, same figure in all but %d rows %s" % (len(off), off[:5]))
        time.sleep(20)
        for e in logs.filter_log_events(logGroupName="/aws/lambda/" + FN, startTime=int((time.time() - 1200) * 1000), filterPattern="REPORT").get("events", []):
            r.log(" ".join(e["message"].split("\t")[1:6]))
        out = subprocess.run([sys.executable, str(ROOT / "aws/lambdas" / FN / "source/mk_run.py"), "spare"], capture_output=True, text=True, timeout=300)
        check("nothing to do" in out.stdout, "the spare start: " + (out.stdout + out.stderr)[-200:].strip())
        names = [x["Name"] for x in sc.list_schedules(NamePrefix=FN)["Schedules"]]
        check(names == [FN + "-daily"], "schedules left: %s" % names)
    sys.exit(1 if fails else 0)


if __name__ == "__main__":
    main()
