#!/usr/bin/env python3
"""ops 20182 - the daily page jobs that hung on GitHub's late timers start by themselves (Khalid: everything updates by itself and smoothly): New orders,
Leading indicators, Booms and busts, the S&P 500 direction gauges and the chart's closes. Reads each daily schedule, lets the same scheduler with the
same role start each engine once (one-time schedules that remove themselves), waits for its word and holds the new files against the ones before.
Starts nothing by hand. Arguments: names of jobs; by default the two whose first start (Jan 2, 01:06 UTC) had something to mend;
Leading indicators and the direction gauges were right at once, the chart's closes have their own regular start at 01:20 UTC."""
from datetime import datetime, timedelta, timezone
from pathlib import Path
import gzip
import json
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
for p in ("aws/ops", "aws/shared"):
    sys.path.insert(0, str(ROOT / p))
NAME, BUCKET = "ops_20182_daily_jobs_clock", "justhodl-dashboard-live"
DOCS = {"new-orders": ["data/new-orders.json", "data/new-orders/history.json"], "leading-indicators": ["data/leading-indicators.json"], "boom-signs": ["data/boom-signs.json"],
        "spx-direction": ["data/sp500-direction.json"], "chart-closes": ["data/warm/tv-bars/universe/_index.json"]}


def leaves(x, at=""):
    if isinstance(x, dict):
        for k, v in x.items():
            yield from leaves(v, at + "/" + str(k))
    elif isinstance(x, list):
        for i, v in enumerate(x):
            yield from leaves(v, at + "/" + str(i))
    else:
        yield at, x


def main():
    from ops_report import report
    import boto3
    s3, sc, la, logs = (boto3.client(x, region_name="us-east-1") for x in ("s3", "scheduler", "lambda", "logs"))
    jobs, fails = [a for a in sys.argv[1:] if a in DOCS] or ["boom-signs", "new-orders"], []

    def js(key):
        try:
            b = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
        except s3.exceptions.NoSuchKey:
            return None
        return json.loads(gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b)
    with report(NAME) as r:
        def check(ok, t):
            (r.ok if ok else r.fail)(str(t)[:900])
            if not ok:
                fails.append(t)
            return ok
        old, due, was = {}, datetime.now(timezone.utc) + timedelta(seconds=100), {}
        for j in jobs:
            fn = "justhodl-" + j
            want = json.loads((ROOT / "aws/lambdas" / fn / "config.json").read_text())["eventbridge_scheduler"]["cron"]
            day = sc.get_schedule(Name=fn + "-daily")
            check(day["State"] == "ENABLED" and day["ScheduleExpression"] == want, "%s: %s UTC, %s" % (j, day["ScheduleExpression"], day["State"]))
            la.get_waiter("function_active_v2").wait(FunctionName=fn)
            old[j], was[j] = {k: js(k) for k in DOCS[j]}, js("daily-jobs-bank/v1/done/%s.json" % j)
            sc.create_schedule(Name=fn + "-first-run", ScheduleExpression="at(%s)" % due.strftime("%Y-%m-%dT%H:%M:%S"), ScheduleExpressionTimezone="UTC", FlexibleTimeWindow={"Mode": "OFF"},
                               ActionAfterCompletion="DELETE", Target={"Arn": day["Target"]["Arn"], "RoleArn": day["Target"]["RoleArn"], "Input": "{}", "RetryPolicy": {"MaximumRetryAttempts": 0, "MaximumEventAgeInSeconds": 300}})
        r.log("the scheduler starts them at %s UTC" % due.strftime("%H:%M:%S"))
        end, left = due.timestamp() + 1000, list(jobs)
        while left and time.time() < end:
            time.sleep(20)
            for j in list(left):
                d = js("daily-jobs-bank/v1/done/%s.json" % j)
                try:
                    log = logs.filter_log_events(logGroupName="/aws/lambda/justhodl-" + j, startTime=int(due.timestamp() * 1000) - 5000, filterPattern='"REPORT RequestId"').get("events", []) if d == was[j] else []
                except logs.exceptions.ResourceNotFoundException:            # its first start ever
                    log = []
                if d != was[j] or log:
                    left.remove(j)
                    check(d != was[j], "%s: %s" % (j, "done in %s s" % (d or {}).get("seconds") if d != was[j] else "ended without a word"))
        for j in left:
            check(False, j + ": no end after a thousand seconds")
        time.sleep(15)
        for j in jobs:
            try:
                ev = [e["message"].rstrip() for e in logs.filter_log_events(logGroupName="/aws/lambda/justhodl-" + j, startTime=int(due.timestamp() * 1000) - 5000).get("events", [])]
            except Exception as ex:  # noqa: BLE001
                ev = [str(ex)[:200]]
            for e in [x for x in ev if x.startswith("REPORT")][:2]:
                r.log(j + ": " + " ".join(e.split("\t")[1:6]))
            if any(j in str(f) for f in fails):
                for e in ev[-14:]:
                    r.log(j + " | " + e[:260])
            for k in DOCS[j]:
                a, b = dict(leaves(old[j][k] or {})), dict(leaves(js(k) or {}))
                both = [x for x in a if x in b]
                same = sum(a[x] == b[x] or (isinstance(a[x], (int, float)) and isinstance(b[x], (int, float)) and abs(a[x] - b[x]) <= 1e-6 * max(1, abs(a[x]))) for x in both)
                other = [x for x in both if a[x] != b[x]][:6]
                stamp = [b.get(x) for x in ("/generated_at", "/generated", "/updated_at", "/as_of") if x in b]
                check(len(b) >= .97 * len(a), "%s: %d values (were %d), %.1f%% the same; stamps %s; first others %s" % (k, len(b), len(a), 100 * same / max(1, len(both)), stamp[:2], other))
    sys.exit(1 if fails else 0)


if __name__ == "__main__":
    main()
