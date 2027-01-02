#!/usr/bin/env python3
"""ops 20220 - Khalid's best setup starts by itself: reads the daily schedule of justhodl-khalid-bases, lets the same scheduler with the same role start
the engine once (a one-time schedule that removes itself), waits for its word and checks what it wrote: every stage, the S&P 500 first, no buy while the
Copp switch is shut. Starts nothing by hand and prints counts only, never a price."""
from datetime import datetime, timedelta, timezone
from pathlib import Path
import gzip
import json
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
for p in ("aws/ops", "aws/shared"):
    sys.path.insert(0, str(ROOT / p))
NAME, BUCKET, JOB = "ops_20220_khalid_bases_clock", "justhodl-dashboard-live", "khalid-bases"


def main():
    from ops_report import report
    import boto3
    s3, sc, la, logs = (boto3.client(x, region_name="us-east-1") for x in ("s3", "scheduler", "lambda", "logs"))
    fn, fails = "justhodl-" + JOB, []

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
        for _ in range(60):                                               # the deploy of the same push may still be on its way
            try:
                if la.get_function_configuration(FunctionName=fn)["State"] == "Active" and sc.get_schedule(Name=fn + "-daily"):
                    break
            except (la.exceptions.ResourceNotFoundException, sc.exceptions.ResourceNotFoundException):
                pass
            time.sleep(15)
        want = json.loads((ROOT / "aws/lambdas" / fn / "config.json").read_text())["eventbridge_scheduler"]["cron"]
        day = sc.get_schedule(Name=fn + "-daily")
        check(day["State"] == "ENABLED" and day["ScheduleExpression"] == want, "%s UTC, %s" % (day["ScheduleExpression"], day["State"]))
        key = "daily-jobs-bank/v1/done/%s.json" % JOB
        was, due = js(key), datetime.now(timezone.utc) + timedelta(seconds=100)
        sc.create_schedule(Name=fn + "-first-run", ScheduleExpression="at(%s)" % due.strftime("%Y-%m-%dT%H:%M:%S"), ScheduleExpressionTimezone="UTC", FlexibleTimeWindow={"Mode": "OFF"}, ActionAfterCompletion="DELETE",
                           Target={"Arn": day["Target"]["Arn"], "RoleArn": day["Target"]["RoleArn"], "Input": "{}", "RetryPolicy": {"MaximumRetryAttempts": 0, "MaximumEventAgeInSeconds": 300}})
        r.log("the scheduler starts it at %s UTC" % due.strftime("%H:%M:%S"))
        now, end = was, due.timestamp() + 900
        while now == was and time.time() < end:
            time.sleep(15)
            now = js(key)
        check(now != was, "done in %s s" % (now or {}).get("seconds"))
        time.sleep(15)
        try:
            for e in logs.filter_log_events(logGroupName="/aws/lambda/" + fn, startTime=int(due.timestamp() * 1000) - 5000).get("events", []):
                if "REPORT RequestId" in e["message"] or "rror" in e["message"]:
                    r.log(e["message"].split("\t", 1)[-1].replace("\t", " ")[:400])
        except logs.exceptions.ResourceNotFoundException:
            r.log("no log yet")
        d, c, g = js("data/khalid-bases.json"), js("data/khalid-bases/charts.json"), js("data/copp-gate.json")
        if check(bool(d and c), "the page's two files are in"):
            i = {n: k for k, n in enumerate(d["cols"])}
            rows = [dict(zip(d["cols"], x)) for x in d["rows"]]
            r.log("as of %s, %s rows, by stage %s" % (d.get("as_of"), len(rows), d["counts"]))
            check(len(rows) > 300 and "t" in i and {x["st"] for x in rows} >= {"held", "testing", "base"}, "every stage has its names")
            shut = g["market"]["spx"]["s"] != "r" or g["market"]["dxy"]["s"] == "r"
            buys = [x["t"] for x in rows if x["k"] in ("stock", "etf") and x.get("open")]
            check(not (shut and buys), "the Copp switch is %s and %s stocks and funds read as open to buy" % ("shut" if shut else "open", len(buys)))
        r.kv(problems=len(fails))
    if fails:
        sys.exit(1)


if __name__ == "__main__":
    main()
