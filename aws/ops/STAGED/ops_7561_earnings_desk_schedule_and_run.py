#!/usr/bin/env python3
"""ops 7561 - earnings desk: weekday schedule + first run since 2026-08-18 (justhodl-earnings 1.2.0).

The 1.2.0 deploy with an eventbridge_scheduler block was refused by the existing-schedule guard
(a code deploy may not add a binding). The block was dropped; this op creates the schedule itself.

ops 7549 found no schedule targets the function (lost in August) and one 35-day FMP calendar request hits the 4,000-row cap.
1.2.0 reads the calendar in 7-day windows; config.json now carries an EventBridge Scheduler entry (weekdays 12:30 UTC).
Today is Saturday, so this op waits for the deploy, invokes the function once and reads data/earnings.json and the schedule.
"""
from pathlib import Path
import io
import json
import sys
import time
import urllib.request
import zipfile

import boto3

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7561_earnings_desk_schedule_and_run"
FN = "justhodl-earnings"


def main():
    from ops_report import report
    lam = boto3.client("lambda", region_name="us-east-1")
    s3 = boto3.client("s3", region_name="us-east-1")
    sch = boto3.client("scheduler", region_name="us-east-1")
    with report(NAME) as r:
        r.heading("ops 7561 - earnings desk schedule and first run")
        for _ in range(40):
            loc = lam.get_function(FunctionName=FN)["Code"]["Location"]
            src = zipfile.ZipFile(io.BytesIO(urllib.request.urlopen(loc, timeout=60).read())).read("lambda_function.py").decode()
            if 'VERSION = "1.2.0"' in src:
                break
            r.log("waiting for the deploy")
            time.sleep(30)
        else:
            r.fail("1.2.0 is not deployed after 20 minutes")
            return
        SN = "justhodl-earnings-weekdays"
        CRON = "cron(30 12 ? * MON-FRI *)"
        ROLE = "arn:aws:iam::857687956942:role/justhodl-scheduler-role"
        arn = lam.get_function(FunctionName=FN)["Configuration"]["FunctionArn"]
        iam = boto3.client("iam")
        dec = iam.simulate_principal_policy(PolicySourceArn=ROLE, ActionNames=["lambda:InvokeFunction"],
                                            ResourceArns=[arn])["EvaluationResults"][0]["EvalDecision"]
        r.log("scheduler role may invoke %s: %s" % (FN, dec))
        try:
            s = sch.get_schedule(Name=SN, GroupName="default")
            r.log("schedule already there")
        except sch.exceptions.ResourceNotFoundException:
            if dec != "allowed":
                r.fail("scheduler role cannot invoke the function - schedule not created")
                s = None
            else:
                sch.create_schedule(Name=SN, GroupName="default", ScheduleExpression=CRON, ScheduleExpressionTimezone="UTC",
                                    State="ENABLED", FlexibleTimeWindow={"Mode": "OFF"},
                                    Description="Earnings desk weekdays 12:30 UTC (classic rule lost in August; ops 7549, 7561)",
                                    Target={"Arn": arn, "RoleArn": ROLE, "Input": "{}",
                                            "RetryPolicy": {"MaximumRetryAttempts": 0, "MaximumEventAgeInSeconds": 3600}})
                s = sch.get_schedule(Name=SN, GroupName="default")
                r.log("schedule created")
        if s:
            ok = s["ScheduleExpression"] == CRON and s["State"] == "ENABLED" and s["Target"]["Arn"] == arn
            (r.ok if ok else r.fail)("schedule %s %s %s %s -> %s" % (s["Name"], s["State"], s["ScheduleExpression"],
                                                                   s.get("ScheduleExpressionTimezone"), s["Target"]["Arn"].split(":")[-1]))
        t0 = time.time()
        res = lam.invoke(FunctionName=FN, InvocationType="RequestResponse", Payload=b"{}")
        r.log("invoked in %.0f s, error %s: %s" % (time.time() - t0, res.get("FunctionError"), res["Payload"].read().decode()[:600]))
        o = s3.get_object(Bucket="justhodl-dashboard-live", Key="data/earnings.json")
        d = json.loads(o["Body"].read())
        st = d.get("stats") or {}
        r.log("written %s: v %s, as of %s, status %s, reporters %s, beat rate %s, universe join %s" % (
            o["LastModified"].isoformat(), d.get("v"), d.get("as_of"), d.get("status"), st.get("n_reporters"), st.get("beat_rate_pct"), d.get("universe_join")))
        lg = d.get("beat_league") or []
        dates = sorted({x.get("date") for x in lg if x.get("date")})
        r.log("beat league %d rows, report dates %s..%s, top %s" % (len(lg), dates[:1], dates[-1:], [x.get("t") for x in lg[:8]]))
        gc = d.get("growth_calls") or {}
        r.log("transcripts scanned %s, picks %s" % (gc.get("scanned"), [p.get("t") for p in (gc.get("picks") or [])[:8]]))
        ok = d.get("status") == "LIVE" and d.get("v") == "1.2.0" and len(lg) > 50 and (st.get("n_reporters") or 0) >= 300
        (r.ok if ok else r.fail)("the earnings desk is live again (%s reporters in %s days)" % (st.get("n_reporters"), d.get("window_days")))


if __name__ == "__main__":
    main()
