#!/usr/bin/env python3
"""ops 7550 - first run of the earnings desk since 2026-08-18 (justhodl-earnings 1.2.0).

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
NAME = "ops_7550_earnings_desk_first_light"
FN = "justhodl-earnings"


def main():
    from ops_report import report
    lam = boto3.client("lambda", region_name="us-east-1")
    s3 = boto3.client("s3", region_name="us-east-1")
    sch = boto3.client("scheduler", region_name="us-east-1")
    with report(NAME) as r:
        r.heading("ops 7550 - earnings desk first light")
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
        try:
            s = sch.get_schedule(Name="justhodl-earnings-weekdays")
            r.log("schedule %s %s %s -> %s" % (s["Name"], s["State"], s["ScheduleExpression"], s["Target"]["Arn"].split(":")[-1]))
            r.ok("the weekday schedule exists")
        except Exception as e:  # noqa: BLE001
            r.fail("schedule: %s" % str(e)[:200])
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
