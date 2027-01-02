#!/usr/bin/env python3
"""ops 7513 - openbb-websocket-handler: end the governor's anomaly hold now that the cause is fixed
(commit 366457d4: pages no longer open a socket on load; ops 7512: stage throttle 1/s, burst 5), then record
the run rate. Khalid 2026-12-11 "Investigate this and fix it" / "Push it"; the brief keeps the hold until
the cause is fixed. Safe to rerun: a second run only reads (no hold -> nothing to release).
A. reserved concurrency before; if 0: {"action":"release_anomaly"} (CAP stage -> release_cap); read back.
B. Invocations in 5-minute buckets for the last 3 hours, and the hourly sums for the last 12 hours."""
from pathlib import Path
from datetime import datetime, timedelta, timezone
import sys, json, time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7513_websocket_release_and_rate"
FN = "openbb-websocket-handler"
GOVERNOR = "justhodl-spend-governor"



def gov(lam, payload):
    for _ in range(8):
        try:
            resp = lam.invoke(FunctionName=GOVERNOR, InvocationType="RequestResponse", Payload=json.dumps(payload).encode())
            return json.loads(resp["Payload"].read() or b"{}")
        except lam.exceptions.TooManyRequestsException:
            time.sleep(30)
    raise RuntimeError("governor busy")


def series(cw, start, end, period):
    out = cw.get_metric_statistics(Namespace="AWS/Lambda", MetricName="Invocations",
                                   Dimensions=[{"Name": "FunctionName", "Value": FN}],
                                   StartTime=start, EndTime=end, Period=period, Statistics=["Sum"])
    return sorted((p["Timestamp"], int(p["Sum"])) for p in out["Datapoints"])


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    lam = boto3.client("lambda", region_name="us-east-1", config=Config(retries={"max_attempts": 1}, read_timeout=120))
    cw = boto3.client("cloudwatch", region_name="us-east-1")
    with report(NAME) as r:
        r.heading("ops 7513 - release the websocket handler's anomaly hold and record its run rate")
        r.section("A. governor hold")
        before = lam.get_function_concurrency(FunctionName=FN).get("ReservedConcurrentExecutions")
        r.log("reserved concurrency before: %s" % before)
        if before == 0:
            reason = "ops 7513: cause fixed (366457d4 no socket on page load; 7512 stage throttle)"
            out = gov(lam, {"action": "release_anomaly", "function": FN, "reason": reason})
            r.log("release_anomaly: %s" % json.dumps(out)[:600])
            if out.get("error"):
                out2 = gov(lam, {"action": "release_cap", "function": FN, "confirm": FN, "reason": reason})
                r.log("release_cap: %s" % json.dumps(out2)[:600])
            after = lam.get_function_concurrency(FunctionName=FN).get("ReservedConcurrentExecutions")
            (r.ok if after != 0 else r.warn)("reserved concurrency after: %s" % after)
        else:
            r.log("not held, nothing to release")
        r.section("B. run rate")
        now = datetime.now(timezone.utc)
        for t, v in series(cw, now - timedelta(hours=3), now, 300):
            r.log("5 min to %s: %d" % ((t + timedelta(minutes=5)).strftime("%H:%M"), v))
        for t, v in series(cw, now - timedelta(hours=12), now, 3600):
            r.log("hour from %s: %d" % (t.strftime("%m-%d %H:%M"), v))
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Exception as e:
        print("ops 7513 could not run: %r" % e)
        sys.exit(1)
