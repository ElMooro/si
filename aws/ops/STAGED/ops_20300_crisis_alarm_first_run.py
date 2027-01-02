"""ops 20300 - the crisis alarm's first run on AWS: starts justhodl-crisis-alarm once, then reads back what it wrote and holds it against the
Copp switch. Changes nothing else."""
import gzip
import json
import sys
import time
from pathlib import Path

import boto3
from botocore.config import Config

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from ops_report import report  # noqa: E402

B = "justhodl-dashboard-live"


def main():
    s3, fn = boto3.client("s3", region_name="us-east-1"), boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=290, retries={"max_attempts": 0}))

    def doc(k):
        b = s3.get_object(Bucket=B, Key=k)["Body"].read()
        return json.loads(gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b)
    with report("ops_20300_crisis_alarm_first_run") as r:
        r.heading("Crisis alarm: first run")
        for _ in range(40):                                                # the deploy of the same push may still be on its way
            try:
                c = fn.get_function_configuration(FunctionName="justhodl-crisis-alarm")
                if c["State"] == "Active" and c.get("LastUpdateStatus") == "Successful":
                    break
            except fn.exceptions.ResourceNotFoundException:
                pass
            time.sleep(10)
        x = fn.invoke(FunctionName="justhodl-crisis-alarm", InvocationType="RequestResponse", Payload=b"{}")
        r.log("answer %s %s" % (x.get("FunctionError"), x["Payload"].read().decode()[:900]))
        d, h, g, p = doc("data/crisis-alarm.json"), doc("data/crisis-alarm/history.json"), doc("data/copp-gate.json"), doc("data/crisis-alarm/day/2008-09-15.json")
        r.log("level %s since %s, switch says dollar %s since %s" % (d["level"], d["since"], g["market"]["dxy"]["s"], g["market"]["dxy"]["since"]))
        ok = not x.get("FunctionError") and d["level"] in (0, 1, 2, 3) and d["same_as_switch"] and d["readings"][0]["since"] == g["market"]["dxy"]["since"] and len(h["test"]["crises"]) == 10 and p["level"] == 3 and p["replay"]
        try:
            s = boto3.client("scheduler", region_name="us-east-1").get_schedule(Name="justhodl-crisis-alarm-daily")
            r.log("schedule %s %s" % (s["ScheduleExpression"], s["State"]))
        except Exception as exc:  # noqa: BLE001
            r.log("schedule: %s" % type(exc).__name__)
            ok = False
        (r.ok if ok else r.fail)("the alarm is in and agrees with the switch" if ok else "something is missing")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
