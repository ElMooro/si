"""ops 20380 - QE and QT's first run on AWS (Khalid, Jan 2 02:56 UTC: "I want you to build an engine and page that tracks only QE and QT"): starts
justhodl-qe-qt once, then reads back what it wrote and holds it against the New York Fed's figures already in the system. Changes nothing else."""
import gzip
import json
import sys
import time
from pathlib import Path

import boto3
from botocore.config import Config

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from ops_report import report  # noqa: E402

B, FN = "justhodl-dashboard-live", "justhodl-qe-qt"


def main():
    s3, fn = boto3.client("s3", region_name="us-east-1"), boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=310, retries={"max_attempts": 0}))

    def doc(k):
        b = s3.get_object(Bucket=B, Key=k)["Body"].read()
        return json.loads(gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b)
    with report("ops_20380_qe_qt_first_run") as r:
        r.heading("QE and QT: first run")
        for _ in range(40):                                                # the deploy of the same push may still be on its way
            try:
                c = fn.get_function_configuration(FunctionName=FN)
                if c["State"] == "Active" and c.get("LastUpdateStatus") == "Successful":
                    break
            except fn.exceptions.ResourceNotFoundException:
                pass
            time.sleep(10)
        t = time.time()
        x = fn.invoke(FunctionName=FN, InvocationType="RequestResponse", LogType="Tail", Payload=b"{}")
        import base64
        r.log("answer %s %s in %.0f s" % (x.get("FunctionError"), x["Payload"].read().decode()[:900], time.time() - t))
        r.log(base64.b64decode(x.get("LogResult") or "").decode("utf-8", "replace")[-900:])
        d, h, f = doc("data/qe-qt.json"), doc("data/qe-qt/history.json"), doc("data/fed-buying.json")
        amt = ((f.get("plan") or {}).get("amounts") or {}).get("reserve")
        r.log("%s The next QE: %s. %s of %s signs lit." % (d["now"]["line"], d["next"]["name"], d["next"]["lit"], d["next"]["of"]))
        ok = not x.get("FunctionError") and d["now"]["state"] in ("QE", "QT", "RES", "STEADY") and d["now"]["plan"]["reserve"] == amt and len(d["programs"]) >= 10 and len(d["next"]["signs"]) == 24 and not d["kept"] and len(h["own"]["all"]) == len(h["own"]["d"]) > 1200
        try:
            s = boto3.client("scheduler", region_name="us-east-1").get_schedule(Name="justhodl-qe-qt-daily")
            r.log("schedule %s %s" % (s["ScheduleExpression"], s["State"]))
        except Exception as exc:  # noqa: BLE001
            r.log("schedule: %s" % type(exc).__name__)
            ok = False
        try:                                                               # the private copy of every source stays private
            a = s3.get_bucket_policy(Bucket=B)["Policy"]
            r.log("the policy names the private bank" if "qe-qt-bank" in a else "the policy does not name the private bank: nothing opens it")
            ok = ok and "qe-qt-bank" not in a
        except Exception as exc:  # noqa: BLE001
            r.log("policy: %s" % type(exc).__name__)
        (r.ok if ok else r.fail)("the engine is in, agrees with the New York Fed's plan and has its daily start" if ok else "something is missing")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
