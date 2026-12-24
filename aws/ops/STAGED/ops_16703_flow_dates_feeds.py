#!/usr/bin/env python3
"""ops 16703 - the quarter-end and expiry reading reaches the final decisions, the tool verdicts and the event calendar
(Khalid Dec 24 00:10 UTC). New code only on three existing engines, one run each, then reads back the new rows. Prints no keys."""
from datetime import datetime, timezone
from pathlib import Path
import base64
import gzip
import io
import json
import re
import sys
import time
import urllib.request
import zipfile

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "aws" / "ops"), str(ROOT / "scripts")]
NAME, _FN = "ops_16703_flow_dates_feeds", "justhodl-flow-dates"
BUCKET, PRIV = "justhodl-dashboard-live", "justhodl-ops-private-857687956942"
T0 = time.time()


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    import _lambda_deploy_helpers as H
    fails = []
    with report(NAME) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(str(text)[:2000])
            if not ok:
                fails.append(text)
            return ok
        s3 = boto3.client("s3", region_name="us-east-1")
        lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=640, retries={"max_attempts": 0}))

        def doc(key):
            b = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
            return json.loads(gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b)
        for fn in ("justhodl-tool-verdicts", "justhodl-decision-desk", "justhodl-catalyst-calendar"):
            for _ in range(12):
                try:
                    lam.update_function_code(FunctionName=fn, ZipFile=H.build_zip(ROOT / "aws/lambdas" / fn / "source"))
                    break
                except lam.exceptions.ResourceConflictException:
                    time.sleep(5)
            lam.get_waiter("function_updated_v2").wait(FunctionName=fn, WaiterConfig={"Delay": 2, "MaxAttempts": 60})
            a = lam.invoke(FunctionName=fn, InvocationType="RequestResponse", LogType="Tail", Payload=b"{}")
            out = a["Payload"].read().decode()
            if not check(not a.get("FunctionError"), "%s ran: %s" % (fn, out[:300])):
                r.log(base64.b64decode(a.get("LogResult", "")).decode()[-2500:])
        t = next((x for x in doc("data/tool-verdicts.json")["tools"] if x["id"] == "mendgap"), None)
        check(t and t.get("verdict") == "edge", "tool verdicts: %s" % json.dumps(t)[:900])
        dd = json.dumps(doc("data/decision-desk.json"))
        i = dd.find("Month-end trade back")
        check(i > 0, "final decisions read it: %s" % dd[max(0, i - 60):i + 420])
        ev = [e for e in doc("data/catalyst-calendar.json").get("events") or doc("data/catalyst-calendar.json").get("all_events") or [] if e.get("type") in ("OPEX", "WITCHING", "QUARTER_END", "VIX_EXPIRY")]
        check(any(e["date"] == "2026-12-31" for e in ev), "event calendar: %s" % [(e["date"], e["type"]) for e in ev])
        r.kv(problems=len(fails))
    if fails:
        sys.exit(1)


if __name__ == "__main__":
    main()
