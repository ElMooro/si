"""ops 19703 - Market cycle 1.0.1 and 1.0.2 (each bar on the exchange's own date; no turn certain before its line): put the tested code in place while the deploy line is long, run it once, read its documents back, look at its schedule (Khalid, 2026-12-30
17:17 UTC). Counts and dates only."""
from pathlib import Path
import base64
import gzip
import io
import json
import sys
import urllib.request
import zipfile

import boto3
from botocore.config import Config

ROOT = Path(__file__).resolve().parents[3]
for p in ("aws/ops", "aws/shared"):
    sys.path.insert(0, str(ROOT / p))
from ops_report import report  # noqa: E402

B, FN = "justhodl-dashboard-live", "justhodl-market-cycle"
SRC = ROOT / "aws/lambdas" / FN / "source"
s3 = boto3.client("s3", region_name="us-east-1")
lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=600, retries={"max_attempts": 0}))


def get(key):
    raw = s3.get_object(Bucket=B, Key=key)["Body"].read()
    return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)


def has_it():
    try:
        f = lam.get_function(FunctionName=FN)
    except lam.exceptions.ResourceNotFoundException:
        return False
    if f["Configuration"].get("LastUpdateStatus") != "Successful" or f["Configuration"].get("State") != "Active":
        return False
    z = zipfile.ZipFile(io.BytesIO(urllib.request.urlopen(f["Code"]["Location"], timeout=60).read()))
    return all(p.name in z.namelist() and z.read(p.name) == p.read_bytes() for p in SRC.glob("*.py"))


with report("ops_19703_market_cycle_dates") as r:
    if not has_it():
        import subprocess
        import _lambda_deploy_helpers as H
        t = subprocess.run([sys.executable, str(SRC.parent / "tests" / "run_tests.py")], capture_output=True, text=True)
        if t.returncode:
            r.fail("the engine's tests do not pass: " + t.stdout[-600:] + t.stderr[-600:])
            sys.exit(1)
        lam.update_function_code(FunctionName=FN, ZipFile=H.build_zip(SRC))
        lam.get_waiter("function_updated_v2").wait(FunctionName=FN, WaiterConfig={"Delay": 2, "MaxAttempts": 60})
    r.log("this code is in place: %s" % has_it())
    a = lam.invoke(FunctionName=FN, Payload=b"{}", LogType="Tail")
    tail = base64.b64decode(a.get("LogResult", "")).decode(errors="replace")
    r.log("answer: " + a["Payload"].read().decode()[:3500])
    r.log("REPORT: " + " ".join(x for x in tail.splitlines() if x.startswith("REPORT")))
    if a.get("FunctionError"):
        r.log(tail[-2500:])
        r.fail("the engine stopped")
        sys.exit(1)
    doc = get("data/market-cycle.json")
    for x in doc["rows"]:
        one = get("data/market-cycle/a/%s.json" % x["id"])
        r.log("%-7s %s since %s, %d days, first %s, last %s, %d phases, %d weekly closes" % (x["id"], x["state"], x["since"], x["age"], x["first"], x["asof"], len(one["ph"]), len(one["wk"])))
    try:
        sc = boto3.client("scheduler", region_name="us-east-1").get_schedule(Name="justhodl-market-cycle-daily")
        r.log("schedule %s %s %s" % (sc["ScheduleExpression"], sc["ScheduleExpressionTimezone"], sc["State"]))
    except Exception as ex:  # noqa: BLE001
        r.log("schedule not there yet: %s" % type(ex).__name__)
