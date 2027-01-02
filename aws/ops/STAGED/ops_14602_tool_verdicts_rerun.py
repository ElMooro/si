"""ops 14602 - justhodl-tool-verdicts 1.0.2 (adds return for the risk to the timing records, and the best trades list): waits for that
version, checks its daily schedule is on, runs it once and logs the headline and every tool that changed group. Changes nothing else.
"""
from pathlib import Path
import gzip
import io
import json
import sys
import time
import urllib.request
import zipfile

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

BUCKET, FN, SCHED, DOC, WANT = "justhodl-dashboard-live", "justhodl-tool-verdicts", "justhodl-tool-verdicts-daily", "data/tool-verdicts.json", "1.0.2"
T0 = time.time()

with report("ops_14602_tool_verdicts_rerun") as r:
    import boto3
    from botocore.config import Config
    fails = []

    def check(ok, text):
        (r.ok if ok else r.fail)(str(text)[:1500])
        if not ok:
            fails.append(str(text)[:300])
        return ok

    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=200, retries={"max_attempts": 0}))
    s3 = boto3.client("s3", region_name="us-east-1")
    r.section("1. version and schedule")
    ready = False
    while time.time() - T0 < 40 * 60:
        f = lam.get_function(FunctionName=FN)
        with urllib.request.urlopen(f["Code"]["Location"], timeout=60) as h:  # the signed address is never logged
            src = zipfile.ZipFile(io.BytesIO(h.read())).read("tv_core.py").decode()
        if 'VERSION = "%s"' % WANT in src and f["Configuration"].get("LastUpdateStatus") in (None, "Successful"):
            ready = True
            break
        time.sleep(30)
    if not check(ready, "version %s is deployed" % WANT):
        sys.exit(1)
    try:
        sch = boto3.client("scheduler", region_name="us-east-1").get_schedule(Name=SCHED)
        check(sch.get("State") == "ENABLED", "daily schedule %s %s" % (sch.get("ScheduleExpression"), sch.get("State")))
    except Exception as e:  # noqa: BLE001
        check(False, "daily schedule not found: %s" % str(e)[:120])
    r.section("2. run")
    res = lam.invoke(FunctionName=FN, InvocationType="RequestResponse", Payload=b"{}")
    out = json.loads(res["Payload"].read() or b"{}")
    r.log(json.dumps(out)[:2500])
    check(not res.get("FunctionError"), "the run finished")
    b = s3.get_object(Bucket=BUCKET, Key=DOC)["Body"].read()
    doc = json.loads(gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b)
    r.log("HEADLINE %s" % doc["headline"])
    check(not doc["not_read"] and not doc["missing"], "every tool's record was read")
    check(doc.get("version") == WANT and any(t["id"] == "best_trades" or "est trades" in t["name"] for t in doc["tools"]), "version %s, best trades is on the list" % doc.get("version"))
    for t in doc["tools"]:
        if t["id"] in ("netliq", "vrp") or "est trades" in t["name"]:
            r.log("%s | %s | %s" % (t["verdict"], t["name"], t["record"]))
    if fails:
        sys.exit(1)
