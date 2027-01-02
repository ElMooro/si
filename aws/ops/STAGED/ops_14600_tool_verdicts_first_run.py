"""ops 14600 - first run of justhodl-tool-verdicts 1.0.0 (Khalid, 2026-12-21 22:02 UTC, "Build all three": proven tools first, the ones
that showed no edge in a reference group).

  1. waits for the deploy; async retries 0; adds the daily schedule to the bucket copy of config/schedule-manifest.json (backup to
     the private bucket first; nothing else in it changes).
  2. a dry run, then the real run (writes data/tool-verdicts.json only), and logs every tool with its verdict and where it was read.
Changes nothing else.
"""
from datetime import datetime, timezone
from pathlib import Path
import gzip
import json
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

NAME = "ops_14600_tool_verdicts_first_run"
BUCKET, PRIV = "justhodl-dashboard-live", "justhodl-ops-private-857687956942"
FN, SCHED, DOC = "justhodl-tool-verdicts", "justhodl-tool-verdicts-daily", "data/tool-verdicts.json"
T0 = time.time()

with report(NAME) as r:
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
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    r.section("1. deploy and schedule")
    ready = False
    while time.time() - T0 < 30 * 60:
        try:
            cfg = lam.get_function(FunctionName=FN)["Configuration"]
            if cfg.get("State") == "Active" and cfg.get("LastUpdateStatus") in (None, "Successful"):
                r.log("deployed %s, %s MB, %s s" % (cfg["LastModified"], cfg.get("MemorySize"), cfg.get("Timeout")))
                ready = True
                break
        except lam.exceptions.ResourceNotFoundException:
            pass
        time.sleep(20)
    if not check(ready, "the engine is deployed"):
        sys.exit(1)
    try:
        lam.put_function_event_invoke_config(FunctionName=FN, MaximumRetryAttempts=0)
        r.ok("async retries 0")
    except Exception as e:  # noqa: BLE001
        r.warn("retries not set: %s" % str(e)[:120])
    try:
        sch = boto3.client("scheduler", region_name="us-east-1").get_schedule(Name=SCHED)
        check(sch.get("State") == "ENABLED", "schedule %s %s" % (sch.get("ScheduleExpression"), sch.get("State")))
    except Exception as e:  # noqa: BLE001
        r.warn("schedule not read: %s" % str(e)[:100])
    raw = s3.get_object(Bucket=BUCKET, Key="config/schedule-manifest.json")["Body"].read()
    m = json.loads(raw)
    if SCHED in {x.get("name") for x in m.get("schedules") or []}:
        r.ok("bucket schedule manifest already lists %s" % SCHED)
    else:
        s3.put_object(Bucket=PRIV, Key="backups/tool-verdicts-%s/schedule-manifest.json" % stamp, Body=raw)
        repo = json.loads((ROOT / "config/schedule-manifest.json").read_text())
        m["schedules"].append(next(x for x in repo["schedules"] if x.get("name") == SCHED))
        s3.put_object(Bucket=BUCKET, Key="config/schedule-manifest.json", Body=json.dumps(m, indent=2).encode(), ContentType="application/json")
        r.ok("bucket schedule manifest: added %s (backup backups/tool-verdicts-%s/)" % (SCHED, stamp))

    r.section("2. dry run, then the real run")
    for payload in ({"dry": True}, {}):
        res = lam.invoke(FunctionName=FN, InvocationType="RequestResponse", Payload=json.dumps(payload).encode())
        out = json.loads(res["Payload"].read() or b"{}")
        r.log("%s: %s" % ("dry" if payload else "real", json.dumps(out)[:3000]))
        if not check(not res.get("FunctionError") and (out.get("counts") or {}).get("edge", 0) >= 10, "%s run built the list" % ("dry" if payload else "real")):
            sys.exit(1)
    b = s3.get_object(Bucket=BUCKET, Key=DOC)["Body"].read()
    doc = json.loads(gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b)
    r.log("HEADLINE %s" % doc["headline"])
    r.log("not read %s missing %s" % (doc["not_read"], doc["missing"]))
    check(not doc["not_read"] and not doc["missing"], "every tool's record was read")
    for t in doc["tools"]:
        r.log("%-8s %-4s %-12s %s | %s | %s" % (t["verdict"], t["kind"], t["id"], t["name"], t["as_of"], (t["record"] or "")[:150]))
    if fails:
        sys.exit(1)
