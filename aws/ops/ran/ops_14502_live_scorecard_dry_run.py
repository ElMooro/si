"""ops 14502 - the live scorecard engine's dry run before its first log (Khalid, 2026-12-21 22:02 UTC: "Build all three"; the second:
"log every pick and final decision from today against the S&P 500").

  1. waits for the deploy of justhodl-live-scorecard; async retries 0; adds the daily schedule to the bucket copy of
     config/schedule-manifest.json (backup first).
  2. a dry run: reads every list and price, writes nothing, and logs what the first log would hold, so it can be checked before the
     write-once log is started.
Changes nothing else.
"""
from datetime import datetime, timezone
from pathlib import Path
import json
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

NAME = "ops_14502_live_scorecard_dry_run"
BUCKET, PRIV = "justhodl-dashboard-live", "justhodl-ops-private-857687956942"
FN, SCHED = "justhodl-live-scorecard", "justhodl-live-scorecard-daily"
T0 = time.time()

with report(NAME) as r:
    import boto3
    from botocore.config import Config
    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=960, retries={"max_attempts": 0}))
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
        time.sleep(15)
    if not ready:
        r.fail("the engine is not deployed")
        sys.exit(1)
    try:
        lam.put_function_event_invoke_config(FunctionName=FN, MaximumRetryAttempts=0)
        r.ok("async retries 0")
    except Exception as e:  # noqa: BLE001
        r.warn("retries not set: %s" % str(e)[:120])
    try:
        sch = boto3.client("scheduler", region_name="us-east-1").get_schedule(Name=SCHED)
        r.log("schedule %s %s" % (sch.get("ScheduleExpression"), sch.get("State")))
    except Exception as e:  # noqa: BLE001
        r.warn("schedule not read: %s" % str(e)[:100])
    try:
        raw = s3.get_object(Bucket=BUCKET, Key="config/schedule-manifest.json")["Body"].read()
        m = json.loads(raw)
        if SCHED in {x.get("name") for x in m.get("schedules") or []}:
            r.ok("bucket schedule manifest already lists %s" % SCHED)
        else:
            s3.put_object(Bucket=PRIV, Key="backups/live-scorecard-%s/schedule-manifest.json" % stamp, Body=raw)
            repo = json.loads((ROOT / "config/schedule-manifest.json").read_text())
            m["schedules"].append(next(x for x in repo["schedules"] if x.get("name") == SCHED))
            s3.put_object(Bucket=BUCKET, Key="config/schedule-manifest.json", Body=json.dumps(m, indent=2).encode(), ContentType="application/json")
            r.ok("bucket schedule manifest: added %s (backup backups/live-scorecard-%s/)" % (SCHED, stamp))
    except Exception as e:  # noqa: BLE001
        r.warn("bucket schedule manifest not updated: %s" % str(e)[:120])

    r.section("2. dry run")
    res = lam.invoke(FunctionName=FN, InvocationType="RequestResponse", Payload=json.dumps({"dry": True, "sample": 60}).encode())
    out = json.loads(res["Payload"].read() or b"{}")
    if out.get("dry") is not True:
        r.fail("dry run failed: %s" % json.dumps(out)[:3000])
        sys.exit(1)
    sample = out.pop("sample", {})
    cov = out.pop("coverage", {})
    for k, v in out.items():
        r.log("%s: %s" % (k, json.dumps(v)[:3500]))
    r.log("coverage: %s" % json.dumps(cov)[:6000])
    for k, v in sample.items():
        r.log("%s: %s" % (k, json.dumps(v)[:3800]))
    r.ok("dry run done, nothing written")
