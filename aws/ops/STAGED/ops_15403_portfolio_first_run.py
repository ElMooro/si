"""ops 15403 - first run of justhodl-portfolio 1.0.0 (Khalid, 2026-12-22 04:12 UTC: "build an engine called portfolio").

  1. waits for the deploy; async retries 0; adds the daily schedule to the bucket copy of config/schedule-manifest.json (backup to the
     private bucket first; nothing else in it changes).
  2. one real run (writes data/portfolio-engine.json and data/portfolio-engine/* only), then its duration, memory and what it wrote.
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

NAME = "ops_15403_portfolio_first_run"
BUCKET, PRIV = "justhodl-dashboard-live", "justhodl-ops-private-857687956942"
FN, SCHED, DOC = "justhodl-portfolio", "justhodl-portfolio-daily", "data/portfolio-engine.json"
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
        s3.put_object(Bucket=PRIV, Key="backups/portfolio-%s/schedule-manifest.json" % stamp, Body=raw)
        repo = json.loads((ROOT / "config/schedule-manifest.json").read_text())
        m["schedules"].append(next(x for x in repo["schedules"] if x.get("name") == SCHED))
        s3.put_object(Bucket=BUCKET, Key="config/schedule-manifest.json", Body=json.dumps(m, indent=2).encode(), ContentType="application/json")
        r.ok("bucket schedule manifest: added %s (backup backups/portfolio-%s/)" % (SCHED, stamp))

    r.section("2. the run")
    started = time.time()
    res = lam.invoke(FunctionName=FN, InvocationType="Event", Payload=b"{}")
    r.log("started, status %s" % res["StatusCode"])
    st = None
    for _ in range(100):
        time.sleep(10)
        try:
            h = s3.head_object(Bucket=BUCKET, Key="data/portfolio-engine/_state.json")
            if h["LastModified"].timestamp() > started:
                st = h
                break
        except Exception:  # noqa: BLE001
            pass
    logs = boto3.client("logs", region_name="us-east-1")
    time.sleep(12)
    try:
        ev = logs.filter_log_events(logGroupName="/aws/lambda/" + FN, startTime=int(started * 1000) - 5000, limit=60)["events"]
        for e in ev:
            r.log(e["message"].strip()[:900])
    except Exception as e:  # noqa: BLE001
        r.warn(str(e)[:120])
    if not check(st is not None, "the run finished and published"):
        sys.exit(1)
    for k in ("data/portfolio-engine.json", "data/portfolio-engine/weekly.json", "data/portfolio-engine/test.json", "data/portfolio-engine/rows.json", "data/portfolio-engine/history.json", "data/portfolio-engine/_state.json"):
        try:
            h = s3.head_object(Bucket=BUCKET, Key=k)
            r.log("%s %d %s" % (k, h["ContentLength"], h["LastModified"].isoformat()[:19]))
        except Exception as e:  # noqa: BLE001
            r.warn("%s %s" % (k, str(e)[:60]))
    d = json.loads(s3.get_object(Bucket=BUCKET, Key="data/portfolio-engine.json")["Body"].read())
    r.log("paths %s run %s test %s seconds %s notes %s" % (d["paths"], d["run"], d["test"], d["elapsed_seconds"], d["notes"]))
    r.log(json.dumps({g: d["goals"][g]["w"]["steady"] for g in d["goals"]}))
