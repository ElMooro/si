"""ops 8171 - first run of justhodl-carry-trade 1.0.0 (Khalid, 2026-12-16: an engine, page and heat map that tracks carry
trade worldwide, whether it is fueling liquidity into global markets or unwinding and draining it, with close attention to
what leads to unwinds).

Waits for the deploy, adds the new daily schedule to the bucket copy of config/schedule-manifest.json (backed up to the
private bucket first; nothing else in it changes), runs the engine once without a graded signal (asynchronous invoke,
polled in S3) and reads back what it wrote: every input and how far back it goes, today's read and the unwind gauge's
record."""
import json
import sys
import time
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

import boto3

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

BUCKET = "justhodl-dashboard-live"
PRIV = "justhodl-ops-private-857687956942"
FN = "justhodl-carry-trade"
SCHED = "justhodl-carry-trade-daily"
PUSHED = datetime(2026, 12, 16, 5, 25, 0, tzinfo=timezone.utc)
DOC = "data/carry-trade.json"
T0 = time.time()

with report("ops_8171_carry_trade_first_run") as r:
    lam = boto3.client("lambda", region_name="us-east-1")
    s3 = boto3.client("s3", region_name="us-east-1")
    ready = False
    while time.time() - T0 < 30 * 60:
        try:
            cfg = lam.get_function(FunctionName=FN)["Configuration"]
            at = datetime.strptime(cfg["LastModified"][:19], "%Y-%m-%dT%H:%M:%S").replace(tzinfo=timezone.utc)
            if at > PUSHED and cfg.get("State") == "Active" and cfg.get("LastUpdateStatus") in (None, "Successful"):
                r.log("deployed %s, %s MB, %s s" % (cfg["LastModified"], cfg.get("MemorySize"), cfg.get("Timeout")))
                ready = True
                break
        except lam.exceptions.ResourceNotFoundException:
            pass
        time.sleep(30)
    if not ready:
        r.fail("not deployed within 30 minutes")
        sys.exit(1)
    try:
        sch = boto3.client("scheduler", region_name="us-east-1").get_schedule(Name=SCHED)
        r.log("schedule %s %s" % (sch.get("ScheduleExpression"), sch.get("State")))
    except Exception as e:  # noqa: BLE001
        r.warn("schedule not read: %s" % str(e)[:100])
    # bucket copy of the schedule manifest: add this one schedule
    try:
        raw = s3.get_object(Bucket=BUCKET, Key="config/schedule-manifest.json")["Body"].read()
        m = json.loads(raw)
        names = {x.get("name") for x in m.get("schedules") or []}
        if SCHED in names:
            r.ok("bucket schedule manifest already lists %s" % SCHED)
        else:
            stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
            s3.put_object(Bucket=PRIV, Key="backups/carry-trade-%s/schedule-manifest.json" % stamp, Body=raw)
            repo = json.loads((ROOT / "config/schedule-manifest.json").read_text())
            entry = next(x for x in repo["schedules"] if x.get("name") == SCHED)
            m["schedules"].append(entry)
            s3.put_object(Bucket=BUCKET, Key="config/schedule-manifest.json", Body=json.dumps(m, indent=2).encode(),
                          ContentType="application/json")
            r.ok("bucket schedule manifest: added %s (backup backups/carry-trade-%s/ in the private bucket)" % (SCHED, stamp))
    except Exception as e:  # noqa: BLE001
        r.warn("bucket schedule manifest not updated: %s" % str(e)[:120])
    start = time.time()
    lam.invoke(FunctionName=FN, InvocationType="Event", Payload=b'{"no_signal": true}')
    doc = None
    while time.time() - T0 < 55 * 60:
        try:
            h = s3.head_object(Bucket=BUCKET, Key=DOC)
            if h["LastModified"].timestamp() > start:
                doc = json.loads(s3.get_object(Bucket=BUCKET, Key=DOC)["Body"].read())
                break
        except Exception:  # noqa: BLE001
            pass
        time.sleep(20)
    logs = boto3.client("logs", region_name="us-east-1")
    try:
        ev = logs.filter_log_events(logGroupName="/aws/lambda/" + FN, startTime=int(start * 1000) - 5000)["events"]
        for e in ev[-60:]:
            msg = e["message"].strip()
            if msg and not msg.startswith(("START", "END", "REPORT")):
                r.log("log: " + msg[:600])
            elif msg.startswith("REPORT"):
                r.log(msg[:300])
    except Exception as e:  # noqa: BLE001
        r.log("logs not read: %s" % str(e)[:80])
    if not doc:
        r.fail("no new data/carry-trade.json within the wait")
        sys.exit(1)
    r.heading("today")
    r.log(json.dumps(doc["now"])[:1500])
    r.heading("unwind gauge record")
    t = doc["test"]
    r.log("threshold %s, weights %s" % (t["threshold"], json.dumps(t["weights"])))
    for k in ("train", "test", "all"):
        e = dict(t[k])
        r.log("%s: %s" % (k, json.dumps(e)[:900]))
    r.heading("triggers now")
    for x in doc["triggers"]:
        r.log("%s rank %s (%s) weight %s train %s test %s" % (x["id"], x["rank"], x["text"], x["weight"], x["train"], x["test"]))
    r.heading("episodes")
    for e in doc["episodes"]:
        r.log(json.dumps(e))
    r.heading("baskets")
    for b in doc["baskets"]:
        r.log("%s: %s carry %s vol %s 1m %s 3m %s 1y %s first %s" % (b["id"], b["longs"], b["carry_pct"], b["vol_pct"], b["r1m_pct"], b["r3m_pct"], b["r1y_pct"], b["first"]))
    r.heading("sources")
    for grp, v in doc["sources"].items():
        for k, x in (v or {}).items():
            r.log("%s %s: %s" % (grp, k, json.dumps(x)))
    r.heading("market test")
    for m in doc["market_test"]:
        r.log(json.dumps(m)[:700])
    for key in ("data/carry-trade.json", "data/carry-trade/history.json", "data/carry-trade/_cache.json.gz"):
        try:
            with urllib.request.urlopen("https://%s.s3.amazonaws.com/%s" % (BUCKET, key), timeout=30) as resp:
                r.log("public %s: %s, %d bytes" % (key, resp.status, len(resp.read())))
        except Exception as e:  # noqa: BLE001
            r.log("public %s: %s" % (key, str(e)[:80]))
    r.ok("ran in %.0f s" % (time.time() - start))
