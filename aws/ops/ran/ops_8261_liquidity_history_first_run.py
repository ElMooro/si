"""ops 8261 - first run of justhodl-liquidity-history 1.0.0 (Khalid, 2026-12-16: improve the Liquidity page and add
visuals for easy data processing and analysis).

Waits for the deploy, adds the new daily schedule to the bucket copy of config/schedule-manifest.json (bucket copy
backed up to the private bucket first; nothing else in it changes), runs the engine once (asynchronous invoke, polled
in S3) and reads back what it wrote: the read, the driver heat map, the studies and the record each input covers.
Checks the public file answers a stranger and through the site."""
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
FN = "justhodl-liquidity-history"
SCHED = "justhodl-liquidity-history-daily"
PUSHED = datetime(2026, 12, 16, 5, 18, 0, tzinfo=timezone.utc)
DOC = "data/liquidity-history.json"
ENTRY = {"expr": "cron(35 14 * * ? *)", "group": "default", "kind": "scheduler", "name": SCHED, "state": "ENABLED", "timezone": "UTC",
         "targets": [{"arn": "arn:aws:lambda:us-east-1:857687956942:function:" + FN, "input": "{}", "path": None}]}
T0 = time.time()

with report("ops_8261_liquidity_history_first_run") as r:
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
        raise SystemExit(0)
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
            stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
            s3.put_object(Bucket=PRIV, Key="backups/liquidity-history-%s/schedule-manifest.json" % stamp, Body=raw)
            m["schedules"].append(ENTRY)
            s3.put_object(Bucket=BUCKET, Key="config/schedule-manifest.json", Body=json.dumps(m, indent=2).encode(), ContentType="application/json")
            r.ok("bucket schedule manifest: added %s (backup backups/liquidity-history-%s/)" % (SCHED, stamp))
    except Exception as e:  # noqa: BLE001
        r.warn("bucket schedule manifest not updated: %s" % str(e)[:120])
    start = time.time()
    lam.invoke(FunctionName=FN, InvocationType="Event", Payload=b"{}")
    doc = None
    while time.time() - T0 < 50 * 60:
        try:
            h = s3.head_object(Bucket=BUCKET, Key=DOC)
            if h["LastModified"].timestamp() > start:
                doc = json.loads(s3.get_object(Bucket=BUCKET, Key=DOC)["Body"].read())
                break
        except Exception:  # noqa: BLE001
            pass
        time.sleep(15)
    try:
        ev = boto3.client("logs", region_name="us-east-1").filter_log_events(logGroupName="/aws/lambda/" + FN, startTime=int(start * 1000) - 5000)["events"]
        for e in ev[-30:]:
            msg = e["message"].strip()
            if msg and not msg.startswith(("START", "END")):
                r.log("log: " + msg[:600])
    except Exception as e:  # noqa: BLE001
        r.log("logs not read: %s" % str(e)[:80])
    if not doc:
        r.fail("no document within the wait")
        raise SystemExit(0)
    r.ok("wrote %s, as of %s, %d weeks, inputs missing: %s" % (DOC, doc["as_of"], len(doc["weekly"]["weeks"]), doc.get("inputs_missing")))
    for k, v in doc["sources"].items():
        r.log("source %s: %s to %s (%s)" % (k, v["first"], v["last"], v["n"]))
    r.log("NOW " + json.dumps(doc["now"])[:1500])
    for row in doc["heat"]:
        r.log("HEAT %s (%s, level %s): %s" % (row["label"], row["as_of"], row["level"], {w: (c and (c["change"], c["adds"])) for w, c in row["cells"].items()}))
    for nm, st in doc["studies"].items():
        r.log("STUDY %s %s from %s cuts %s/%s: %s" % (nm, st.get("span"), st["from"], st["cut_low_pct"], st["cut_high_pct"],
              {g: (v["fwd_13w"]["mean_pct"], v["fwd_13w"]["up_pct"], v["fwd_26w"]["mean_pct"]) for g, v in st["groups"].items()}))
    for nm, rel in doc["relation"].items():
        r.log("REL %s: 13w %s 52w %s best lag %s (%s), last5y %s, since 2003 13w %s" % (nm, rel["corr_13w"], rel["corr_52w"], rel["best_lag_weeks"], rel["best_corr"], rel["corr_13w_last5y"], rel["since_2003"]["corr_13w"]))
    r.log("LONG %s months %s..%s base_vs_net %s" % (len(doc["long"]["months"]), doc["long"]["months"][0], doc["long"]["months"][-1], doc["long"]["base_vs_net"]))
    for url in ("https://%s.s3.amazonaws.com/%s" % (BUCKET, DOC), "https://justhodl.ai/" + DOC):
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0 JustHodl-ops"}), timeout=40) as h:
                r.ok("public %s: %s, %d bytes" % (url, h.status, len(h.read())))
        except Exception as e:  # noqa: BLE001
            r.warn("public %s: %s" % (url, str(e)[:80]))
