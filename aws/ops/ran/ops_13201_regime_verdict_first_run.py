"""ops 13201 - first run of justhodl-regime-verdict 1.0.0 (Khalid, 2026-12-19 17:48 UTC: "consolidate all my engines to be
able to come up with one unified decision that takes all the info from various engines and process them and analyze them to come
up with one single decision for ex: risk on , risk off, inflation, deflation etc").

  1. waits for the deploy; async retries 0; adds the daily schedule to the bucket copy of config/schedule-manifest.json
     (backup to the private bucket first; nothing else in it changes).
  2. a dry run (builds everything, writes nothing) and its summary.
  3. the real run (asynchronous invoke, polled in S3), then reads back data/regime-verdict.json and history.json and logs the
     headline, every axis with its record and drivers, the risk timing record and the engines shown for context.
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

NAME = "ops_13201_regime_verdict_first_run"
BUCKET, PRIV = "justhodl-dashboard-live", "justhodl-ops-private-857687956942"
FN, SCHED = "justhodl-regime-verdict", "justhodl-regime-verdict-daily"
DOC, HIST = "data/regime-verdict.json", "data/regime-verdict/history.json"
PUSHED = datetime(2026, 12, 20, 10, 5, 0, tzinfo=timezone.utc)
T0 = time.time()


def body(s3, key):
    raw = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
    return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)


with report(NAME) as r:
    import boto3
    from botocore.config import Config
    fails = []

    def check(ok, text):
        (r.ok if ok else r.fail)(str(text)[:1500])
        if not ok:
            fails.append(str(text)[:300])
        return ok

    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=900, retries={"max_attempts": 0}))
    s3 = boto3.client("s3", region_name="us-east-1")
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    r.section("1. deploy and schedule")
    ready = False
    while time.time() - T0 < 35 * 60:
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
    try:
        raw = s3.get_object(Bucket=BUCKET, Key="config/schedule-manifest.json")["Body"].read()
        m = json.loads(raw)
        if SCHED in {x.get("name") for x in m.get("schedules") or []}:
            r.ok("bucket schedule manifest already lists %s" % SCHED)
        else:
            s3.put_object(Bucket=PRIV, Key="backups/regime-verdict-%s/schedule-manifest.json" % stamp, Body=raw)
            repo = json.loads((ROOT / "config/schedule-manifest.json").read_text())
            m["schedules"].append(next(x for x in repo["schedules"] if x.get("name") == SCHED))
            s3.put_object(Bucket=BUCKET, Key="config/schedule-manifest.json", Body=json.dumps(m, indent=2).encode(), ContentType="application/json")
            r.ok("bucket schedule manifest: added %s (backup backups/regime-verdict-%s/)" % (SCHED, stamp))
    except Exception as e:  # noqa: BLE001
        r.warn("bucket schedule manifest not updated: %s" % str(e)[:120])

    r.section("2. dry run")
    try:
        res = lam.invoke(FunctionName=FN, InvocationType="RequestResponse", Payload=json.dumps({"dry": True}).encode())
        out = json.loads(res["Payload"].read() or b"{}")
        r.log("dry: %s" % json.dumps(out)[:5000])
        if not check(out.get("dry") is True, "dry run built the desk"):
            sys.exit(1)
    except Exception as e:  # noqa: BLE001
        check(False, "dry run failed: %s" % str(e)[:400])
        sys.exit(1)

    r.section("3. real run")
    logs = boto3.client("logs", region_name="us-east-1")
    doc = None
    t1 = time.time()
    lam.invoke(FunctionName=FN, InvocationType="Event", Payload=b"{}")
    while time.time() - t1 < 12 * 60:
        try:
            if s3.head_object(Bucket=BUCKET, Key=DOC)["LastModified"].timestamp() > t1:
                time.sleep(8)
                doc = body(s3, DOC)
                break
        except Exception:  # noqa: BLE001
            pass
        time.sleep(15)
    try:
        ev = logs.filter_log_events(logGroupName="/aws/lambda/" + FN, startTime=int(t1 * 1000) - 5000)["events"]
        for e in ev[-30:]:
            msg = e["message"].strip()
            if msg and not msg.startswith(("START", "END", "INIT_START")):
                r.log("log: %s" % msg[:900])
    except Exception as e:  # noqa: BLE001
        r.log("logs not read: %s" % str(e)[:80])
    if not check(bool(doc), "the engine wrote %s" % DOC):
        sys.exit(1)
    r.log("as of %s, %s s (fetch %s s), missing %s, counts %s" % (doc.get("as_of"), doc.get("elapsed_seconds"), doc.get("fetch_seconds"),
          json.dumps(doc.get("inputs_missing")), json.dumps(doc.get("counts"))))
    r.log("HEADLINE: %s" % json.dumps(doc.get("headline")))
    for a in doc.get("axes") or []:
        r.log("axis %-9s %-22s score %s p_up %s conf %s agree %s verdict %s yoy %s | train %s | test %s | drivers %s" % (
            a["id"], a["label"], a["score"], a["p_up"], a["confidence"], a["agreement"], a["verdict"], a["year_change"],
            json.dumps(a.get("train")), json.dumps(a.get("test")), json.dumps([(d["id"], d["lean"], d["pull"]) for d in a.get("drivers") or []])))
        for g in a.get("legs") or []:
            if g.get("tested"):
                r.log("   leg %-10s w %s z %s src %s test %s" % (g["id"], g["w"], g["z"], g["source"], json.dumps(g.get("test"))))
    r.log("state: %s" % json.dumps(doc.get("state")))
    r.log("risk timing: %s" % json.dumps((doc.get("record") or {}).get("risk_timing")))
    r.log("crash odds: %s" % json.dumps((doc.get("record") or {}).get("crash_odds")))
    for e in doc.get("engines") or []:
        r.log("engine %s: %s %s" % (e["engine"], e["read"], json.dumps(e.get("lean"))))
    h = body(s3, HIST)
    ms = h["months"]
    for m in ("1996-12", "1998-09", "2000-12", "2001-09", "2007-12", "2008-10", "2009-03", "2011-08", "2015-08", "2020-03", "2020-06", "2022-06", "2023-03", ms[-2], ms[-1]):
        if m in ms:
            i = ms.index(m)
            r.log("hist %s %s" % (m, json.dumps({k: v[i] for k, v in h["axes"].items()})))
    check(len(doc.get("axes") or []) == 7, "seven axes")
    check(ms[0] == "1996-01", "history from %s" % ms[0])
    check((doc.get("counts") or {}).get("tested", 0) >= 20, "%s weighted readings" % (doc.get("counts") or {}).get("tested"))
    check(len(doc.get("engines") or []) >= 12, "%d engines shown for context" % len(doc.get("engines") or []))
    check(not [x for x in doc.get("inputs_missing") or [] if "warehouse" in x or "spx" in x], "warehouse spreads and S&P closes read")
    r.kv(problems=len(fails), fails=fails[:8])
    if fails:
        sys.exit(1)
    r.ok("justhodl-regime-verdict first run published")
