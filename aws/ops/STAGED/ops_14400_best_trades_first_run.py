"""ops 14400 - first run of justhodl-best-trades 1.0.0 (Khalid, 2026-12-21 22:02 UTC: "Build all three", idea 1: one short
list of today's best trades, picked only by methods that held up after 2010).

  1. waits for both deploys (justhodl-pick-models 1.1.0 and justhodl-best-trades); async retries 0; adds the daily schedule to
     the bucket copy of config/schedule-manifest.json (backup to the private bucket first; nothing else in it changes).
  2. runs pick models once (it writes the new data/pick-models/monthly-top.json), polled in S3.
  3. runs best trades (asynchronous, polled in S3) and logs the picks, the record and the dated picks file.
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

NAME = "ops_14400_best_trades_first_run"
BUCKET, PRIV = "justhodl-dashboard-live", "justhodl-ops-private-857687956942"
FN, PM, SCHED = "justhodl-best-trades", "justhodl-pick-models", "justhodl-best-trades-daily"
PUSHED = datetime(2026, 12, 21, 22, 20, 0, tzinfo=timezone.utc)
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

    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=120, retries={"max_attempts": 0}))
    s3 = boto3.client("s3", region_name="us-east-1")
    logs = boto3.client("logs", region_name="us-east-1")
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")

    r.section("1. deploys and schedule")
    ready = set()
    while time.time() - T0 < 35 * 60 and len(ready) < 2:
        for f in (PM, FN):
            try:
                cfg = lam.get_function(FunctionName=f)["Configuration"]
                at = datetime.strptime(cfg["LastModified"][:19], "%Y-%m-%dT%H:%M:%S").replace(tzinfo=timezone.utc)
                if at > PUSHED and cfg.get("State") == "Active" and cfg.get("LastUpdateStatus") in (None, "Successful") and f not in ready:
                    ready.add(f)
                    r.log("%s deployed %s, %s MB, %s s" % (f, cfg["LastModified"], cfg.get("MemorySize"), cfg.get("Timeout")))
            except lam.exceptions.ResourceNotFoundException:
                pass
        if len(ready) < 2:
            time.sleep(20)
    if not check(len(ready) == 2, "both engines are deployed: %s" % sorted(ready)):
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
            s3.put_object(Bucket=PRIV, Key="backups/best-trades-%s/schedule-manifest.json" % stamp, Body=raw)
            repo = json.loads((ROOT / "config/schedule-manifest.json").read_text())
            m["schedules"].append(next(x for x in repo["schedules"] if x.get("name") == SCHED))
            s3.put_object(Bucket=BUCKET, Key="config/schedule-manifest.json", Body=json.dumps(m, indent=2).encode(), ContentType="application/json")
            r.ok("bucket schedule manifest: added %s (backup backups/best-trades-%s/)" % (SCHED, stamp))
    except Exception as e:  # noqa: BLE001
        r.warn("bucket schedule manifest not updated: %s" % str(e)[:120])

    def go(fn, key, minutes, payload=b"{}"):
        t1 = time.time()
        lam.invoke(FunctionName=fn, InvocationType="Event", Payload=payload)
        doc = None
        while time.time() - t1 < minutes * 60:
            try:
                if s3.head_object(Bucket=BUCKET, Key=key)["LastModified"].timestamp() > t1 - 2:
                    doc = body(s3, key)
                    break
            except Exception:  # noqa: BLE001
                pass
            time.sleep(8)
        time.sleep(5)
        try:
            for e in logs.filter_log_events(logGroupName="/aws/lambda/" + fn, startTime=int(t1 * 1000) - 3000)["events"][-20:]:
                msg = e["message"].strip()
                if msg and not msg.startswith(("START", "END", "INIT_START")):
                    r.log("log: %s" % msg[:900])
        except Exception as e:  # noqa: BLE001
            r.log("logs not read: %s" % str(e)[:80])
        return doc

    r.section("2. pick models writes its month-end leaders")
    have = None
    try:
        have = body(s3, "data/pick-models/monthly-top.json")
    except Exception:  # noqa: BLE001
        pass
    if not have:
        st = go(PM, "data/pick-models/_state.json", 11)
        check(bool(st) and st.get("version") == "1.1.0", "pick models ran: %s" % json.dumps(st)[:600])
        have = body(s3, "data/pick-models/monthly-top.json")
    rows = have["rows"]
    check(len(rows) >= 370 and all(len(x[1]) == 10 for x in rows[12:]), "month-end leaders: %d months %s..%s, last %s" % (len(rows), rows[0][0], rows[-1][0], [x[0] for x in rows[-1][1]]))

    r.section("3. best trades")
    st = go(FN, "data/best-trades/_state.json", 11)
    if not check(bool(st), "the engine wrote its state"):
        sys.exit(1)
    d = body(s3, "data/best-trades.json")
    r.log("state %s" % json.dumps(st))
    r.log("market %s" % json.dumps(d["market"]))
    r.log("held %s" % json.dumps(d["held"]))
    r.log("S&P 500 %s" % json.dumps({k: v for k, v in d["benchmark"].items() if k != "spark"}))
    for p in d["picks"]:
        r.log("%d %s" % (p["rank"], json.dumps({k: v for k, v in p.items() if k not in ("spark", "rank")})))
    rec = d["record"]
    for k in ("early", "late", "beats_spx", "grid_beat", "rule_is_best_early", "bands", "order", "outcomes", "turnover"):
        r.log("%s %s" % (k, json.dumps(rec[k])))
    for g in rec["grid"][:6]:
        r.log("grid %s" % json.dumps(g))
    for m in d["methods"]:
        r.log("method %s may pick %s %s" % (m["id"], m["may_pick"], json.dumps(m["record"])))
    day = d["files"]["picks"].lstrip("/")
    q = body(s3, day)
    r.log("dated picks %s: %s" % (day, json.dumps(q)[:1500]))
    check(len(d["picks"]) >= 8 and all(p["px"] and p["why"] for p in d["picks"]), "%d picks, all priced and explained" % len(d["picks"]))
    check(rec["late"]["rule"]["months"] >= 190 and rec["early"]["rule"]["months"] >= 170, "record months %s + %s" % (rec["early"]["rule"]["months"], rec["late"]["rule"]["months"]))
    check(q["schema"] == "best-trades-picks.v1" and len(q["picks"]) == len(d["picks"]), "dated picks file")
    r.kv(problems=len(fails), fails=fails[:8])
    if fails:
        sys.exit(1)
    r.ok("best trades first run published")
