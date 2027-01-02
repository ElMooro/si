"""ops 11401 - first run of justhodl-pick-models 1.0.0 (Khalid, 2026-12-19 06:27 UTC: "Next batch is hedge funds and
institutional investors tools to pick up stock and etfs and different asset classes").

  1. checks the deploy; async retries 0 (a failed run waits for the next day); adds the daily schedule to the bucket copy
     of config/schedule-manifest.json (backup to the private bucket first; nothing else in it changes).
  2. runs the engine (asynchronous invoke, polled in S3) and reads back data/pick-models.json, record.json, stocks.json
     and one symbol file: verdicts, records, today's leaders, coverage.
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

NAME = "ops_11401_pick_models_first_run"
BUCKET, PRIV = "justhodl-dashboard-live", "justhodl-ops-private-857687956942"
FN, SCHED = "justhodl-pick-models", "justhodl-pick-models-daily"
DOC = "data/pick-models.json"
PUSHED = datetime(2026, 12, 19, 6, 49, 0, tzinfo=timezone.utc)
T0 = time.time()


def body(s3, key):
    raw = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
    return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)


with report(NAME) as r:
    import boto3
    fails = []

    def check(ok, text):
        (r.ok if ok else r.fail)(str(text)[:1500])
        if not ok:
            fails.append(str(text)[:300])
        return ok

    lam = boto3.client("lambda", region_name="us-east-1")
    s3 = boto3.client("s3", region_name="us-east-1")
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    r.section("1. deploy and schedule")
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
            s3.put_object(Bucket=PRIV, Key="backups/pick-models-%s/schedule-manifest.json" % stamp, Body=raw)
            repo = json.loads((ROOT / "config/schedule-manifest.json").read_text())
            m["schedules"].append(next(x for x in repo["schedules"] if x.get("name") == SCHED))
            s3.put_object(Bucket=BUCKET, Key="config/schedule-manifest.json", Body=json.dumps(m, indent=2).encode(), ContentType="application/json")
            r.ok("bucket schedule manifest: added %s (backup backups/pick-models-%s/ in the private bucket)" % (SCHED, stamp))
    except Exception as e:  # noqa: BLE001
        r.warn("bucket schedule manifest not updated: %s" % str(e)[:120])

    r.section("2. first run")
    logs = boto3.client("logs", region_name="us-east-1")
    doc = None
    t1 = time.time()
    lam.invoke(FunctionName=FN, InvocationType="Event", Payload=b'{"all_symbols": true}')
    while time.time() - t1 < 14 * 60:
        try:
            if s3.head_object(Bucket=BUCKET, Key=DOC)["LastModified"].timestamp() > t1:
                time.sleep(20)
                doc = body(s3, DOC)
                break
        except Exception:  # noqa: BLE001
            pass
        time.sleep(15)
    try:
        ev = logs.filter_log_events(logGroupName="/aws/lambda/" + FN, startTime=int(t1 * 1000) - 5000)["events"]
        for e in ev[-40:]:
            msg = e["message"].strip()
            if msg and not msg.startswith(("START", "END", "INIT_START")):
                r.log("log: %s" % msg[:900])
    except Exception as e:  # noqa: BLE001
        r.log("logs not read: %s" % str(e)[:80])
    if not check(bool(doc), "the engine wrote %s" % DOC):
        sys.exit(1)
    rec, full = body(s3, "data/pick-models/record.json"), body(s3, "data/pick-models/stocks.json")
    r.log("as of %s (month end %s), %s s, counts %s" % (doc.get("as_of"), doc.get("month_end"), doc.get("elapsed_seconds"), doc.get("counts")))
    for m in doc.get("models") or []:
        rr = m.get("record") or {}
        e, l = rr.get("early") or {}, rr.get("late") or {}
        r.log("%-34s %-5s early t %s ex %s | late %s vs %s, mdd %s vs %s | %s" % (m["name"], m["verdict"], e.get("t"), e.get("excess_m"),
              l.get("cagr"), l.get("cagr_all"), l.get("mdd"), l.get("mdd_all"), m.get("note")))
    r.log("blends tried: %s" % json.dumps(doc.get("blends_tried")))
    r.log("coverage: %s" % json.dumps(doc.get("coverage")))
    r.log("top stocks: %s" % json.dumps([(x["t"], x["vmq"], x["def"], x["traps"]) for x in doc.get("stocks", [])[:15]]))
    r.log("bench %s; dual momentum %s" % (json.dumps(doc.get("bench")), json.dumps({k: v for k, v in (doc.get("gem") or {}).items() if k != "history"})))
    for k in ("sector", "country", "commodity", "bond"):
        r.log("%s: %s" % (k, json.dumps([(x["k"], x.get("score"), x.get("sig")) for x in doc.get(k, [])[:6]])))
    sym = None
    try:
        sym = body(s3, "data/pick-models/s/AAPL.json")
    except Exception as e:  # noqa: BLE001
        r.log("AAPL file: %s" % type(e).__name__)
    r.log("AAPL file rows %s first %s last %s" % (len((sym or {}).get("rows") or []), ((sym or {}).get("rows") or [None])[0], ((sym or {}).get("rows") or [None])[-1]))
    check(len(doc.get("models") or []) == 17, "17 models published")
    check(len(full.get("rows") or []) >= 490, "%d current members ranked" % len(full.get("rows") or []))
    check(all(m["id"] in (rec.get("curves") or {}) for m in doc.get("models") or []), "every model has its curve and years")
    check((doc.get("bench") or {}).get("k") == "SPY", "S&P 500 benchmark row first")
    check(bool(sym) and ((sym.get("rows") or [[""]])[0][0] <= "1996-12-31"), "symbol file runs from 1996")
    r.kv(problems=len(fails), fails=fails[:8])
    if fails:
        sys.exit(1)
    r.ok("justhodl-pick-models first run published")
