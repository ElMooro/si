"""ops 10942 - first run of justhodl-quant-tools 1.0.0 (Khalid, 2026-12-19: "Test and add all 8").

  1. checks the deploy; async retries 0 (a failed run waits for the next day); adds the daily schedule to the bucket copy
     of config/schedule-manifest.json (backup to the private bucket first; nothing else in it changes).
  2. runs the engine (asynchronous invoke, polled in S3) and reads back data/quant-tools.json, history.json, regime.json,
     carry.json: coverage, S&P 500 reading, regime now, live records of the regime rule, momentum portfolio, carry basket.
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

NAME = "ops_10942_quant_tools_first_run"
BUCKET, PRIV = "justhodl-dashboard-live", "justhodl-ops-private-857687956942"
FN, SCHED = "justhodl-quant-tools", "justhodl-quant-tools-daily"
DOC = "data/quant-tools.json"
PUSHED = datetime(2026, 12, 19, 2, 50, 0, tzinfo=timezone.utc)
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
            s3.put_object(Bucket=PRIV, Key="backups/quant-tools-%s/schedule-manifest.json" % stamp, Body=raw)
            repo = json.loads((ROOT / "config/schedule-manifest.json").read_text())
            m["schedules"].append(next(x for x in repo["schedules"] if x.get("name") == SCHED))
            s3.put_object(Bucket=BUCKET, Key="config/schedule-manifest.json", Body=json.dumps(m, indent=2).encode(), ContentType="application/json")
            r.ok("bucket schedule manifest: added %s (backup backups/quant-tools-%s/ in the private bucket)" % (SCHED, stamp))
    except Exception as e:  # noqa: BLE001
        r.warn("bucket schedule manifest not updated: %s" % str(e)[:120])

    r.section("2. first run")
    logs = boto3.client("logs", region_name="us-east-1")
    doc = None
    t1 = time.time()
    lam.invoke(FunctionName=FN, InvocationType="Event", Payload=b"{}")
    while time.time() - t1 < 14 * 60:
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
    hist, reg, car = body(s3, "data/quant-tools/history.json"), body(s3, "data/quant-tools/regime.json"), body(s3, "data/quant-tools/carry.json")
    cov = doc.get("coverage") or {}
    r.log("as of %s, %s s, board %s of %s, notes %s, input notes %s" % (doc.get("as_of"), doc.get("elapsed_seconds"), cov.get("board"), cov.get("of"),
                                                                       json.dumps(cov.get("notes")), json.dumps(cov.get("input_notes"))[:800]))
    r.log("tsmom markets %d: %s" % (len(cov.get("tsmom_markets") or []), cov.get("tsmom_markets")))
    b0 = (doc.get("board") or [{}])[0]
    r.log("first row: %s" % json.dumps(b0)[:1500])
    r.log("regime now: %s; model %s" % (json.dumps((doc.get("regime") or {}).get("now")), json.dumps((doc.get("regime") or {}).get("model"))[:600]))
    r.log("regime rule record (live): %s" % json.dumps((doc.get("regime") or {}).get("record_live")))
    mp = doc.get("momentum_portfolio") or {}
    r.log("momentum portfolio record (live): %s; positions %s" % (json.dumps(mp.get("record_live")), json.dumps(mp.get("positions", [])[:8])))
    cb = (doc.get("carry") or {}).get("basket") or {}
    r.log("carry basket record (live): %s; now %s; bonds %s" % (json.dumps(cb.get("record_live")), json.dumps(cb.get("now", [])[:14]), json.dumps((doc.get("carry") or {}).get("bonds"))))
    r.log("regime table first rows: %s" % json.dumps((doc.get("regime_table") or [])[:4])[:1200])
    r.log("history: spx weeks %d from %s; regime weeks %d; momentum months %d; carry months %d" % (
        len((hist.get("spx") or {}).get("d") or []), ((hist.get("spx") or {}).get("d") or [""])[0], len((hist.get("regime") or {}).get("d") or []),
        len(hist.get("momentum_portfolio") or []), len(hist.get("carry_basket") or [])))
    r.log("regime file days %d from %s to %s; carry file gaps %s, term months %d" % (len(reg.get("d") or []), (reg.get("d") or [""])[0], (reg.get("d") or [""])[-1],
                                                                                   sorted((car.get("gap") or {}).keys()), len(car.get("term") or [])))
    check(b0.get("id") == "SPY", "S&P 500 first on the board")
    check((cov.get("board") or 0) >= 38, "at least 38 of %s markets on the board (%s)" % (cov.get("of"), cov.get("board")))
    check((reg.get("d") or ["9999"])[0] <= "1996-01-03" and (reg.get("d") or [""])[-1] >= "2026-12-15", "regime file runs 1996 to this week")
    check(len(cov.get("tsmom_markets") or []) >= 28, "momentum portfolio has 28+ markets")
    r.kv(problems=len(fails), fails=fails[:8])
    if fails:
        sys.exit(1)
    r.ok("justhodl-quant-tools first run published")
