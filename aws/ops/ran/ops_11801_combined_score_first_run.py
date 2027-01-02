"""ops 11801 - first run of justhodl-combined-score 1.0.0 (Khalid, 2026-12-19 14:02 UTC: "Build all six": combined score,
risk parity / HRP, Black-Litterman, trend-fund replica, earnings surprise drift, alerts when a tested signal flips).

  1. checks the deploy; async retries 0; adds the daily schedule to the bucket copy of config/schedule-manifest.json
     (backup to the private bucket first; nothing else in it changes).
  2. runs the engine (asynchronous invoke, polled in S3) and reads back data/combined-score.json, history.json, trend.json,
     earnings.json, stocks.json and data/signal-alerts.json: tools and weights, the record, today's board, the replica,
     the drift test and the signal states. The first run records the states only (no e-mail: nothing to compare with).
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

NAME = "ops_11801_combined_score_first_run"
BUCKET, PRIV = "justhodl-dashboard-live", "justhodl-ops-private-857687956942"
FN, SCHED = "justhodl-combined-score", "justhodl-combined-score-daily"
DOC = "data/combined-score.json"
PUSHED = datetime(2026, 12, 19, 14, 30, 0, tzinfo=timezone.utc)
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
            s3.put_object(Bucket=PRIV, Key="backups/combined-score-%s/schedule-manifest.json" % stamp, Body=raw)
            repo = json.loads((ROOT / "config/schedule-manifest.json").read_text())
            m["schedules"].append(next(x for x in repo["schedules"] if x.get("name") == SCHED))
            s3.put_object(Bucket=BUCKET, Key="config/schedule-manifest.json", Body=json.dumps(m, indent=2).encode(), ContentType="application/json")
            r.ok("bucket schedule manifest: added %s (backup backups/combined-score-%s/)" % (SCHED, stamp))
    except Exception as e:  # noqa: BLE001
        r.warn("bucket schedule manifest not updated: %s" % str(e)[:120])

    r.section("2. first run")
    logs = boto3.client("logs", region_name="us-east-1")
    doc = None
    t1 = time.time()
    lam.invoke(FunctionName=FN, InvocationType="Event", Payload=b"{}")
    while time.time() - t1 < 16 * 60:
        try:
            if s3.head_object(Bucket=BUCKET, Key=DOC)["LastModified"].timestamp() > t1:
                time.sleep(10)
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
    r.log("as of %s, last full month %s, %s s, notes %s" % (doc.get("as_of"), doc.get("last_full_month"), doc.get("elapsed_seconds"), json.dumps(doc.get("notes"))))
    for t in doc.get("tools") or []:
        r.log("tool %-7s w %.3f  t 1996-2010 %s  t 2011+ %s  %s" % (t["id"], t["w"], t["t_train"], t["t_test"], t["verdict"]))
    r.log("record: %s" % json.dumps(doc.get("record"))[:3500])
    r.log("S&P 500: %s" % json.dumps(doc.get("spx")))
    r.log("board: %s" % json.dumps([(b["id"], b["score"], b["read"]) for b in doc.get("board") or []]))
    r.log("stocks: %s" % json.dumps({k: v for k, v in (doc.get("stocks") or {}).items() if k != "top"})[:2500])
    r.log("trend: %s" % json.dumps(doc.get("trend"))[:3000])
    r.log("earnings: %s" % json.dumps(doc.get("earnings"))[:3000])
    al = body(s3, "data/signal-alerts.json")
    r.log("signals: %s" % json.dumps([(x["id"], x["state"], x["text"]) for x in al.get("states") or []]))
    hist = body(s3, "data/combined-score/history.json")
    spx = (hist.get("assets") or {}).get("SPY") or []
    r.log("history: %d markets, SPY %d months %s..%s" % (len(hist.get("assets") or {}), len(spx), spx[0] if spx else None, spx[-1] if spx else None))
    check((doc.get("board") or [{}])[0].get("id") == "SPY", "S&P 500 first on the board")
    check(len(doc.get("board") or []) >= 45, "%d markets scored" % len(doc.get("board") or []))
    check(bool(spx) and spx[0][0] <= "1996-01", "S&P 500 score history from 1996")
    check(len((doc.get("stocks") or {}).get("top") or []) >= 20, "stock reads published")
    check((doc.get("earnings") or {}).get("reports", 0) > 30000, "earnings drift test on %s reports" % (doc.get("earnings") or {}).get("reports"))
    check(bool((doc.get("trend") or {}).get("replica")), "trend-fund replica record")
    check(len(al.get("states") or []) == 9, "nine signal states recorded")
    r.kv(problems=len(fails), fails=fails[:8])
    if fails:
        sys.exit(1)
    r.ok("justhodl-combined-score first run published")
