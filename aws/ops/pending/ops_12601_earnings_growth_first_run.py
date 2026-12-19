"""ops 12601 - first run of justhodl-earnings-growth 1.0.0 (Khalid, 2026-12-19 15:37 UTC: "Add an icon under go that tracks
different companies sp500 earnings growth or flat or dump ... whatever tools hedge funds and institutional investors use to
track that", then "Also add Dxy as indicator").

  1. waits for the deploy; async retries 0; adds the daily schedule to the bucket copy of config/schedule-manifest.json
     (backup to the private bucket first; nothing else in it changes).
  2. a dry run (builds everything, writes nothing) and its summary.
  3. the real run (asynchronous invoke, polled in S3), then reads back data/earnings-growth.json and history.json and logs
     counts, sectors, gauges, the tested record and the dollar index lead test, plus checks on the dollar index against
     known ICE closes.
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

NAME = "ops_12601_earnings_growth_first_run"
BUCKET, PRIV = "justhodl-dashboard-live", "justhodl-ops-private-857687956942"
FN, SCHED = "justhodl-earnings-growth", "justhodl-earnings-growth-daily"
DOC, HIST = "data/earnings-growth.json", "data/earnings-growth/history.json"
PUSHED = datetime(2026, 12, 19, 15, 50, 0, tzinfo=timezone.utc)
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
            s3.put_object(Bucket=PRIV, Key="backups/earnings-growth-%s/schedule-manifest.json" % stamp, Body=raw)
            repo = json.loads((ROOT / "config/schedule-manifest.json").read_text())
            m["schedules"].append(next(x for x in repo["schedules"] if x.get("name") == SCHED))
            s3.put_object(Bucket=BUCKET, Key="config/schedule-manifest.json", Body=json.dumps(m, indent=2).encode(), ContentType="application/json")
            r.ok("bucket schedule manifest: added %s (backup backups/earnings-growth-%s/)" % (SCHED, stamp))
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
    r.log("as of %s, %s s, notes %s, coverage %s" % (doc.get("as_of"), doc.get("elapsed_seconds"), json.dumps(doc.get("notes")), json.dumps(doc.get("coverage"))))
    r.log("S&P 500: %s" % json.dumps(doc.get("spx")))
    r.log("counts: %s" % json.dumps(doc.get("counts")))
    for s in doc.get("sectors") or []:
        r.log("sector %s" % json.dumps(s))
    for g in doc.get("gauges") or []:
        r.log("gauge %s" % json.dumps(g))
    r.log("buy and hold: %s" % json.dumps(doc["record"]["buy_hold"]))
    for g in doc["record"]["gauges"]:
        r.log("test %-15s p %s %s train %s test %s spread %s / %s now %s" % (g["id"], g.get("p"), g["verdict"], json.dumps(g.get("train")),
              json.dumps(g.get("test")), json.dumps(g.get("spread_train")), json.dumps(g.get("spread_test")), g.get("now")))
    r.log("dxy lead: %s" % json.dumps(doc.get("dxy_lead")))
    r.log("top companies: %s" % json.dumps([(c["t"], c.get("g"), c.get("cls")) for c in doc["companies"][:15]]))
    r.log("bottom companies: %s" % json.dumps([(c["t"], c.get("g"), c.get("cls"), c.get("why")) for c in doc["companies"][-15:]]))
    h = body(s3, HIST)
    ms, f = h["months"], h["fields"]
    for m in ("1996-01", "1998-08", "2000-12", "2001-12", "2002-12", "2008-09", "2008-12", "2009-06", "2009-12", "2015-12", "2016-06",
              "2020-06", "2021-06", "2022-09", "2023-06", "2024-12", ms[-2], ms[-1]):
        if m in ms:
            i = ms.index(m)
            r.log("hist %s %s" % (m, json.dumps({k: f[k][i] for k in ("grow", "flat", "fall", "net", "cov", "med_g", "beat", "sur",
                                                                        "rev_grow", "eps_yoy", "eps_acc", "ey", "erp", "dxy", "dxy_yoy", "margin")})))
    # ICE closes for the dollar index (month-end, rounded): the H.10-built index should sit within about 1.5 points
    known = {"2000-12": 109.1, "2008-03": 71.8, "2011-04": 73.1, "2015-03": 98.4, "2016-12": 102.2, "2020-12": 89.9, "2022-09": 112.1}
    for m, v in known.items():
        if m in ms:
            got = f["dxy"][ms.index(m)]
            (r.ok if got is not None and abs(got - v) < 2.0 else r.warn)("dollar index %s: built %s vs ICE close about %s" % (m, got, v))
    check((doc.get("counts") or {}).get("n", 0) >= 400, "%s companies classified" % (doc.get("counts") or {}).get("n"))
    check(f["net"][ms.index("1996-12")] is not None, "breadth from 1996")
    check(len(doc.get("sectors") or []) >= 10, "%d sectors" % len(doc.get("sectors") or []))
    r.kv(problems=len(fails), fails=fails[:8])
    if fails:
        sys.exit(1)
    r.ok("justhodl-earnings-growth first run published")
