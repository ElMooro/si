"""ops 13601 - first run of justhodl-buy-check 1.0.0 (Khalid, 2026-12-21 16:59 UTC: the buy checklist for any stock, ETF or asset, "at
the top it should tell me if i should.buy that stock or not based on macro and that stock and if not it should tell me why"; 17:03 UTC:
"The 2nd engine would give a list of stocks and etfs and asset classes that fit that criteria"; 17:12 / 17:13 UTC: manufacturing,
industrial production, crisis signs, unemployment).

  1. waits for the deploy; async retries 0; adds the daily schedule to the bucket copy of config/schedule-manifest.json (backup first).
  2. a dry run (reads everything, builds the market rules and their record, writes nothing) and its summary.
  3. the real run (asynchronous, polled in S3), then reads back data/buy-check.json, history.json and screener.json and logs every
     market rule today with its record, the gate's record, the asset-rule record and the screener's head.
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

NAME = "ops_13601_buy_check_first_run"
BUCKET, PRIV = "justhodl-dashboard-live", "justhodl-ops-private-857687956942"
FN, SCHED = "justhodl-buy-check", "justhodl-buy-check-daily"
DOC, HIST, SCREEN = "data/buy-check.json", "data/buy-check/history.json", "data/buy-check/screener.json"
PUSHED = datetime(2026, 12, 21, 17, 49, 0, tzinfo=timezone.utc)
T0 = time.time()


def body(s3, key):
    raw = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
    return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)


def pc(v):
    return "n/a" if v is None else "%+.1f%%" % (100 * v)


with report(NAME) as r:
    import boto3
    from botocore.config import Config
    fails = []

    def check(ok, text):
        (r.ok if ok else r.fail)(str(text)[:1500])
        if not ok:
            fails.append(str(text)[:300])
        return ok

    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=960, retries={"max_attempts": 0}))
    s3 = boto3.client("s3", region_name="us-east-1")
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    r.section("1. deploy and schedule")
    ready = False
    while time.time() - T0 < 40 * 60:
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
            s3.put_object(Bucket=PRIV, Key="backups/buy-check-%s/schedule-manifest.json" % stamp, Body=raw)
            repo = json.loads((ROOT / "config/schedule-manifest.json").read_text())
            m["schedules"].append(next(x for x in repo["schedules"] if x.get("name") == SCHED))
            s3.put_object(Bucket=BUCKET, Key="config/schedule-manifest.json", Body=json.dumps(m, indent=2).encode(), ContentType="application/json")
            r.ok("bucket schedule manifest: added %s (backup backups/buy-check-%s/)" % (SCHED, stamp))
    except Exception as e:  # noqa: BLE001
        r.warn("bucket schedule manifest not updated: %s" % str(e)[:120])

    r.section("2. dry run")
    try:
        res = lam.invoke(FunctionName=FN, InvocationType="RequestResponse", Payload=json.dumps({"dry": True}).encode())
        out = json.loads(res["Payload"].read() or b"{}")
        r.log("dry: %s" % json.dumps(out)[:8000])
        if not check(out.get("dry") is True, "dry run built the checklist"):
            sys.exit(1)
    except Exception as e:  # noqa: BLE001
        check(False, "dry run failed: %s" % str(e)[:600])
        sys.exit(1)

    r.section("3. real run")
    logs = boto3.client("logs", region_name="us-east-1")
    doc = None
    t1 = time.time()
    lam.invoke(FunctionName=FN, InvocationType="Event", Payload=json.dumps({"full": True}).encode())
    while time.time() - t1 < 17 * 60:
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
        for e in ev[-40:]:
            msg = e["message"].strip()
            if msg and not msg.startswith(("START", "END", "INIT_START")):
                r.log("log: %s" % msg[:1200])
    except Exception as e:  # noqa: BLE001
        r.log("logs not read: %s" % str(e)[:80])
    if not check(bool(doc), "the engine wrote %s" % DOC):
        sys.exit(1)
    g = doc["macro"]["gate"]
    r.log("as of %s, %s s (fetch %s s); gate %s" % (doc.get("as_of"), doc.get("elapsed_seconds"), doc.get("fetch_seconds"), json.dumps(g)))
    r.log("inputs missing: %s" % json.dumps(doc.get("inputs_missing"))[:3000])
    for x in doc["macro"]["rules"]:
        rec = x.get("record") or {}
        L, E = rec.get("late") or {}, rec.get("early") or {}
        r.log("rule %-7s %-5s %s | record %s from %s pass %.0f%% | late pass %s/%s fail %s/%s dd %s vs %s | early pass %s fail %s" % (
            x["id"], x["ok"], x["why"][:400], rec.get("verdict"), rec.get("from"), 100 * (x.get("pass_share") or 0),
            pc((L.get("pass") or {}).get("r13")), (L.get("pass") or {}).get("weeks"), pc((L.get("fail") or {}).get("r13")), (L.get("fail") or {}).get("weeks"),
            pc((L.get("pass") or {}).get("dd13")), pc((L.get("fail") or {}).get("dd13")), pc((E.get("pass") or {}).get("r13")), pc((E.get("fail") or {}).get("r13"))))
    gr = doc["record"]["macro"].get("gate") or {}
    r.log("GATE record: %s" % json.dumps(gr)[:3000])
    r.log("ASSET record (%s): %s" % (doc["record"].get("asset_built"), json.dumps(doc["record"].get("asset"))[:3000]))
    sc = body(s3, SCREEN)
    r.log("SCREENER head: %s" % json.dumps(sc.get("head"))[:3000])
    r.log("screener notes: %s" % json.dumps(sc.get("notes"))[:1500])
    r.log("sectors: %s" % json.dumps(sc.get("sectors"))[:2000])
    for row in sc["rows"][:25]:
        r.log("row %-10s %-6s %-22s pass %s fail %s unk %s fits %s ath %s ok %s" % (row["sym"], row["kind"], str(row.get("sector"))[:22], row["pass"], row["fail"], row["unknown"],
              row["fits_known"], row.get("from_ath"), json.dumps(row["ok"])))
    h = body(s3, HIST)
    r.log("history %s weeks from %s to %s; gate open %d weeks" % (len(h["dates"]), h["dates"][0], h["dates"][-1], sum(h["gate"])))
    for k, v in h["rules"].items():
        r.log("hist %-7s readable %d pass %d" % (k, sum(1 for x in v if x is not None), sum(1 for x in v if x == 1)))
    check(len(doc["macro"]["rules"]) == 17, "%d market rules" % len(doc["macro"]["rules"]))
    check(h["dates"][0] == "1996-01-05", "history from %s" % h["dates"][0])
    check(sum(1 for x in doc["macro"]["rules"] if x["ok"] is not None) >= 14, "at least 14 market rules readable today")
    check(sc["head"]["stocks"] >= 1000, "%s stocks screened" % sc["head"]["stocks"])
    check(sc["rows"][0]["sym"] in ("^GSPC", "SPY"), "S&P 500 first in the screener (%s)" % sc["rows"][0]["sym"])
    check(bool(doc["record"].get("asset")), "asset-rule record built")
    r.kv(problems=len(fails), fails=fails[:8])
    if fails:
        sys.exit(1)
    r.ok("justhodl-buy-check first run published")
