"""ops 13826 - third run of justhodl-theme-heat 1.0.2 (non-issuer flow jumps over a fifth of a fund dropped, Wikipedia read incrementally) (Khalid, 2026-12-21 17:33 UTC: "pick the hottest theme and etf thats
gaining momentum and atrraction and huge etf inflows ... a hearmap that would rank the etfs and stocks based on that").

  1. waits for the deploy; async retries 0; adds the daily schedule to the bucket copy of config/schedule-manifest.json
     (backup to the private bucket first; nothing else in it changes).
  2. a dry run (builds everything, writes nothing) and its summary.
  3. the real run (asynchronous invoke, polled in S3), then reads back data/theme-heat.json and logs the rule, the record,
     every theme, the top funds and stocks, coverage and what is missing.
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

NAME = "ops_13826_theme_heat_rerun2"
BUCKET, PRIV = "justhodl-dashboard-live", "justhodl-ops-private-857687956942"
FN, SCHED = "justhodl-theme-heat", "justhodl-theme-heat-daily"
DOC, HIST = "data/theme-heat.json", "data/theme-heat/history.json"
PUSHED = datetime(2026, 12, 21, 19, 5, 0, tzinfo=timezone.utc)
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
            s3.put_object(Bucket=PRIV, Key="backups/theme-heat-%s/schedule-manifest.json" % stamp, Body=raw)
            repo = json.loads((ROOT / "config/schedule-manifest.json").read_text())
            m["schedules"].append(next(x for x in repo["schedules"] if x.get("name") == SCHED))
            s3.put_object(Bucket=BUCKET, Key="config/schedule-manifest.json", Body=json.dumps(m, indent=2).encode(), ContentType="application/json")
            r.ok("bucket schedule manifest: added %s (backup backups/theme-heat-%s/)" % (SCHED, stamp))
    except Exception as e:  # noqa: BLE001
        r.warn("bucket schedule manifest not updated: %s" % str(e)[:120])

    r.section("2. dry run")
    try:
        res = lam.invoke(FunctionName=FN, InvocationType="RequestResponse", Payload=json.dumps({"dry": True}).encode())
        out = json.loads(res["Payload"].read() or b"{}")
        r.log("dry: %s" % json.dumps(out)[:6000])
        if not check(out.get("dry") is True, "dry run built the ranking"):
            sys.exit(1)
    except Exception as e:  # noqa: BLE001
        check(False, "dry run failed: %s" % str(e)[:400])
        sys.exit(1)

    r.section("3. real run")
    logs = boto3.client("logs", region_name="us-east-1")
    doc = None
    t1 = time.time()
    lam.invoke(FunctionName=FN, InvocationType="Event", Payload=b"{}")
    while time.time() - t1 < 16 * 60:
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
        for e in ev[-20:]:
            msg = e["message"].strip()
            if msg and not msg.startswith(("START", "END", "INIT_START")):
                r.log("log: %s" % msg[:900])
    except Exception as e:  # noqa: BLE001
        r.log("logs not read: %s" % str(e)[:80])
    if not check(bool(doc), "the engine wrote %s" % DOC):
        sys.exit(1)
    rec = doc["record"]
    r.log("as of %s, %s s, coverage %s" % (doc["as_of"], doc.get("elapsed_seconds"), json.dumps({k: v for k, v in doc["coverage"].items() if k != "notes"})[:1500]))
    r.log("notes %s" % json.dumps(doc["coverage"].get("notes"))[:2500])
    r.log("SUMMARY: %s" % doc["summary"])
    r.log("rule %s weights %s readership %s" % (json.dumps(rec["rule"]), json.dumps(doc["weights"]), doc["readership_weight_in_attention"]))
    r.log("set %s" % json.dumps(rec["set"]))
    r.log("judged %s verdict %s" % (json.dumps(rec["judged"]), rec["verdict"]))
    for k, v in rec["alone"].items():
        r.log("alone %s: set %s | judged %s | %s" % (k, json.dumps(v["set"]), json.dumps(v["judged"]), v["verdict"]))
    for g in rec["grid"]:
        r.log("grid %s" % json.dumps(g))
    r.log("coldest %s" % json.dumps(rec["coldest"]))
    r.log("readership %s" % json.dumps(rec["readership"])[:2500])
    r.log("inflows %s" % json.dumps(rec["inflows"]))
    r.log("benchmark %s" % json.dumps(doc["benchmark"]))
    for t in doc["themes"]:
        r.log("theme %2d %-34s %-7s heat %s (1m ago %s) %s | P %s | rel %s | vol %s%% reads %s%% | flows %s | aum %s | names %s" % (
            t["rank"], t["name"], t["kind"], t["heat"], t["heat_1m_ago"], t["state"], json.dumps(t["pillars"]), json.dumps(t["rel"]),
            t["volume_surge_pct"], t["reads_surge_pct"], json.dumps(t["flows"]), t["aum"], t["names"]))
    for e in doc["top_etfs"][:20]:
        r.log("etf %s %s heat %s %s flows %s" % (e["t"], e["theme"], e["heat"], json.dumps(e["pillars"]), json.dumps(e["flows"])))
    for s in doc["top_stocks"][:25]:
        r.log("stock %s %s heat %s %s themes %s flow_bp %s" % (s["t"], s["name"], s["heat"], json.dumps(s["pillars"]), s["themes"], s["fund_flow_20d_bp"]))
    h = body(s3, HIST)
    r.log("history spx %s..%s; semis line %s first %s fund_from %s; heat points %s" % (h["spx"][0], h["spx"][-1], len(h["themes"]["semis"]["line"]),
          h["themes"]["semis"]["line"][0], h["themes"]["semis"]["fund_from"], len(h["themes"]["semis"]["heat"])))
    for k, v in h["themes"].items():
        r.log("hist %s line %s..%s fund_from %s heat %s vol %s reads %s" % (k, v["line"][0][0] if v["line"] else None, v["line"][-1][0] if v["line"] else None,
              v["fund_from"], len(v["heat"]), len(v["vol"]), len(v["reads"])))
    check(len(doc["themes"]) >= 50, "%d themes ranked" % len(doc["themes"]))
    check(sum(1 for t in doc["themes"] if t["heat"] is not None) >= 50, "heat on most themes")
    check(h["spx"][0][0] == "1995-01", "S&P history from %s" % h["spx"][0][0])
    check(all(abs(t["flows"].get("p20") or 0) < 60 for t in doc["themes"]), "no theme with 20-day flows beyond 60% of its funds (flow jump guard)")
    check((doc.get("elapsed_seconds") or 9999) < 600, "run took %s s" % doc.get("elapsed_seconds"))
    check(rec["rule"]["volume_weight"] > 0, "attention is in the score (volume weight %s)" % rec["rule"]["volume_weight"])
    check(sum(1 for t in doc["themes"] if (t.get("reads_surge_pct") is not None)) >= 30, "Wikipedia readership on most themes")
    check(sum(1 for t in doc["themes"] if (t["flows"].get("p20") is not None)) >= 50, "inflows on most themes")
    check(all(abs((t["rel"].get("m1") or 0)) < 45 for t in doc["themes"]), "no theme with a month move against the S&P beyond 45 points (split guard)")
    check((rec["set"].get("months") or 0) >= 100, "set years tested on %s months" % rec["set"].get("months"))
    check(len(doc["top_stocks"]) >= 30, "%d stocks ranked on top board" % len(doc["top_stocks"]))
    r.kv(problems=len(fails), fails=fails[:8])
    if fails:
        sys.exit(1)
    r.ok("justhodl-theme-heat 1.0.2 published")
