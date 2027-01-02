"""ops 8133 - rerun of justhodl-smart-money-reads 1.0.2 (rougher verdict) (Khalid, 2026-12-16: risk on / risk off, panic,
capitulation, extreme fear, extreme bullish / bearish, caution from smart money data, now and for the weeks ahead).

Waits for the deploy, adds the new daily schedule to the bucket copy of config/schedule-manifest.json (the bucket copy
is backed up to the private bucket first; nothing else in it changes), runs the engine once (asynchronous invoke,
polled in S3) and reads back what it wrote: sources and how far back each goes, today's mood and reads, the weeks-ahead
read and every read's record since 1996. Checks the public files answer a stranger."""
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
FN = "justhodl-smart-money-reads"
SCHED = "justhodl-smart-money-reads-daily"
PUSHED = datetime(2026, 12, 16, 4, 31, 0, tzinfo=timezone.utc)
DOC = "data/smart-money-reads.json"
T0 = time.time()

with report("ops_8133_smart_money_reads_rerun2") as r:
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
    # bucket copy of the schedule manifest: add this one schedule
    try:
        raw = s3.get_object(Bucket=BUCKET, Key="config/schedule-manifest.json")["Body"].read()
        m = json.loads(raw)
        names = {x.get("name") for x in m.get("schedules") or []}
        if SCHED in names:
            r.ok("bucket schedule manifest already lists %s" % SCHED)
        else:
            stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
            s3.put_object(Bucket=PRIV, Key="backups/smart-money-reads-%s/schedule-manifest.json" % stamp, Body=raw)
            repo = json.loads((ROOT / "config/schedule-manifest.json").read_text())
            entry = next(x for x in repo["schedules"] if x.get("name") == SCHED)
            m["schedules"].append(entry)
            s3.put_object(Bucket=BUCKET, Key="config/schedule-manifest.json", Body=json.dumps(m, indent=2).encode(),
                          ContentType="application/json")
            r.ok("bucket schedule manifest: added %s (backup backups/smart-money-reads-%s/ in the private bucket)" % (SCHED, stamp))
    except Exception as e:  # noqa: BLE001
        r.warn("bucket schedule manifest not updated: %s" % str(e)[:120])
    start = time.time()
    lam.invoke(FunctionName=FN, InvocationType="Event", Payload=b"{}")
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
        for e in ev[-40:]:
            msg = e["message"].strip()
            if msg and not msg.startswith(("START", "END", "REPORT")):
                r.log("log: " + msg[:400])
    except Exception as e:  # noqa: BLE001
        r.log("logs not read: %s" % str(e)[:80])
    if not doc:
        r.fail("no document within the wait")
        raise SystemExit(0)
    r.ok("wrote %s, as of %s, S&P close %s, run %s s" % (DOC, doc["as_of"], doc["spx_last_close"], doc["run_seconds"]))
    for k, v in doc["sources"]["prices"].items():
        r.log("price %s: %s, %s to %s (%s days)" % (k, v["source"], v["first"], v["last"], v["days"]))
    for k, v in doc["sources"]["fred"].items():
        r.log("fred %s: %s, %s to %s (%s)" % (k, v["source"], v["first"], v["last"], v["points"]))
    r.log("margin %s; cftc %s" % (json.dumps(doc["sources"]["margin"]), json.dumps(doc["sources"]["cftc"])))
    n = doc["now"]
    r.log("NOW week %s: mood %s (4w ago %s), fear %s, crowd %s, active %s, warnings %s" % (n["week"], n["mood"], n["mood_4w_ago"], n["fear"], n["crowd"], n["active"], n["warnings"]))
    r.log("NOW S&P from high %s%%, vs 40w avg %s%%, margin yoy %s%%, spec %s, lev %s, am %s" % (n["spx_dd_pct"], n["spx_trend_pct"], n["margin_yoy_pct"], n["spec_net_pct"], n["lev_net_pct"], n["am_net_pct"]))
    for g in n["gauges"]:
        r.log("gauge %s: %s%s pct %s fear %s" % (g["label"], g["value"], g["unit"], g["pct"], g["fear"]))
    r.log("OUTLOOK %s" % json.dumps(doc["outlook"]))
    if doc.get("analogs"):
        r.log("ANALOGS %s; closest %s" % (json.dumps(doc["analogs"]["stats"]["w13"]), ", ".join("%s (%s, 13w %s%%)" % (c["week"], c["distance"], c["spx13"]) for c in doc["analogs"]["closest"])))
    b = doc["baseline"]["S&P 500"]
    r.log("BASELINE since %s: 4w %s, 13w %s (up %s%%), 26w %s, drop odds %s" % (doc["baseline"]["from"], b["w4"]["avg"], b["w13"]["avg"], b["w13"]["up"], b["w26"]["avg"], b["drop13"]["odds10"]))
    for rd in doc["reads"]:
        t = rd["test"]
        s = t["assets"].get("S&P 500", {})
        r.log("READ %-16s on=%s str=%s edge=%s | weeks %s eps %s share %s%% from %s | 4w %s 13w %s (up %s) 26w %s 52w %s drop %s odds %s | halves %s | other13 %s" % (
            rd["id"], rd["on"], rd["strength"], rd["edge"], t["weeks"], t["episodes"], t["share"], t["first_judged"],
            s.get("w4", {}).get("avg"), s.get("w13", {}).get("avg"), s.get("w13", {}).get("up"), s.get("w26", {}).get("avg"), s.get("w52", {}).get("avg"),
            s.get("drop13", {}).get("avg"), s.get("drop13", {}).get("odds10"), json.dumps(t["halves"]),
            {a: v["w13"]["avg"] for a, v in t["assets"].items() if a != "S&P 500"}))
    r.log("today tells: %s" % json.dumps(doc["today"]["tells"])[:1200])
    r.log("years row 2008: %s" % json.dumps(next((y for y in doc["mood_years"] if y["y"] == 2008), None)))
    for key in (DOC, "data/smart-money-reads/history.json"):
        try:
            with urllib.request.urlopen("https://%s.s3.amazonaws.com/%s" % (BUCKET, key), timeout=30) as h:
                r.ok("public %s: %s, %d bytes" % (key, h.status, len(h.read())))
        except Exception as e:  # noqa: BLE001
            r.warn("public %s: %s" % (key, str(e)[:80]))
