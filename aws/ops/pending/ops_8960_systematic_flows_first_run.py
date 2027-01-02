"""ops 8960 - first run of justhodl-systematic-flows 1.0.0 (Khalid, 2026-12-17: "I like these build all of them";
this engine covers CTA trend positioning, vol-control and risk-parity exposure, and the systematic flow calendar).

Waits for the deploy, adds the new daily schedule to the bucket copy of config/schedule-manifest.json (backed up to the
private bucket first; nothing else in it changes), checks the Fed Z.1 pension series titles, runs the engine once
without a graded signal (asynchronous invoke, polled in S3) and reads back what it wrote."""
import json
import sys
import time
import urllib.parse
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

import boto3

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
from ops_report import report  # noqa: E402

BUCKET = "justhodl-dashboard-live"
PRIV = "justhodl-ops-private-857687956942"
FN = "justhodl-systematic-flows"
SCHED = "justhodl-systematic-flows-daily"
PUSHED = datetime(2026, 12, 17, 5, 20, 0, tzinfo=timezone.utc)
DOC = "data/systematic-flows.json"
T0 = time.time()
Z1 = ["BOGZ1FL574090005Q", "BOGZ1FL224090005Q", "BOGZ1LM573064105Q", "BOGZ1LM223064105Q", "BOGZ1FL573064105Q",
      "BOGZ1FL223064105Q", "BOGZ1FL594090005Q", "BOGZ1LM593064105Q", "BOGZ1FL574090045Q", "BOGZ1FL224090045Q",
      "BOGZ1LM574090005Q", "BOGZ1FL573064105A", "BOGZ1FL344090005Q"]

with report("ops_8960_systematic_flows_first_run") as r:
    lam = boto3.client("lambda", region_name="us-east-1")
    s3 = boto3.client("s3", region_name="us-east-1")
    r.heading("Fed Z.1 pension series")
    try:
        from managed_secret import managed_secret
        key = managed_secret(("FRED_API_KEY", "FRED_KEY"), ("/justhodl/fred/api-key",))
        for sid in Z1:
            try:
                j = json.loads(urllib.request.urlopen("https://api.stlouisfed.org/fred/series?" + urllib.parse.urlencode(
                    {"series_id": sid, "api_key": key, "file_type": "json"}), timeout=30).read())
                s = (j.get("seriess") or [{}])[0]
                o = json.loads(urllib.request.urlopen("https://api.stlouisfed.org/fred/series/observations?" + urllib.parse.urlencode(
                    {"series_id": sid, "api_key": key, "file_type": "json", "sort_order": "desc", "limit": 1}), timeout=30).read())
                last = (o.get("observations") or [{}])[0]
                r.log("%s: %s | %s | last %s %s" % (sid, s.get("title"), s.get("units"), last.get("date"), last.get("value")))
            except Exception as e:  # noqa: BLE001
                r.log("%s: %s" % (sid, str(e)[:60]))
    except Exception as e:  # noqa: BLE001
        r.warn("FRED probe not run: %s" % str(e)[:80])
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
        sys.exit(1)
    try:
        sch = boto3.client("scheduler", region_name="us-east-1").get_schedule(Name=SCHED)
        r.log("schedule %s %s" % (sch.get("ScheduleExpression"), sch.get("State")))
    except Exception as e:  # noqa: BLE001
        r.warn("schedule not read: %s" % str(e)[:100])
    try:
        raw = s3.get_object(Bucket=BUCKET, Key="config/schedule-manifest.json")["Body"].read()
        m = json.loads(raw)
        names = {x.get("name") for x in m.get("schedules") or []}
        if SCHED in names:
            r.ok("bucket schedule manifest already lists %s" % SCHED)
        else:
            stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
            s3.put_object(Bucket=PRIV, Key="backups/systematic-flows-%s/schedule-manifest.json" % stamp, Body=raw)
            repo = json.loads((ROOT / "config/schedule-manifest.json").read_text())
            entry = next(x for x in repo["schedules"] if x.get("name") == SCHED)
            m["schedules"].append(entry)
            s3.put_object(Bucket=BUCKET, Key="config/schedule-manifest.json", Body=json.dumps(m, indent=2).encode(),
                          ContentType="application/json")
            r.ok("bucket schedule manifest: added %s (backup backups/systematic-flows-%s/ in the private bucket)" % (SCHED, stamp))
    except Exception as e:  # noqa: BLE001
        r.warn("bucket schedule manifest not updated: %s" % str(e)[:120])
    start = time.time()
    lam.invoke(FunctionName=FN, InvocationType="Event", Payload=b'{"no_signal": true}')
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
        for e in ev[-80:]:
            msg = e["message"].strip()
            if msg and not msg.startswith(("START", "END", "REPORT")):
                r.log("log: " + msg[:1500])
            elif msg.startswith("REPORT"):
                r.log(msg[:300])
    except Exception as e:  # noqa: BLE001
        r.log("logs not read: %s" % str(e)[:80])
    if not doc:
        r.fail("no new %s within the wait" % DOC)
        sys.exit(1)
    r.heading("lead")
    r.log(json.dumps(doc["lead"])[:2000])
    r.heading("CTA markets")
    for m in doc["cta"]["markets"]:
        r.log("%s %s pos %s (1w %s, 1m %s) %s $%sbn full $%sbn vol %s%% flip %s first %s cftc %s" % (
            m["id"], m["date"], m["pos"], m["pos_1w"], m["pos_1m"], m["state"], m["notional_bn"], m["full_bn"], m["vol_pct"],
            json.dumps(m.get("flip")), m["first"], json.dumps(m.get("cftc"))))
    r.log("classes " + json.dumps(doc["cta"]["classes"]))
    r.log("scale %s model %s" % (doc["cta"]["scale_k"], json.dumps(doc["cta"]["model"])[:800]))
    r.log("trend fund check " + json.dumps(doc["cta"]["fund_check"]))
    r.heading("vol control and risk parity")
    r.log(json.dumps(doc["vol_control"])[:1500])
    r.log(json.dumps(doc["risk_parity"])[:2000])
    r.log("risk parity fund check " + json.dumps(doc["rp_check"]))
    r.heading("calendar")
    for e in doc["calendar"]["events"]:
        r.log(json.dumps(e)[:400])
    r.log("buyback now %s, total %s, companies %s" % (json.dumps((doc["calendar"]["buyback"] or {}).get("now")),
          (doc["calendar"]["buyback"] or {}).get("total_bn"), (doc["calendar"]["buyback"] or {}).get("companies")))
    r.log("pension " + json.dumps(doc["calendar"]["pension"])[:800])
    r.log("index funds " + json.dumps({k: (v["aum_bn"], v["funds"]) for k, v in doc["calendar"]["index_funds"].items()}))
    r.heading("sources")
    for k, v in sorted(doc["sources"]["inputs"].items()):
        r.log("%s: %s" % (k, json.dumps(v)))
    r.log("options " + json.dumps(doc["sources"]["options"]))
    for key in (DOC, "data/systematic-flows/history.json", "data/systematic-flows/_cache.json.gz"):
        try:
            with urllib.request.urlopen("https://%s.s3.amazonaws.com/%s" % (BUCKET, key), timeout=30) as resp:
                r.log("public %s: %s, %d bytes" % (key, resp.status, len(resp.read())))
        except Exception as e:  # noqa: BLE001
            r.log("public %s: %s" % (key, str(e)[:80]))
    r.ok("ran in %.0f s, engine %s s" % (time.time() - start, doc.get("run_seconds")))
