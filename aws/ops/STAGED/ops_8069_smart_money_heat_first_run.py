"""ops 8069 - disclosed first run of justhodl-smart-money-heat 1.0.0 (Khalid, 2026-12-16: smart money heat maps on the
ETF holdings desk) once its deploy lands, then reads back what it wrote: the risk on / risk off read, flows by group,
the Fed Z.1 years since 1996, crowding and the boards. Asynchronous invoke, polled in S3."""
import json
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

import boto3

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

BUCKET = "justhodl-dashboard-live"
FN = "justhodl-smart-money-heat"
PUSHED = datetime(2026, 12, 16, 2, 31, 32, tzinfo=timezone.utc)
T0 = time.time()

with report("ops_8069_smart_money_heat_first_run") as r:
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
    else:
        try:
            sch = boto3.client("scheduler", region_name="us-east-1").get_schedule(Name="justhodl-smart-money-heat-daily")
            r.log("schedule %s %s" % (sch.get("ScheduleExpression"), sch.get("State")))
        except Exception as e:  # noqa: BLE001
            r.log("schedule not read: %s" % str(e)[:100])
        start = time.time()
        lam.invoke(FunctionName=FN, InvocationType="Event", Payload=b"{}")
        doc = None
        while time.time() - T0 < 50 * 60:
            try:
                h = s3.head_object(Bucket=BUCKET, Key="data/smart-money-heat.json")
                if h["LastModified"].timestamp() > start:
                    doc = json.loads(s3.get_object(Bucket=BUCKET, Key="data/smart-money-heat.json")["Body"].read())
                    break
            except Exception:  # noqa: BLE001
                pass
            time.sleep(20)
        if not doc:
            logs = boto3.client("logs", region_name="us-east-1")
            try:
                ev = logs.filter_log_events(logGroupName="/aws/lambda/" + FN, startTime=int(start * 1000) - 5000)["events"]
                for e in ev[-40:]:
                    r.log("LOG " + e["message"].strip()[:300])
            except Exception as e:  # noqa: BLE001
                r.log("no logs: %s" % str(e)[:100])
            r.fail("no document written")
        else:
            r.kv(version=doc["version"], seconds=doc["run_seconds"], as_of=doc["as_of"], period=doc["period_13f"],
                 year_ago=doc["year_ago_13f"], filers=doc["filers"], missing=",".join(doc["missing"]) or "none")
            for x in doc["risk"]:
                r.log("risk %s %s %s stocks %s bonds %s money %s usd %s" % (x["w"], x["score"], x["verdict"], x.get("stocks_pct"),
                      x.get("bonds_pct"), x.get("money_pct"), json.dumps(x.get("usd"))))
            for g in doc["groups"]:
                r.log("group %-16s n %4d aum %.0fbn w5 %.1fbn w20 %.1fbn p20 %s" % (g["group"], g["n"], g["aum"] / 1e9, g["w5"] / 1e9, g["w20"] / 1e9, g["p20"]))
            for b in doc["buckets"]:
                r.log("bucket %-16s %-36s n %4d aum %7.0fbn p5 %s p20 %s top %s" % (b["group"], b["bucket"], b["n"], b["aum"] / 1e9, b["p5"], b["p20"], b["top"]))
            for row in doc["flows_years"]:
                ys = row["years"]
                r.log("z1 %s: %d years %s..%s; last 4: %s" % (row["cls"], len(ys), ys[0]["y"] if ys else None, ys[-1]["y"] if ys else None,
                      json.dumps(ys[-4:])))
            for row in doc["flows_quarters"]:
                r.log("z1q %s %s" % (row["cls"], json.dumps(row["q"][-4:])))
            r.log("mmf weekly %s" % json.dumps(doc["mmf"]["weekly"][-3:]))
            r.log("mmf monthly %s" % json.dumps(doc["mmf"]["monthly"][-3:]))
            for k in ("stocks", "etfs"):
                for c in doc["crowd"][k][:12]:
                    r.log("crowd %s %s" % (k, json.dumps(c)))
            r.log("crowd etf_owned %s" % json.dumps(doc["crowd"]["etf_owned"][:5]))
            g = doc["crowd"]["grid"]
            r.log("grid quarters %s; first %s" % (g["quarters"], json.dumps(g["stocks"][:2])))
            for k in ("stocks", "etfs"):
                for b, rows in doc["boards"][k].items():
                    r.log("board %s %s %d: %s" % (k, b, len(rows), ", ".join("%s(%s)" % (x["t"], x["score"]) for x in rows[:10])))
            r.log("markets %d: %s" % (len(doc["markets"]), ", ".join("%s %s" % (m["id"], m["score"]) for m in doc["markets"][:12])))
            hist = json.loads(s3.get_object(Bucket=BUCKET, Key="data/smart-money-heat/history.json")["Body"].read())
            r.kv(ici_weeks=len(hist["ici_weeks"]), mmf_months=len(hist["mmf_months"]), z1_quarters=len((hist["flows_quarters"] or [{}])[0].get("q", [])),
                 h6=",".join("%s:%d" % (k, len(v)) for k, v in hist["h6_weekly"].items()) or "none", daily=len(hist["daily_buckets"]))
            r.ok("first run written")
