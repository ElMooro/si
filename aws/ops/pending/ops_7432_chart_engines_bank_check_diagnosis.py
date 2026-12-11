#!/usr/bin/env python3
"""ops 7432 - read-only diagnosis for audit fix 5 (Khalid, 2026-12-11; engine audit item 6: daily equity charts stop
when the price bank is one day behind). Reads, changes nothing:
  - the Polygon EOD bank manifest and SPY's banked tail
  - the last 6 days of logs of justhodl-campaign-scan, justhodl-stock-volatility, justhodl-sector-rotation
  - their schedules and the bank's fold schedule
  - the age of their published documents"""
from pathlib import Path
import gzip
import json
import sys
import time
from datetime import datetime, timezone

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report

BUCKET = "justhodl-dashboard-live"
MAN = "data/warm/polygon-full/eod/manifest.json"
ENGINES = ["justhodl-campaign-scan", "justhodl-stock-volatility", "justhodl-sector-rotation"]
DOCS = ["data/campaign-scan.json", "data/stock-volatility.json", "data/sector-rotation.json"]


def main():
    import boto3
    s3 = boto3.client("s3", region_name="us-east-1")
    logs = boto3.client("logs", region_name="us-east-1")
    sch = boto3.client("scheduler", region_name="us-east-1")
    ev = boto3.client("events", region_name="us-east-1")
    lam = boto3.client("lambda", region_name="us-east-1")
    fails = []
    with report("ops_7432_chart_engines_bank_check_diagnosis") as r:
        r.heading("7432 - chart engines and the bank's one-day check (read-only)")
        r.section("bank manifest")
        o = s3.get_object(Bucket=BUCKET, Key=MAN)
        man = json.loads(o["Body"].read())
        r.log("manifest LastModified=%s keys=%s" % (o["LastModified"].isoformat(), sorted(man.keys())[:30]))
        r.log("manifest: %s" % json.dumps({k: v for k, v in man.items() if not isinstance(v, (list, dict))}, default=str)[:1500])
        for key in list(man.keys()):
            if isinstance(man[key], dict) and len(man[key]) < 30:
                r.log("manifest.%s = %s" % (key, json.dumps(man[key], default=str)[:600]))
        # SPY tail
        import importlib.util
        spec = importlib.util.spec_from_file_location("cs", ROOT / "aws/lambdas/justhodl-campaign-scan/source/lambda_function.py")
        try:
            sys.path.insert(0, str(ROOT / "aws/shared"))
            sys.path.insert(0, str(ROOT / "aws/lambdas/justhodl-campaign-scan/source"))
            cs = importlib.util.module_from_spec(spec)
            spec.loader.exec_module(cs)
            bars = cs.read_bars(s3, "SPY")
            r.log("SPY banked tail: %s" % [b["date"] for b in bars[-5:]])
            hk = cs.bank_key("SPY")
            h = s3.head_object(Bucket=BUCKET, Key=hk)
            r.log("SPY bank key %s LastModified=%s" % (hk, h["LastModified"].isoformat()))
            for t in ("AAPL", "MSFT", "XLK"):
                b = cs.read_bars(s3, t)
                r.log("%s tail: %s" % (t, [x["date"] for x in b[-3:]]))
        except Exception as e:
            r.log("SPY read failed: %r" % e)
        r.section("documents")
        for k in DOCS:
            try:
                h = s3.head_object(Bucket=BUCKET, Key=k)
                r.log("%s LastModified=%s" % (k, h["LastModified"].isoformat()))
            except Exception as e:
                r.log("%s: %r" % (k, e))
        r.section("schedules")
        try:
            for page in sch.get_paginator("list_schedules").paginate():
                for s in page["Schedules"]:
                    n = s["Name"]
                    if any(x in n for x in ("campaign-scan", "stock-volatility", "sector-rotation", "polygon-full", "polygon-eod", "polygon-bank")):
                        d = sch.get_schedule(Name=n, GroupName=s.get("GroupName", "default"))
                        r.log("scheduler %s: %s %s state=%s target=%s" % (n, d.get("ScheduleExpression"), d.get("ScheduleExpressionTimezone"), d.get("State"), d["Target"]["Arn"].split(":")[-1]))
        except Exception as e:
            r.log("scheduler list: %r" % e)
        try:
            for page in ev.get_paginator("list_rules").paginate():
                for rule in page["Rules"]:
                    n = rule["Name"]
                    if any(x in n for x in ("campaign-scan", "stock-volatility", "sector-rotation", "polygon-full", "polygon-eod", "polygon-bank")):
                        r.log("events rule %s: %s %s" % (n, rule.get("ScheduleExpression"), rule.get("State")))
        except Exception as e:
            r.log("events list: %r" % e)
        r.section("logs, last 6 days")
        since = int((time.time() - 6 * 86400) * 1000)
        for fn in ENGINES + ["justhodl-polygon-full"]:
            r.log("--- %s" % fn)
            try:
                c = lam.get_function_configuration(FunctionName=fn)
                r.log("timeout=%s memory=%s last_modified=%s" % (c["Timeout"], c["MemorySize"], c["LastModified"]))
            except Exception as e:
                r.log("config: %r" % e)
            try:
                kw = {"logGroupName": "/aws/lambda/" + fn, "startTime": since, "limit": 10000,
                      "filterPattern": '?ERROR ?Error ?error ?Traceback ?RuntimeError ?"mid-fold" ?REPORT ?published ?wrote ?Task'}
                n = 0
                lines = []
                while True:
                    resp = logs.filter_log_events(**kw)
                    for e in resp.get("events", []):
                        ts = datetime.fromtimestamp(e["timestamp"] / 1000, timezone.utc).strftime("%m-%d %H:%M")
                        lines.append("%s %s" % (ts, e["message"].strip()[:330]))
                    if not resp.get("nextToken") or len(lines) > 400:
                        break
                    kw["nextToken"] = resp["nextToken"]
                keep = [l for l in lines if "REPORT" not in l][-40:] + [l for l in lines if "REPORT" in l][-8:]
                for l in keep:
                    r.log(l)
            except Exception as e:
                r.log("logs: %r" % e)
        r.ok("read-only diagnosis complete")
    if fails:
        sys.exit(1)


if __name__ == "__main__":
    main()
