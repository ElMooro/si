#!/usr/bin/env python3
"""ops 8027 - first run of justhodl-earnings-season 1.0.0 (Khalid, 2026-12-16: "add whatever popular features from hedge
fund and institutional systems to my system"): the S&P 500 earnings season scorecard.

  1. waits for the deploy, reads the new daily schedule, adds it to the bucket copy of config/schedule-manifest.json
     (backed up to the private bucket first; nothing else in it changes)
  2. runs the engine (asynchronous invoke, polled in S3; a second invoke if the first fill of the bank ran out of time)
     and reads back the latest seasons, coverage and a few companies.
Writes only what the engine's own run writes, plus the one manifest entry.
"""
from datetime import datetime, timezone
from pathlib import Path
import base64
import importlib.util
import json
import re
import sys
import time
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))

NAME = "ops_8027_earnings_season_first_run"
BUCKET, PRIV = "justhodl-dashboard-live", "justhodl-ops-private-857687956942"
FN, SCHED = "justhodl-earnings-season", "justhodl-earnings-season-daily"
DOC = "data/earnings-season.json"
PUSHED = datetime(2026, 12, 16, 7, 25, 0, tzinfo=timezone.utc)
BASE, UA = "https://justhodl.ai", "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36 jh-ops"
T0 = time.time()



def load(stem):
    path = next((ROOT / "aws" / "ops" / "STAGED").glob(stem + "_*.py"))
    spec = importlib.util.spec_from_file_location(stem, path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def fetch(url):
    with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": UA, "Cache-Control": "no-cache"}), timeout=30) as resp:
        return resp.read().decode("utf-8", "replace")


def main():
    import boto3
    from ops_report import report
    fails, shots = [], {}
    with report(NAME) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(str(text)[:1500])
            if not ok:
                fails.append(text)
            return ok

        lam = boto3.client("lambda", region_name="us-east-1")
        s3 = boto3.client("s3", region_name="us-east-1")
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
                stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
                s3.put_object(Bucket=PRIV, Key="backups/earnings-season-%s/schedule-manifest.json" % stamp, Body=raw)
                repo = json.loads((ROOT / "config/schedule-manifest.json").read_text())
                m["schedules"].append(next(x for x in repo["schedules"] if x.get("name") == SCHED))
                s3.put_object(Bucket=BUCKET, Key="config/schedule-manifest.json", Body=json.dumps(m, indent=2).encode(), ContentType="application/json")
                r.ok("bucket schedule manifest: added %s (backup backups/earnings-season-%s/ in the private bucket)" % (SCHED, stamp))
        except Exception as e:  # noqa: BLE001
            r.warn("bucket schedule manifest not updated: %s" % str(e)[:120])

        r.section("2. first run")
        logs = boto3.client("logs", region_name="us-east-1")
        doc, start = None, time.time()
        for attempt in (1, 2):
            t1 = time.time()
            lam.invoke(FunctionName=FN, InvocationType="Event", Payload=b"{}")
            while time.time() - t1 < 13 * 60:
                try:
                    if s3.head_object(Bucket=BUCKET, Key=DOC)["LastModified"].timestamp() > t1:
                        doc = json.loads(s3.get_object(Bucket=BUCKET, Key=DOC)["Body"].read())
                        break
                except Exception:  # noqa: BLE001
                    pass
                time.sleep(20)
            try:
                ev = logs.filter_log_events(logGroupName="/aws/lambda/" + FN, startTime=int(t1 * 1000) - 5000)["events"]
                for e in ev[-40:]:
                    msg = e["message"].strip()
                    if msg.startswith("REPORT") or (msg and not msg.startswith(("START", "END", "INIT_START"))):
                        r.log("run %d log: %s" % (attempt, msg[:500]))
            except Exception as e:  # noqa: BLE001
                r.log("logs not read: %s" % str(e)[:80])
            if doc:
                break
            r.warn("run %d wrote no document in 13 minutes; running again (the bank keeps what the first run read)" % attempt)
        if not check(bool(doc), "the engine wrote data/earnings-season.json"):
            sys.exit(1)
        c = doc.get("coverage") or {}
        r.log("coverage: " + json.dumps(c))
        check((c.get("with_history") or 0) >= 480, "members with earnings history: %s of %s" % (c.get("with_history"), c.get("members_now")))
        r.log("former members read: %s of %s" % (c.get("former_members_read"), c.get("former_members")))
        r.heading("seasons, newest first")
        for s in doc["seasons"][::-1][:12]:
            r.log("%s: %s of %s members reported; EPS beat %s%% (5y avg %s), revenue beat %s%%, EPS surprise median %s%% avg %s%%, revenue surprise %s%%, revenue growth %s%% (n %s), EPS growing %s%%, reaction beat %s miss %s (n %s)" % (
                s["label"], s["n"], s["members"], s["eps_beat"], (s.get("avg5") or {}).get("eps_beat"), s["rev_beat"], s["eps_surp_med"],
                s["eps_surp_avg"], s["rev_surp"], s["rev_growth"], s["rev_growth_n"], s["eps_growing"], s["react_beat"], s["react_miss"], s["react_n"]))
        r.heading("coverage by year")
        for s in doc["seasons"]:
            if s["key"].endswith("Q1") or s["key"] == doc["seasons"][0]["key"]:
                r.log("%s: %s of %s members, EPS beat %s%%, revenue beat %s%% (n %s)" % (s["label"], s["n"], s["members"], s["eps_beat"], s["rev_beat"], s["rev_n"]))
        r.log("years: " + json.dumps(doc["years"])[:3000])
        r.log("first companies: " + json.dumps(doc["companies"][:5])[:2500])
        r.log("coming: " + json.dumps(doc.get("coming"))[:1500])
        r.log("streaks: " + json.dumps(doc.get("streaks"))[:800])
        last = doc["last"] or {}
        check(last.get("n", 0) >= 400, "%s has %s reports" % (doc.get("last_full_label"), last.get("n")))
        check(doc["companies"][0]["t"] in ("NVDA", "AAPL", "MSFT", "GOOGL", "GOOG", "AMZN"), "leaders first: %s" % [x["t"] for x in doc["companies"][:5]])
        r.kv(current=doc.get("current_label"), last=doc.get("last_full_label"), seasons=len(doc["seasons"]), fails=len(fails))


if __name__ == "__main__":
    main()
