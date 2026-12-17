#!/usr/bin/env python3
"""ops 9302 - first run of justhodl-factor-model 1.0.0 (Khalid, 2026-12-17 05:06 UTC, "I like these build all of
them", item 1: a Barra-style factor risk model with daily factor returns, exposures per stock and factor crowding).

  1. waits for the deploy, checks the daily schedule, adds it to the bucket copy of config/schedule-manifest.json
     (backed up to the private bucket first; nothing else changes)
  2. runs the engine once (asynchronous invoke, polled through its state file) and reads back what it wrote
Writes only what the engine writes, plus the one manifest entry.
"""
from datetime import datetime, timezone
from pathlib import Path
import gzip
import json
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))

NAME = "ops_9302_factor_model_first_run"
BUCKET, PRIV = "justhodl-dashboard-live", "justhodl-ops-private-857687956942"
FN, SCHED = "justhodl-factor-model", "justhodl-factor-model-daily"
DOC, STATE = "data/factor-model.json", "factor-model-bank/v1/_state.json"
PUSHED = datetime(2026, 12, 17, 5, 27, 0, tzinfo=timezone.utc)
T0 = time.time()


def main():
    import boto3
    from ops_report import report
    with report(NAME) as r:
        lam = boto3.client("lambda", region_name="us-east-1")
        s3 = boto3.client("s3", region_name="us-east-1")
        logs = boto3.client("logs", region_name="us-east-1")

        def get(key):
            raw = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
            return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)

        r.section("1. deploy and schedule")
        ready = False
        while time.time() - T0 < 3 * 60:   # the deploy lane is long: do not hold the ops lane; rerun once deployed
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
            r.warn("the engine is not deployed yet (deploy lane busy); this script is rerun once it is")
            return
        try:
            sch = boto3.client("scheduler", region_name="us-east-1").get_schedule(Name=SCHED)
            r.ok("schedule %s %s" % (sch.get("ScheduleExpression"), sch.get("State")))
        except Exception as e:  # noqa: BLE001
            r.warn("schedule not read: %s" % str(e)[:100])
        try:
            raw = s3.get_object(Bucket=BUCKET, Key="config/schedule-manifest.json")["Body"].read()
            m = json.loads(raw)
            if SCHED in {x.get("name") for x in m.get("schedules") or []}:
                r.ok("bucket schedule manifest already lists %s" % SCHED)
            else:
                stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
                s3.put_object(Bucket=PRIV, Key="backups/factor-model-%s/schedule-manifest.json" % stamp, Body=raw)
                repo = json.loads((ROOT / "config/schedule-manifest.json").read_text())
                m["schedules"].append(next(x for x in repo["schedules"] if x.get("name") == SCHED))
                s3.put_object(Bucket=BUCKET, Key="config/schedule-manifest.json", Body=json.dumps(m, indent=2).encode(), ContentType="application/json")
                r.ok("bucket schedule manifest: added %s" % SCHED)
        except Exception as e:  # noqa: BLE001
            r.warn("manifest not updated: %s" % str(e)[:120])

        r.section("2. run")
        start = datetime.now(timezone.utc).isoformat()
        lam.invoke(FunctionName=FN, InvocationType="Event", Payload=b"{}")
        state = None
        while time.time() - T0 < 50 * 60:
            time.sleep(30)
            try:
                st = get(STATE)
            except Exception:  # noqa: BLE001
                continue
            if (st.get("ran_at") or "") > start:
                state = st
                break
        if state is None:
            r.fail("no finished run within the wait; last log lines follow")
            try:
                grp = "/aws/lambda/" + FN
                ls = logs.describe_log_streams(logGroupName=grp, orderBy="LastEventTime", descending=True, limit=1)["logStreams"]
                ev = logs.get_log_events(logGroupName=grp, logStreamName=ls[0]["logStreamName"], limit=40)["events"]
                for e in ev[-40:]:
                    r.log(e["message"][:300].rstrip())
            except Exception as e:  # noqa: BLE001
                r.warn("logs not read: %s" % str(e)[:100])
            return
        r.ok("ran in %ss: %s stocks, %s sessions" % (state["seconds"], state["stocks"], state["sessions"]))
        r.kv(sizes=state.get("sizes"), notes=state.get("notes"))
        doc = get(DOC)
        r.section("3. what it says")
        for line in doc.get("summary") or []:
            r.log(line)
        mdl = doc["model"]
        r.kv(model_from=mdl["from"], model_to=mdl["to"], coverage=mdl.get("coverage"), check_vs_french=mdl.get("check_vs_french"))
        for f in doc["factors"]:
            if f["kind"] != "sector" or True:
                r.log("%-24s 1d %s 1m %s ytd %s 1y %s all %s vol %s" % (f["name"], *(("%+.2f%%" % (100 * f["ret"][k])) if f["ret"].get(k) is not None else "-" for k in ("1d", "1m", "ytd", "1y", "all")), f.get("vol_model")))
        for c in doc["crowding"]:
            r.log("crowding %-16s %s %s parts %s raw %s hf %s" % (c["name"], c["score"], c["level"], json.dumps(c["parts"]), json.dumps(c["raw"]), c["hf_tilts"][-3:]))
        r.kv(sp500={k: v for k, v in (doc.get("sp500") or {}).items() if k != "tilt_history"})
        for st, lr in (doc.get("long_record") or {}).items():
            r.log("long %-9s %s..%s file from %s, last years %s" % (st, lr.get("from"), lr.get("to"), lr.get("file_from"), lr["yearly"][-3:]))
        stocks = get("data/factor-model/stocks.json")["stocks"]
        r.log("stocks %d, first %s" % (len(stocks), [s["t"] for s in stocks[:12]]))
        pick = {s["t"]: s for s in stocks}
        for t in ("AAPL", "NVDA", "JPM", "XOM", "BRK.B", "TSLA"):
            s = pick.get(t)
            r.log("%s %s" % (t, json.dumps(s)[:600] if s else "missing"))
        ex = get("data/factor-model/exposures.json")
        r.kv(exposures_stocks=len(ex["stocks"]), factors=len(ex["factors"]), cov_rows=len(ex["cov_annual"]))


if __name__ == "__main__":
    main()
