#!/usr/bin/env python3
"""ops 8783 - rerun of justhodl-earnings-calls 1.0.1 after the Micron / Lennar / Ciena fixes (Khalid, 2026-12-16: "Do we have a way to listening to
earnings call live? If we do add to the engine earnings").

  1. waits for the deploy; checks the daily schedule; adds it to the bucket copy of config/schedule-manifest.json
     (backup to the private bucket first).
  2. runs the engine (asynchronous invoke, polled in S3) and prints every call row it wrote: start, basis, webcast
     address, SEC release, transcript.
"""
from datetime import datetime, timezone
from pathlib import Path
import json
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))

NAME = "ops_8781_earnings_calls_first_run"
BUCKET, PRIV = "justhodl-dashboard-live", "justhodl-ops-private-857687956942"
FN, SCHED = "justhodl-earnings-calls", "justhodl-earnings-calls-daily"
DOC = "data/earnings-calls.json"
PUSHED = datetime(2026, 12, 16, 19, 16, 0, tzinfo=timezone.utc)
T0 = time.time()


def main():
    import boto3
    from ops_report import report
    fails = []
    with report(NAME) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(str(text)[:1500])
            if not ok:
                fails.append(text)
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
                s3.put_object(Bucket=PRIV, Key="backups/earnings-calls-%s/schedule-manifest.json" % stamp, Body=raw)
                repo = json.loads((ROOT / "config/schedule-manifest.json").read_text())
                m["schedules"].append(next(x for x in repo["schedules"] if x.get("name") == SCHED))
                s3.put_object(Bucket=BUCKET, Key="config/schedule-manifest.json", Body=json.dumps(m, indent=2).encode(),
                              ContentType="application/json")
                r.ok("bucket schedule manifest: added %s (backup in the private bucket)" % SCHED)
        except Exception as e:  # noqa: BLE001
            r.warn("bucket schedule manifest not updated: %s" % str(e)[:120])

        r.section("2. rerun")
        logs = boto3.client("logs", region_name="us-east-1")
        doc = None
        t1 = time.time()
        lam.invoke(FunctionName=FN, InvocationType="Event", Payload=b"{}")
        while time.time() - t1 < 11 * 60:
            try:
                if s3.head_object(Bucket=BUCKET, Key=DOC)["LastModified"].timestamp() > t1:
                    doc = json.loads(s3.get_object(Bucket=BUCKET, Key=DOC)["Body"].read())
                    break
            except Exception:  # noqa: BLE001
                pass
            time.sleep(15)
        try:
            ev = logs.filter_log_events(logGroupName="/aws/lambda/" + FN, startTime=int(t1 * 1000) - 5000)["events"]
            for e in ev[-40:]:
                msg = e["message"].strip()
                if msg and not msg.startswith(("START", "END", "INIT_START")):
                    r.log("LOG " + msg[:400])
        except Exception as e:  # noqa: BLE001
            r.warn("logs: %s" % str(e)[:100])
        if not check(doc is not None, "the engine wrote %s" % DOC):
            sys.exit(1)
        r.log("generated %s n=%s counts=%s sec=%s transcripts=%s seconds=%s" % (
            doc.get("generated_at"), doc.get("n"), doc.get("counts"), doc.get("sec"), doc.get("transcripts_indexed"),
            doc.get("seconds")))
        for c in doc.get("calls") or []:
            r.log("ROW %s %s %s sp=%s mc=%s start=%s basis=%s zone=%s status=%s web=%s sec=%s tr=%s name=%s" % (
                c.get("t"), c.get("date"), c.get("session"), c.get("sp500"), c.get("mcap_b"), c.get("start_utc"),
                c.get("basis"), c.get("zone"), c.get("status"), c.get("webcast_url"),
                (c.get("sec_url") or "").replace("https://www.sec.gov/Archives/edgar/data/", "")[:70],
                c.get("transcript_url"), c.get("name")))
            if c.get("quote"):
                r.log("   Q " + c["quote"][:200])
        sp = [c for c in doc.get("calls") or [] if c.get("sp500")]
        check(len(sp) >= 5, "S&P 500 reporters listed: %d" % len(sp))
        timed = [c for c in sp if c.get("start_utc")]
        check(len(timed) >= max(3, len(sp) // 2), "S&P 500 calls with a start time: %d of %d" % (len(timed), len(sp)))
        linked = [c for c in sp if c.get("webcast_url")]
        check(len(linked) >= max(3, len(sp) // 2), "S&P 500 calls with a webcast page: %d of %d" % (len(linked), len(sp)))
        check((doc.get("calls") or [{}])[0].get("sp500"), "the first row is an S&P 500 member")
        check(doc.get("version") == "1.0.1", "version %s" % doc.get("version"))
        by = {c.get("t"): c for c in doc.get("calls") or []}
        if "MU" in by:
            check(bool(by["MU"].get("start_utc")), "Micron has a start time: %s" % by["MU"].get("start_utc"))
        if "LEN" in by:
            check((by["LEN"].get("start_utc") or "").startswith("2026-12-17"), "Lennar's call is the next morning: %s"
                  % by["LEN"].get("start_utc"))
        if "CIEN" in by:
            check(not by["CIEN"].get("sec_url"), "Ciena's 2022 release no longer linked")
    if fails:
        sys.exit(1)


if __name__ == "__main__":
    main()
