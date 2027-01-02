#!/usr/bin/env python3
"""ops 7945 - first run of justhodl-private-markets 1.0.0 (Khalid 2026-12-14: extract the SEC filings data nothing
uses). Waits for the deploy and the schedule, invokes the engine as an Event until every Form D and BDC file is read
(it caches each file once), and reports the published reading. Writes nothing itself; ends green.
"""
from pathlib import Path
import json
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

NAME = "ops_7945_private_markets_first_run"
BUCKET = "justhodl-dashboard-live"
FN = "justhodl-private-markets"


def main():
    import boto3
    s3 = boto3.client("s3")
    lam = boto3.client("lambda")
    with report(NAME) as r:
        r.heading("1. function")
        cfg, last = None, ""
        for _ in range(60):
            try:
                cfg = lam.get_function_configuration(FunctionName=FN)
                if cfg.get("State") == "Active" and cfg.get("LastUpdateStatus") in ("Successful", None):
                    break
            except Exception as e:  # noqa: BLE001
                cfg, last = None, str(e)[:200]
            time.sleep(20)
        if not cfg:
            r.fail("function not deployed: " + last)
            return
        r.kv(memory=cfg.get("MemorySize"), timeout=cfg.get("Timeout"), modified=cfg.get("LastModified"))
        try:
            sch = boto3.client("scheduler").get_schedule(Name="justhodl-private-markets-daily")
            r.kv(schedule=sch.get("ScheduleExpression"), state=sch.get("State"))
        except Exception as e:  # noqa: BLE001
            r.warn("schedule: " + str(e)[:200])
        try:
            sch = boto3.client("scheduler").get_schedule(Name="justhodl-activist-13d-daily")
            r.kv(activist_schedule=sch.get("ScheduleExpression"), activist_state=sch.get("State"))
        except Exception as e:  # noqa: BLE001
            r.warn("activist schedule: " + str(e)[:200])

        r.heading("2. run until every file is read")
        def out_lm():
            try:
                return s3.head_object(Bucket=BUCKET, Key="data/private-markets.json")["LastModified"]
            except Exception:  # noqa: BLE001
                return None
        before = out_lm()
        d = None
        for attempt in range(6):
            lam.invoke(FunctionName=FN, InvocationType="Event", Payload=b"{}")
            t0, landed = time.time(), False
            while time.time() - t0 < 960:
                time.sleep(30)
                lm = out_lm()
                if lm and (before is None or lm > before):
                    before, landed = lm, True
                    break
            if not landed:
                r.warn("run %d did not publish" % (attempt + 1))
                try:
                    logs = boto3.client("logs", region_name="us-east-1")
                    lg = "/aws/lambda/" + FN
                    for stm in logs.describe_log_streams(logGroupName=lg, orderBy="LastEventTime", descending=True, limit=1)["logStreams"]:
                        for e in logs.get_log_events(logGroupName=lg, logStreamName=stm["logStreamName"], limit=20, startFromHead=False)["events"][-10:]:
                            r.log("   " + e["message"].strip()[:400])
                except Exception as e:  # noqa: BLE001
                    r.warn("logs: %s" % e)
                continue
            d = json.loads(s3.get_object(Bucket=BUCKET, Key="data/private-markets.json")["Body"].read())
            c = d.get("coverage") or {}
            r.ok("run %d: formd %s/%s bdc %s/%s read now %d failed %s" % (attempt + 1, c.get("formd_files_read"), c.get("formd_files_listed"),
                                                                          c.get("bdc_files_read"), c.get("bdc_files_listed"), len(c.get("read_this_run") or []), c.get("failed")))
            if c.get("formd_files_read", 0) >= c.get("formd_files_listed", 1) and c.get("bdc_files_read", 0) >= c.get("bdc_files_listed", 1):
                break
        if not d:
            r.fail("never published")
            d = {}

        r.heading("3. published")
        r.kv(version=d.get("version"), reading=d.get("reading"))
        f, b = d.get("formd") or {}, d.get("bdc") or {}
        r.ok("formd months %s (%s to %s) year change %s" % (f.get("months"), f.get("first_month"), f.get("last_month"), json.dumps(f.get("year_change"))))
        cols = f.get("columns") or []
        for row in (f.get("monthly") or [])[:2] + (f.get("monthly") or [])[-6:]:
            r.ok("month " + json.dumps(dict(zip(cols[:9], row[:9]))))
        for s in (f.get("sectors_12m") or [])[:10]:
            r.ok("sector " + json.dumps(s))
        for n in (f.get("largest_company_raises_90d") or [])[:5] + (f.get("largest_fund_raises_90d") or [])[:5]:
            r.ok("raise " + json.dumps(n[:10]))
        for q in b.get("quarters") or []:
            r.ok("bdc quarter " + json.dumps(q))
        for x in (b.get("bdcs") or [])[:10]:
            r.ok("bdc " + json.dumps(x))
        for x in (b.get("industries") or [])[:8]:
            r.ok("industry " + json.dumps(x))
        r.kv(accrual_columns=json.dumps(b.get("accrual_columns_seen")))

        r.heading("4. justhodl-filing-activity first run")
        F2 = "justhodl-filing-activity"
        for _ in range(60):
            try:
                c2 = lam.get_function_configuration(FunctionName=F2)
                if c2.get("State") == "Active" and c2.get("LastUpdateStatus") in ("Successful", None):
                    break
            except Exception:  # noqa: BLE001
                pass
            time.sleep(20)
        try:
            sch = boto3.client("scheduler").get_schedule(Name="justhodl-filing-activity-daily")
            r.kv(fa_schedule=sch.get("ScheduleExpression"), fa_state=sch.get("State"))
        except Exception as e:  # noqa: BLE001
            r.warn("filing-activity schedule: " + str(e)[:200])
        fa = None
        for attempt in range(3):
            res = lam.invoke(FunctionName=F2, InvocationType="RequestResponse", Payload=b"{}")
            r.log("invoke %d: %s %s" % (attempt + 1, res.get("FunctionError"), res["Payload"].read().decode()[:400]))
            try:
                fa = json.loads(s3.get_object(Bucket=BUCKET, Key="data/filing-activity.json")["Body"].read())
            except Exception as e:  # noqa: BLE001
                r.warn("no output yet: %s" % e)
                continue
            c = fa.get("coverage") or {}
            if c.get("quarters_read", 0) >= c.get("quarters_listed", 1):
                break
        if fa:
            c = fa.get("coverage") or {}
            r.ok("filing-activity %s quarters %s/%s months %d (%s to %s) failed %s" % (fa.get("version"), c.get("quarters_read"), c.get("quarters_listed"),
                 len(fa.get("monthly") or []), fa.get("first_month"), fa.get("last_month"), c.get("failed")))
            r.kv(fa_reading=fa.get("reading"), fa_sources=json.dumps(c.get("sources")))
            cols = fa.get("columns") or []
            for row in (fa.get("monthly") or [])[:2] + (fa.get("monthly") or [])[-4:]:
                r.ok("fa month " + json.dumps(dict(zip(cols, row)))[:600])
            r.ok("fa watch counts " + json.dumps(fa.get("watch_counts_92d")))
            for k, v in (fa.get("watch") or {}).items():
                r.ok("fa watch %s: %s" % (k, json.dumps(v[:3])))
        else:
            r.fail("filing-activity never published")


if __name__ == "__main__":
    main()
    sys.exit(0)
