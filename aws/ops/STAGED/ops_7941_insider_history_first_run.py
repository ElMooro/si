#!/usr/bin/env python3
"""ops 7941 - first run of justhodl-insider-history 1.0.0 (Khalid 2026-12-14: extract all the important information
from the SEC filings into the engines that need them). Waits for the deploy, invokes the engine as an Event (it reads
83 quarters of Forms 3/4/5 once, then caches them), polls data/insider-history/_state.json until the run lands, and
reports the published reading, the coverage and any quarter that failed. Writes nothing itself; ends green.
"""
from pathlib import Path
import json
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

NAME = "ops_7941_insider_history_first_run"
BUCKET = "justhodl-dashboard-live"
FN = "justhodl-insider-history"


def main():
    import boto3
    s3 = boto3.client("s3")
    lam = boto3.client("lambda")
    with report(NAME) as r:
        r.heading("1. function")
        cfg = None
        for _ in range(40):
            try:
                cfg = lam.get_function_configuration(FunctionName=FN)
                if cfg.get("State") == "Active" and cfg.get("LastUpdateStatus") in ("Successful", None):
                    break
            except Exception as e:  # noqa: BLE001
                cfg = None
                last = str(e)[:200]
            time.sleep(15)
        if not cfg:
            r.fail("function not deployed: " + last)
            return
        r.kv(memory=cfg.get("MemorySize"), timeout=cfg.get("Timeout"), modified=cfg.get("LastModified"))
        try:
            sch = boto3.client("scheduler").get_schedule(Name="justhodl-insider-history-daily")
            r.kv(schedule=sch.get("ScheduleExpression"), state=sch.get("State"))
        except Exception as e:  # noqa: BLE001
            r.warn("schedule: " + str(e)[:200])
        r.heading("2. run")
        before = None
        try:
            before = s3.head_object(Bucket=BUCKET, Key="data/insider-history/_state.json")["LastModified"]
        except Exception:  # noqa: BLE001
            pass
        for attempt in range(3):
            lam.invoke(FunctionName=FN, InvocationType="Event", Payload=b"{}")
            t0 = time.time()
            landed = False
            while time.time() - t0 < 960:
                time.sleep(30)
                try:
                    lm = s3.head_object(Bucket=BUCKET, Key="data/insider-history/_state.json")["LastModified"]
                except Exception:  # noqa: BLE001
                    continue
                if before is None or lm > before:
                    before, landed = lm, True
                    break
            st = json.loads(s3.get_object(Bucket=BUCKET, Key="data/insider-history/_state.json")["Body"].read()) if landed else {}
            q = st.get("quarters") or {}
            r.ok("run %d landed=%s quarters cached=%d company files=%d" % (attempt + 1, landed, len(q), len(st.get("ticker_hashes") or {})))
            if not landed or len(q) >= 83:
                break
        r.heading("3. published")
        try:
            d = json.loads(s3.get_object(Bucket=BUCKET, Key="data/insider-history.json")["Body"].read())
        except Exception as e:  # noqa: BLE001
            r.fail("no data/insider-history.json: " + str(e)[:200])
            return
        r.kv(as_of=d.get("as_of"), months=len(d.get("monthly") or []), reading=d.get("reading"))
        r.ok("coverage " + json.dumps({k: v for k, v in (d.get("coverage") or {}).items() if k != "read_this_run"})[:1500])
        r.ok("last_90_days " + json.dumps(d.get("last_90_days")))
        r.ok("last_30_days " + json.dumps(d.get("last_30_days")))
        r.ok("year_change " + json.dumps(d.get("year_change")))
        for row in (d.get("monthly") or [])[:3] + (d.get("monthly") or [])[-6:]:
            r.ok("month " + json.dumps(row))
        for row in (d.get("most_buying_months") or [])[:6]:
            r.ok("most buying " + json.dumps(row))
        for row in (d.get("top_buys_90d") or [])[:6]:
            r.ok("buy " + json.dumps(row))
        for row in (d.get("sp500_quarterly") or [])[-4:]:
            r.ok("sp500 " + json.dumps(row))
        try:
            a = json.loads(s3.get_object(Bucket=BUCKET, Key="data/insider-history/t/AAPL.json")["Body"].read())
            r.ok("AAPL quarters %d first %s last12 %s tx %d" % (len(a.get("quarterly") or []), (a.get("quarterly") or [[None]])[0][0], json.dumps(a.get("last_12_months")), len(a.get("transactions") or [])))
        except Exception as e:  # noqa: BLE001
            r.warn("AAPL file: " + str(e)[:200])


if __name__ == "__main__":
    main()
    sys.exit(0)
