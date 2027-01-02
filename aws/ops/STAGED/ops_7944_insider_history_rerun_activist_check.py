#!/usr/bin/env python3
"""ops 7944 - first run of justhodl-insider-history 1.0.0 (Khalid 2026-12-14: extract all the important information
from the SEC filings into the engines that need them). Waits for the deploy, invokes the engine as an Event (it reads
83 quarters of Forms 3/4/5 once, then caches them), polls data/insider-history/_state.json until the run lands, and
reports the published reading, the coverage and any quarter that failed. Writes nothing itself; ends green.
"""
from pathlib import Path
import json
import sys
import time
import io
import urllib.request
import zipfile

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

NAME = "ops_7944_insider_history_rerun_activist_check"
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
        r.heading("2. why the first run stopped (last log lines)")
        try:
            logs = boto3.client("logs", region_name="us-east-1")
            lg = "/aws/lambda/" + FN
            for st in logs.describe_log_streams(logGroupName=lg, orderBy="LastEventTime", descending=True, limit=3)["logStreams"]:
                evs = logs.get_log_events(logGroupName=lg, logStreamName=st["logStreamName"], limit=30, startFromHead=False)["events"]
                for e in evs[-8:]:
                    r.log("   " + e["message"].strip()[:400])
        except Exception as e:  # noqa: BLE001
            r.warn("logs: %s" % e)
        for _ in range(40):
            loc = lam.get_function(FunctionName=FN)["Code"]["Location"]
            srcz = zipfile.ZipFile(io.BytesIO(urllib.request.urlopen(loc, timeout=60).read())).read("lambda_function.py").decode()
            if 'VERSION = "1.0.1"' in srcz:
                break
            r.log("waiting for 1.0.1")
            time.sleep(30)
        r.heading("3. run until published")
        def out_lm():
            try:
                return s3.head_object(Bucket=BUCKET, Key="data/insider-history.json")["LastModified"]
            except Exception:  # noqa: BLE001
                return None
        before = out_lm()
        for attempt in range(4):
            lam.invoke(FunctionName=FN, InvocationType="Event", Payload=b"{}")
            t0, landed = time.time(), False
            while time.time() - t0 < 940:
                time.sleep(30)
                lm = out_lm()
                if lm and (before is None or lm > before):
                    before, landed = lm, True
                    break
            st = {}
            try:
                st = json.loads(s3.get_object(Bucket=BUCKET, Key="data/insider-history/_state.json")["Body"].read())
            except Exception:  # noqa: BLE001
                pass
            q = st.get("quarters") or {}
            r.ok("run %d published=%s quarters cached=%d company files=%d updated %s" % (attempt + 1, landed, len(q), len(st.get("ticker_hashes") or {}), st.get("updated_at")))
            if landed and len(q) >= 83:
                break
        r.heading("4. activist-13d")
        try:
            A = "justhodl-activist-13d"
            for _ in range(30):
                loc = lam.get_function(FunctionName=A)["Code"]["Location"]
                if 'chg = md.get("change_pct")' in zipfile.ZipFile(io.BytesIO(urllib.request.urlopen(loc, timeout=60).read())).read("lambda_function.py").decode():
                    break
                time.sleep(30)
            res = lam.invoke(FunctionName=A, InvocationType="RequestResponse", Payload=b"{}")
            r.log("activist invoke error %s: %s" % (res.get("FunctionError"), res["Payload"].read().decode()[:400]))
            d = json.loads(s3.get_object(Bucket=BUCKET, Key="data/activist-13d.json")["Body"].read())
            setups = d.get("setups") or d.get("all_setups") or []
            (r.ok if d.get("version") == "2.0.0" else r.fail)("activist-13d %s state %s setups %d other new 13Ds %d rows read %s" % (
                d.get("version"), d.get("state"), len(setups), len(d.get("new_13d_all_filers") or []), d.get("source_rows_read")))
            for x in setups[:8]:
                r.log("  setup " + json.dumps({k: x.get(k) for k in ("activist_name", "target_ticker", "target_name", "filing_date", "tier", "pct_owned")}))
        except Exception as e:  # noqa: BLE001
            r.fail("activist: %s" % e)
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
