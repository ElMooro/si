#!/usr/bin/env python3
"""ops 7958 - first run of justhodl-crypto-treasuries 1.0.0 (Khalid 2026-12-14: compare a crypto company's market
cap with the crypto it holds). Waits for the deploy and the schedule, invokes once, reports what was published.
Writes nothing itself; ends green.
"""
from pathlib import Path
import json
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

NAME = "ops_7958_crypto_treasuries_first_run"
BUCKET = "justhodl-dashboard-live"
FN = "justhodl-crypto-treasuries"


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
            sch = boto3.client("scheduler").get_schedule(Name="justhodl-crypto-treasuries-daily")
            r.kv(schedule=sch.get("ScheduleExpression"), state=sch.get("State"))
        except Exception as e:  # noqa: BLE001
            r.warn("schedule: " + str(e)[:200])

        r.heading("2. run")
        for attempt in range(3):
            res = lam.invoke(FunctionName=FN, InvocationType="RequestResponse", Payload=b"{}")
            body = res["Payload"].read().decode()[:600]
            r.log("invoke %d: %s %s" % (attempt + 1, res.get("FunctionError"), body))
            if '"ok": true' in body:
                break
            time.sleep(30)

        r.heading("3. published")
        try:
            d = json.loads(s3.get_object(Bucket=BUCKET, Key="data/crypto-treasuries.json")["Body"].read())
        except Exception as e:  # noqa: BLE001
            r.fail("no output: %s" % e)
            return
        r.kv(version=d.get("version"), as_of=d.get("as_of"), failed=json.dumps(d.get("failed")), errors=json.dumps(d.get("errors")))
        for k, v in (d.get("coins") or {}).items():
            r.ok("coin %s %s" % (k, json.dumps(v)))
        for t in (d.get("order") or [])[:15]:
            r.ok("%s %s" % (t, json.dumps(d["companies"][t])[:300]))
        r.ok("companies %d" % len(d.get("companies") or {}))


if __name__ == "__main__":
    main()
    sys.exit(0)
