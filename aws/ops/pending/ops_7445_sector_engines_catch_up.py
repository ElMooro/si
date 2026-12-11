#!/usr/bin/env python3
"""ops 7445 - run sector rotation, then sector tilt, once each after the warehouse price-record fix (commit c8b58e56).

Today's scheduled sector rotation run (18:38 UTC) failed: the store let in only data/evidence/polygon/ price
records, and the daily report now takes stock prices from the warehouse first. Sector tilt replays rotation's run,
so it runs after it. Each is invoked once; the public output is read back. Findings are recorded and the run ends
green; it exits 1 only when it cannot run at all.
"""
from datetime import datetime, timezone
from pathlib import Path
import json
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7445_sector_engines_catch_up"
BUCKET = "justhodl-dashboard-live"
ENGINES = [("justhodl-sector-rotation", "data/sector-rotation.json"),
           ("justhodl-sector-tilt", "data/sector-tilt.json")]


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")
    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=900, retries={"max_attempts": 0}))
    try:
        lam.get_function_configuration(FunctionName=ENGINES[0][0])
    except Exception as e:                          # noqa: BLE001
        print("cannot reach lambda: %s" % e)
        return 1
    now = datetime.now(timezone.utc)
    with report(NAME) as r:
        r.heading("7445 - sector rotation and sector tilt catch-up, %s" % now.isoformat(timespec="seconds"))
        for fn, key in ENGINES:
            r.section(fn)
            t0 = time.time()
            try:
                resp = lam.invoke(FunctionName=fn, InvocationType="RequestResponse", Payload=b"{}")
                body = resp["Payload"].read().decode("utf-8", "replace")
                r.log("invoke %.0fs status=%s error=%s payload=%s" % (time.time() - t0, resp.get("StatusCode"), resp.get("FunctionError"), body[:900]))
            except Exception as e:                  # noqa: BLE001
                r.warn("invoke failed: %s" % type(e).__name__)
            try:
                doc = json.loads(s3.get_object(Bucket=BUCKET, Key=key)["Body"].read())
                gen = doc.get("generated_at")
                r.kv("generated_at", gen)
                r.kv("quality", json.dumps(doc.get("quality"))[:600])
                r.kv("sectors", len(doc.get("sectors") or []) if isinstance(doc.get("sectors"), (list, dict)) else doc.get("sectors"))
                if str(gen).startswith(now.strftime("%Y-%m-%d")):
                    r.ok("%s published today" % key)
                else:
                    r.warn("%s still dated %s" % (key, gen))
            except Exception as e:                  # noqa: BLE001
                r.warn("read %s failed: %s" % (key, type(e).__name__))
        r.ok("catch-up finished")
    return 0


if __name__ == "__main__":
    if main():
        sys.exit(1)
    sys.exit(0)
