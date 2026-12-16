#!/usr/bin/env python3
"""ops 8019 - leverage pulse catch-up. Its 23:20 UTC run on 2026-12-15 read fund prices through the data proxy while
justhodl-symdir was throttled (23:17-23:47 UTC), so data/leverage-pulse.json has no 3x fund returns and the desktop
app's Windows test fails on the Leverage section. One catch-up run now (bars answer again), then check that returns
are back. Nothing else is changed."""
from pathlib import Path
import json
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report

BUCKET = "justhodl-dashboard-live"
FN, KEY = "justhodl-leverage-pulse", "data/leverage-pulse.json"


def perf_count(doc):
    p = ((doc.get("three_x") or {}).get("perf") or {})
    return {s: sum(1 for v in (p.get(s) or {}).values() if isinstance(v, (int, float))) for s in ("bull", "bear")}


def main():
    import boto3
    from botocore.config import Config
    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=920, retries={"max_attempts": 0}))
    s3 = boto3.client("s3", region_name="us-east-1")
    fails = []
    with report("ops_8019_leverage_pulse_catch_up") as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(str(text)[:1500])
            if not ok:
                fails.append(text)
        r.heading("8019 - leverage pulse: one catch-up run after the bar-lookup throttling")
        old = json.loads(s3.get_object(Bucket=BUCKET, Key=KEY)["Body"].read())
        before = s3.head_object(Bucket=BUCKET, Key=KEY)["LastModified"]
        r.log("before: %s generated %s perf %s" % (before.isoformat(), old.get("generated_at"), perf_count(old)))
        t0 = time.time()
        resp = lam.invoke(FunctionName=FN, InvocationType="RequestResponse", Payload=b"{}")
        body = resp["Payload"].read().decode("utf-8", "replace")
        r.log("invoke %.0fs status=%s error=%s payload=%s" % (time.time() - t0, resp.get("StatusCode"), resp.get("FunctionError"), body[:1200]))
        after = s3.head_object(Bucket=BUCKET, Key=KEY)["LastModified"]
        check(not resp.get("FunctionError") and after > before, "%s published %s" % (KEY, after.isoformat()))
        doc = json.loads(s3.get_object(Bucket=BUCKET, Key=KEY)["Body"].read())
        pc = perf_count(doc)
        r.log("after: perf %s" % pc)
        check(pc["bull"] > 0 and pc["bear"] > 0, "3x bull and 3x inverse returns are back: %s" % pc)
        (r.ok if not fails else r.fail)("clean" if not fails else "%d check(s) failed" % len(fails))
    if fails:
        sys.exit(1)


if __name__ == "__main__":
    main()
