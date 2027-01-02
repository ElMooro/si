"""ops 9603 - read-only: where the first opportunity finder run spent its time.

Khalid, 2026-12-17 05:28 UTC: "Build all of them" (opportunity finder methods 1-7).
ops 9601's invoke ran past 900 s. This reads the function's log lines from the last 2 hours (progress lines, the
REPORT line, timeouts, tracebacks) and lists what it wrote under data/opportunity-finder/ and its private cache.
Read only; exits 0 unless it cannot read the logs at all.
"""
import re
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

NAME = "ops_9603_opportunity_finder_run_logs"
FN = "justhodl-opportunity-finder"
BUCKET = "justhodl-dashboard-live"
SCRUB = re.compile(r"(api_key|apikey|key|token)=[^&\s\"']+", re.I)


def main():
    import boto3
    logs = boto3.client("logs", region_name="us-east-1")
    s3 = boto3.client("s3", region_name="us-east-1")
    now = datetime.now(timezone.utc)
    with report(NAME) as r:
        r.heading("Opportunity finder run logs")
        evs, token = [], None
        while True:
            kw = dict(logGroupName="/aws/lambda/" + FN, startTime=int((now - timedelta(hours=3)).timestamp() * 1000),
                      limit=10000)
            if token:
                kw["nextToken"] = token
            try:
                resp = logs.filter_log_events(**kw)
            except Exception as e:  # noqa: BLE001
                r.fail("logs: %s" % str(e)[:200])
                return 1
            evs += resp.get("events", [])
            token = resp.get("nextToken")
            if not token or len(evs) > 20000:
                break
        r.log("%d log events in the last 3 hours" % len(evs))
        r.section("Lines")
        lines = []
        for e in evs:
            m = e["message"].rstrip()
            if not m:
                continue
            ts = datetime.fromtimestamp(e["timestamp"] / 1000, timezone.utc).strftime("%H:%M:%S")
            lines.append("%s %s" % (ts, SCRUB.sub(r"\1=***", m)[:260]))
        if len(lines) > 400:
            lines = lines[:150] + ["... %d lines ..." % (len(lines) - 300)] + lines[-150:]
        for x in lines or ["(none)"]:
            r.log(x)
        r.section("Written")
        for pre in ("data/opportunity-finder", "opportunity-finder-bank/"):
            n, last = 0, []
            for page in s3.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix=pre):
                for o in page.get("Contents", []):
                    n += 1
                    if len(last) < 8:
                        last.append("%s %d %s" % (o["Key"], o["Size"], o["LastModified"].isoformat()))
            r.log("%s: %d objects" % (pre, n))
            for x in last:
                r.log("  " + x)
    return 0


if __name__ == "__main__":
    sys.exit(main())
