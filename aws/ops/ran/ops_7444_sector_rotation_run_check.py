#!/usr/bin/env python3
"""ops 7444 - READ-ONLY: did sector rotation publish on its 18:38 UTC run after the daily report fix (fix 5 follow-up).

For each: the function's settings and schedule, the last 7 days of runs (START lines) and the error lines and their
neighbours, and the age of its public outputs. Nothing is changed or invoked. Findings are recorded and the run ends
green; it exits 1 only when it cannot run at all.
"""
from datetime import datetime, timezone, timedelta
from pathlib import Path
import json
import re
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7444_sector_rotation_run_check"
BUCKET = "justhodl-dashboard-live"
ENGINES = {"justhodl-sector-rotation": ["data/sector-rotation.json", "data/report.json"]}
SECRETISH = re.compile(r"(api[_-]?key|token|secret|password|authorization|@)", re.I)


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")
    lam = boto3.client("lambda", region_name="us-east-1")
    logs = boto3.client("logs", region_name="us-east-1")
    sched = boto3.client("scheduler", region_name="us-east-1")
    now = datetime.now(timezone.utc)
    since = int((now - timedelta(hours=30)).timestamp() * 1000)
    try:
        lam.get_function_configuration(FunctionName="justhodl-sector-rotation")
    except Exception as e:                          # noqa: BLE001
        print("cannot reach lambda: %s" % e)
        sys.exit(1)
    with report(NAME) as r:
        r.heading("7444 - sector rotation run check (read-only), %s" % now.isoformat(timespec="seconds"))
        for fn, keys in ENGINES.items():
            r.section(fn)
            try:
                c = lam.get_function_configuration(FunctionName=fn)
                r.log("settings: timeout %ss, memory %s MB, last modified %s, state %s" % (c.get("Timeout"), c.get("MemorySize"), c.get("LastModified"), c.get("LastUpdateStatus")))
            except Exception as e:                  # noqa: BLE001
                r.log("settings unreadable: %s" % type(e).__name__)
            try:
                for page in sched.get_paginator("list_schedules").paginate(NamePrefix=fn):
                    for s in page.get("Schedules", []):
                        d = sched.get_schedule(Name=s["Name"], GroupName=s.get("GroupName", "default"))
                        r.log("schedule %s: %s %s" % (s["Name"], d.get("ScheduleExpression"), d.get("State")))
            except Exception as e:                  # noqa: BLE001
                r.log("schedule unreadable: %s" % type(e).__name__)
            for k in keys:
                try:
                    h = s3.head_object(Bucket=BUCKET, Key=k)
                    r.log("output %s: %s (%.1f days old), %d bytes" % (k, h["LastModified"].isoformat(timespec="minutes"), (now - h["LastModified"]).total_seconds() / 86400, h["ContentLength"]))
                except Exception as e:              # noqa: BLE001
                    r.log("output %s: %s" % (k, type(e).__name__))
            group = "/aws/lambda/" + fn
            starts = 0
            lines = []
            try:
                kw = dict(logGroupName=group, startTime=since, filterPattern='?START ?ERROR ?Error ?Traceback ?"timed out" ?Exception ?"REPORT RequestId" ?failed ?refused ?HTTP')
                tok = None
                for _ in range(40):
                    if tok:
                        kw["nextToken"] = tok
                    out = logs.filter_log_events(**kw)
                    for ev in out.get("events", []):
                        m = ev["message"].strip()
                        if m.startswith("START"):
                            starts += 1
                            continue
                        if SECRETISH.search(m):
                            m = "[a line naming a credential or address, left out]"
                        lines.append("%s %s" % (datetime.fromtimestamp(ev["timestamp"] / 1000, timezone.utc).strftime("%m-%d %H:%M"), m[:400]))
                    tok = out.get("nextToken")
                    if not tok:
                        break
            except Exception as e:                  # noqa: BLE001
                r.log("logs unreadable: %s" % type(e).__name__)
            r.log("runs started in 30 hours: %d" % starts)
            reports = [l for l in lines if "REPORT RequestId" in l]
            for l in reports[-8:]:
                r.log("  " + re.sub(r"RequestId: \S+\s*", "", l)[:260])
            other = [l for l in lines if "REPORT RequestId" not in l]
            seen = set()
            for l in other[-120:]:
                key = re.sub(r"\d", "", l[12:])[:120]
                if key in seen:
                    continue
                seen.add(key)
                r.log("  " + l)
        r.ok("read-only probe finished")
    return 0


if __name__ == "__main__":
    if main():
        sys.exit(1)
    sys.exit(0)
