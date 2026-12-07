#!/usr/bin/env python3
"""ops 7324 - read only, re-runnable: when the eight engines on Massive OFF ran over the last five days, and how long.

Khalid, 2026-12-06 15:03 CT: "Ok now keep finishing the massive stuff so we can cancel it"

Stage 1 (ops 7272, 2026-12-07 00:20 UTC) put eight engines on Massive off. At 15:20 UTC five had not run since. This
lists each one's runs of the last five days (start, seconds, memory, whether the run ended in a timeout or an error)
so the read of stage 1 is set for after their own hour, and shows whether corporate-actions' run of 836 seconds is its
usual length or a change. Counts and fixed labels only; no log line of an engine is copied. Nothing is written.
"""
from datetime import datetime, timedelta, timezone
from pathlib import Path
import json
import re
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7324_massive_off_group_run_times"
GROUP = ("breadth-thrust", "ma200-reclaim", "supply-chain-graph", "crypto-ma200", "corporate-actions", "deal-scanner", "factor-risk", "liquidity-profile")
SWITCH = datetime(2026, 12, 7, 0, 20, 24, tzinfo=timezone.utc)


def main():
    import boto3
    from ops_report import report
    logs = boto3.client("logs", region_name="us-east-1")
    lam = boto3.client("lambda", region_name="us-east-1")
    now = datetime.now(timezone.utc)
    with report(NAME) as r:
        r.heading("ops 7324 - the eight engines on Massive off: their runs of the last five days (read only), %s UTC" % now.strftime("%Y-%m-%d %H:%M"))
        for short in GROUP:
            fn = "justhodl-" + short
            r.section(short)
            try:
                limit = lam.get_function_configuration(FunctionName=fn).get("Timeout")
            except Exception as exc:
                limit = None
                r.log("configuration not read (%s)" % type(exc).__name__)
            runs, ends = [], {"timeout": 0, "error": 0}
            try:
                pages = logs.get_paginator("filter_log_events").paginate(
                    logGroupName="/aws/lambda/" + fn, startTime=int((now - timedelta(days=5)).timestamp() * 1000),
                    filterPattern='?"REPORT RequestId" ?"Task timed out" ?"[ERROR]"', PaginationConfig={"MaxItems": 400})
                for page in pages:
                    for ev in page.get("events") or []:
                        m = ev.get("message") or ""
                        at = datetime.fromtimestamp(ev["timestamp"] / 1000, timezone.utc)
                        if m.startswith("REPORT RequestId"):
                            d = re.search(r"Duration: ([\d.]+) ms", m)
                            mem = re.search(r"Max Memory Used: (\d+) MB", m)
                            secs = float(d.group(1)) / 1000 if d else 0.0
                            runs.append((at - timedelta(seconds=secs), secs, int(mem.group(1)) if mem else None))
                        elif "Task timed out" in m:
                            ends["timeout"] += 1
                        elif "[ERROR]" in m:
                            ends["error"] += 1
            except Exception as exc:
                r.log("log not read (%s)" % type(exc).__name__)
            runs.sort()
            r.log("limit %s s; %d run(s) in five days; timeouts %d, error lines %d" % (limit, len(runs), ends["timeout"], ends["error"]))
            for start, secs, mem in runs[-8:]:
                r.log("    %s UTC  %7.1f s  %s MB  %s" % (start.strftime("%a %m-%d %H:%M"), secs, mem, "after the switch (Massive off)" if start >= SWITCH else "before the switch"))
            since = [x for x in runs if x[0] >= SWITCH]
            before = [x[1] for x in runs if x[0] < SWITCH]
            usual = sorted(before)[len(before) // 2] if before else None
            hours = sorted({x[0].strftime("%H:%M") for x in runs})
            r.kv(**{short.replace("-", "_"): json.dumps({"runs_since_switch": len(since), "usual_seconds_before": usual and round(usual, 1),
                                                           "seconds_since": [round(x[1], 1) for x in since], "start_hours_utc": hours[:8], "limit": limit})})
        r.section("Verdict")
        r.ok("read only")


if __name__ == "__main__":
    main()
