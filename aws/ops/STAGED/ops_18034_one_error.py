#!/usr/bin/env python3
"""ops 18034 - look only: the one failed run since the release (justhodl-ka-metrics). Prints no keys."""
from datetime import datetime, timedelta, timezone
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
import boto3


def main():
    from ops_report import report
    with report("ops_18034_one_error") as r:
        L = boto3.client("logs", region_name="us-east-1")
        since = int((datetime.now(timezone.utc) - timedelta(hours=26)).timestamp() * 1000)
        for pg in L.get_paginator("filter_log_events").paginate(logGroupName="/aws/lambda/justhodl-ka-metrics", startTime=since):
            for e in pg["events"]:
                m = e["message"].strip()
                if any(w in m for w in ("rror", "START", "REPORT", "imed out", "direct]", "Traceback", "File ")):
                    r.lines.append("- %s %s" % (datetime.fromtimestamp(e["timestamp"] / 1000, timezone.utc).strftime("%m-%d %H:%M:%S"), m[:420]))


if __name__ == "__main__":
    main()
