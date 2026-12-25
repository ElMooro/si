#!/usr/bin/env python3
"""ops 18028 - look only: what the last runs of justhodl-direct-sources printed, and when. Prints no keys."""
from datetime import datetime, timedelta, timezone
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
import boto3


def main():
    from ops_report import report
    with report("ops_18028_direct_sources_log") as r:
        L = boto3.client("logs", region_name="us-east-1")
        since = int((datetime.now(timezone.utc) - timedelta(hours=1)).timestamp() * 1000)
        for pg in L.get_paginator("filter_log_events").paginate(logGroupName="/aws/lambda/justhodl-direct-sources", startTime=since):
            for e in pg["events"]:
                r.lines.append("- %s %s" % (datetime.fromtimestamp(e["timestamp"] / 1000, timezone.utc).strftime("%H:%M:%S"), e["message"].strip()[:300]))


if __name__ == "__main__":
    main()
