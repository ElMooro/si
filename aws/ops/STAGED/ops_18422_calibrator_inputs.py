"""ops 18422 (read only) - failing-engines task, Dec 28: why justhodl-opportunity-calibrator went from 45 s (Dec 26) to its
240 s limit (Dec 27): count and sizes of data/track-record/snapshots/*.json by day, and memory used in its last runs."""
from pathlib import Path
import re
import sys
import time
from datetime import datetime, timezone

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "aws" / "ops"), str(ROOT / "aws" / "shared")]


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")
    logs = boto3.client("logs", region_name="us-east-1")
    with report("ops_18422_calibrator_inputs") as r:
        r.heading("ops 18422 - calibrator inputs")
        rows = []
        for p in s3.get_paginator("list_objects_v2").paginate(Bucket="justhodl-dashboard-live", Prefix="data/track-record/snapshots/"):
            rows += [(o["Key"].split("/")[-1], o["Size"], o["LastModified"]) for o in p.get("Contents", [])]
        r.kv(snapshots=len(rows), total_mb=round(sum(x[1] for x in rows) / 1e6, 1))
        for name, size, lm in rows[:3] + rows[-14:]:
            r.log("%s %.2f MB written %s" % (name, size / 1e6, lm.strftime("%m-%d %H:%M")))
        ev = logs.filter_log_events(logGroupName="/aws/lambda/justhodl-opportunity-calibrator",
                                    startTime=int(datetime(2026, 11, 20, tzinfo=timezone.utc).timestamp() * 1000), filterPattern="REPORT").get("events") or []
        for e in ev[-8:]:
            d = re.search(r"Duration: ([\d.]+) ms.*Max Memory Used: (\d+) MB", e["message"])
            r.log("run %s %ss memory %s MB" % (time.strftime("%m-%d %H:%M", time.gmtime(e["timestamp"] / 1000)),
                                               round(float(d.group(1)) / 1000) if d else "?", d.group(2) if d else "?"))


if __name__ == "__main__":
    main()
