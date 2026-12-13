"""ops 7707 - read only. The justhodl-signal-genealogy run started 19:16:46 UTC by ops 7706 (cache fix deployed);
ops 7706 stopped on the REPORT of an older retry. Print every log line from 19:16:40 UTC until a REPORT of a run that
started after 19:16:40 appears (up to 9 minutes), then the newest genealogy artifacts."""
from datetime import datetime, timezone
from pathlib import Path
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))


def main():
    import boto3
    from ops_report import report
    logs = boto3.client("logs", region_name="us-east-1")
    s3 = boto3.client("s3", region_name="us-east-1")
    with report("ops_7707_genealogy_run_result") as r:
        r.heading("ops 7707 - signal genealogy run on the new cache (read only)")
        t0 = int(datetime(2026, 12, 13, 19, 16, 40, tzinfo=timezone.utc).timestamp() * 1000)
        seen, starts, done = set(), set(), False
        deadline = time.time() + 540
        while time.time() < deadline and not done:
            for e in logs.filter_log_events(logGroupName="/aws/lambda/justhodl-signal-genealogy", startTime=t0, limit=1000).get("events", []):
                if e["eventId"] in seen:
                    continue
                seen.add(e["eventId"])
                msg = e["message"].strip().replace("\t", " ")
                stamp = datetime.fromtimestamp(e["timestamp"] / 1000, timezone.utc).strftime("%H:%M:%S")
                if msg.startswith("START"):
                    starts.add(msg.split()[2])
                r.log("%s %s" % (stamp, msg[:400]))
                if msg.startswith("REPORT") and msg.split()[2] in starts:
                    done = True
            if not done:
                time.sleep(20)
        (r.ok if done else r.warn)("run %s" % ("finished" if done else "not finished within 9 minutes"))
        now = datetime.now(timezone.utc)
        g = []
        for page in s3.get_paginator("list_objects_v2").paginate(Bucket="justhodl-dashboard-live", Prefix="data/signal-genealogy"):
            g.extend(page.get("Contents") or [])
        for o in sorted(g, key=lambda o: o["LastModified"])[-8:]:
            r.log("%s %d bytes %.2f h old" % (o["Key"], o["Size"], (now - o["LastModified"]).total_seconds() / 3600))


if __name__ == "__main__":
    main()
