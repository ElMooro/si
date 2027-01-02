"""ops 18414 (read only) - failing-engines task, Dec 27: did justhodl-risk-sizer's 11:00 UTC run publish? Its log lines since
10:55 UTC today (errors, REPORT) and its private file's answer code on a GET with the current secret. No value is printed."""
from pathlib import Path
import re
import sys
import time
import urllib.error
import urllib.request
from datetime import datetime, timezone

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "aws" / "ops"), str(ROOT / "aws" / "shared")]
START = int(datetime(2026, 12, 27, 10, 55, tzinfo=timezone.utc).timestamp() * 1000)


def main():
    import boto3
    from ops_report import report
    logs = boto3.client("logs", region_name="us-east-1")
    with report("ops_18414_risk_sizer_run_check") as r:
        r.heading("ops 18414 - risk sizer, Dec 27 run")
        ev = logs.filter_log_events(logGroupName="/aws/lambda/justhodl-risk-sizer", startTime=START, limit=500).get("events") or []
        r.kv(lines=len(ev))
        for e in ev:
            m = e["message"].strip().replace("\n", " | ")
            if m.startswith(("START", "END", "INIT_START")):
                continue
            if m.startswith("REPORT"):
                d = re.search(r"Duration: ([\d.]+) ms", m)
                m = "REPORT %ss%s" % (round(float(d.group(1)) / 1000) if d else "?", " ERROR" if "Status: error" in m else "")
            r.log("%s %s" % (time.strftime("%H:%M:%S", time.gmtime(e["timestamp"] / 1000)), re.sub(r"(https?://[^\s?'\"]+)\?[^\s'\"]*", r"\1?...", m)[:300]))


if __name__ == "__main__":
    main()
