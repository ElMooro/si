#!/usr/bin/env python3
"""ops 7572 - read only: the latest errors of favourite engines that failed on a day of the last week (ops 7571).

Khalid, 2026-12-12: "On my favorites: Improve what needs to be improved ...". For each engine: invocations and
errors per hour over the last 36 hours, and the last ERROR / Traceback / Task timed out lines from its log group.
Writes only this report.
"""
from pathlib import Path
from datetime import datetime, timedelta, timezone
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7572_favorite_engine_errors"
ENGINES = ["justhodl-estimate-revisions", "justhodl-sector-rotation", "justhodl-sector-tilt", "justhodl-credit-before-equity",
           "justhodl-forensic-screen", "bls-labor-agent"]


def main():
    import boto3
    from ops_report import report
    logs = boto3.client("logs", region_name="us-east-1")
    cw = boto3.client("cloudwatch", region_name="us-east-1")
    now = datetime.now(timezone.utc)
    with report(NAME) as r:
        r.heading("ops 7572 - favourite engines: latest errors")
        for e in ENGINES:
            r.section(e)
            q = [{"Id": m[0].lower(), "MetricStat": {"Metric": {"Namespace": "AWS/Lambda", "MetricName": m, "Dimensions": [
                {"Name": "FunctionName", "Value": e}]}, "Period": 3600, "Stat": "Sum"}} for m in ("Invocations", "Errors")]
            res = cw.get_metric_data(MetricDataQueries=q, StartTime=now - timedelta(hours=36), EndTime=now)
            by = {m["Id"]: dict(zip([t.strftime("%d %H") for t in m["Timestamps"]], m["Values"])) for m in res["MetricDataResults"]}
            hrs = sorted(set(by.get("i", {})) | set(by.get("e", {})))
            r.log("hours (UTC day hour: runs/errors): " + ", ".join("%s: %d/%d" % (h, by["i"].get(h, 0), by["e"].get(h, 0)) for h in hrs))
            try:
                ev = logs.filter_log_events(logGroupName="/aws/lambda/" + e, startTime=int((now - timedelta(hours=36)).timestamp() * 1000),
                                            filterPattern='?ERROR ?Traceback ?"Task timed out" ?Exception ?error ?Error', limit=200)
                lines = [(x["timestamp"], x["message"].strip()) for x in ev.get("events", [])]
                for ts, m in lines[-14:]:
                    r.log("%s %s" % (datetime.fromtimestamp(ts / 1000, timezone.utc).strftime("%d %H:%M:%S"), m[:300]))
                if not lines:
                    r.log("no error lines in 36 h")
            except Exception as ex:  # noqa: BLE001
                r.log("log read failed: %s" % str(ex)[:200])
            time.sleep(0.3)
        r.ok("read")


if __name__ == "__main__":
    main()
