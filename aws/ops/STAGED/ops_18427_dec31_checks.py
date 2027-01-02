"""ops 18427 (read only) - failing-engines task, Dec 31 morning: runs and errors per UTC day Dec 28-31 for port cargo,
season, where to hide and the BIS currency bank; the last error lines of each (cut short, no settings printed); when
each output file was last written. Nothing is invoked or changed."""
from pathlib import Path
import re
import sys
import time
from datetime import datetime, timezone

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "aws" / "ops"), str(ROOT / "aws" / "shared")]
FNS = ("justhodl-port-cargo", "justhodl-season", "justhodl-where-to-hide", "justhodl-bis-xru")
KEYS = ("data/port-cargo.json", "data/season.json", "data/season/live.json", "data/where-to-hide.json",
        "data/where-to-hide/all.json", "data/where-to-hide/history.json", "data/warm/bis/xru/latest-summary.json")
PAT = re.compile(r"(error|exception|traceback|timed out|task timed|refus|fail|429|503|memory)", re.I)
SCRUB = re.compile(r"(https?://\S+|[A-Za-z0-9_\-]{32,})")


def main():
    import boto3
    from ops_report import report
    cw = boto3.client("cloudwatch", region_name="us-east-1")
    logs = boto3.client("logs", region_name="us-east-1")
    s3 = boto3.client("s3", region_name="us-east-1")
    start, end = datetime(2026, 12, 28, tzinfo=timezone.utc), datetime.now(timezone.utc)
    with report("ops_18427_dec31_checks") as r:
        r.heading("ops 18427 - Dec 31 checks")
        r.section("runs/errors per day")
        for fn in FNS:
            row = {}
            for metric in ("Invocations", "Errors", "Duration"):
                st = "Maximum" if metric == "Duration" else "Sum"
                pts = cw.get_metric_statistics(Namespace="AWS/Lambda", MetricName=metric, Dimensions=[{"Name": "FunctionName", "Value": fn}],
                                               StartTime=start, EndTime=end, Period=86400, Statistics=[st]).get("Datapoints", [])
                for p in pts:
                    row.setdefault(p["Timestamp"].strftime("%m-%d"), [0, 0, 0])[("Invocations", "Errors", "Duration").index(metric)] = int(p[st])
            r.log("%s %s" % (fn, "  ".join("%s runs %d err %d max %ds" % (d, v[0], v[1], v[2] // 1000) for d, v in sorted(row.items())) or "no runs"))
        r.section("error lines, last 72 h")
        since = int((time.time() - 72 * 3600) * 1000)
        for fn in FNS:
            lines, token, pages = [], None, 0
            while pages < 30:
                kw = dict(logGroupName="/aws/lambda/" + fn, startTime=since, limit=10000)
                if token:
                    kw["nextToken"] = token
                try:
                    resp = logs.filter_log_events(**kw)
                except Exception as e:  # noqa: BLE001
                    r.warn("%s logs: %s" % (fn, type(e).__name__))
                    break
                for ev in resp.get("events", []):
                    m = ev.get("message", "")
                    if PAT.search(m) and "REPORT RequestId" not in m:
                        t = datetime.fromtimestamp(ev["timestamp"] / 1000, timezone.utc).strftime("%m-%d %H:%M")
                        lines.append("%s %s" % (t, SCRUB.sub("<x>", " ".join(m.split()))[:260]))
                token, pages = resp.get("nextToken"), pages + 1
                if not token:
                    break
            r.log("%s: %d matching lines (pages %d)" % (fn, len(lines), pages))
            for ln in lines[-25:]:
                r.log("  " + ln)
        r.section("outputs")
        for k in KEYS:
            try:
                h = s3.head_object(Bucket="justhodl-dashboard-live", Key=k)
                r.log("%s %s %d bytes" % (k, h["LastModified"].strftime("%m-%d %H:%M"), h["ContentLength"]))
            except Exception as e:  # noqa: BLE001
                r.log("%s missing (%s)" % (k, type(e).__name__))


if __name__ == "__main__":
    main()
