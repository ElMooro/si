"""ops 18435 (read only) - failing-engines task, Jan 2: runs/errors per UTC day Dec 30 - Jan 2 and the last error lines
(cut short, addresses and long tokens removed) of the engines named by the Jan 1 fleet mail and the Jan 2 freshness
notice, plus port cargo and FedWatch after their Jan 1 changes. Nothing is invoked or changed."""
from pathlib import Path
import re
import sys
import time
from datetime import datetime, timezone

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "aws" / "ops"), str(ROOT / "aws" / "shared")]
FNS = ("justhodl-port-cargo", "justhodl-fedwatch-rate-probability", "justhodl-boom-signs", "justhodl-index-breadth",
       "justhodl-company-book", "justhodl-edgar-full-index", "justhodl-symdir", "justhodl-finra-short", "justhodl-bis-xru",
       "justhodl-cb-tone", "justhodl-world-inflation")
KEYS = ("data/port-cargo.json", "data/fedwatch.json", "data/boom-signs.json", "data/index-breadth.json", "data/cb-tone.json",
        "data/world-inflation.json", "data/company-book.json", "data/finra-short.json")
PAT = re.compile(r"(\[ERROR\]|Traceback|Task timed out|Runtime\.|exception|refus|failed|HTTP Error|429|403|503|MemoryError|out of memory)", re.I)
SCRUB = re.compile(r"(https?://\S+|[A-Za-z0-9_\-]{32,})")


def main():
    import boto3
    from ops_report import report
    cw, logs, s3 = (boto3.client(n, region_name="us-east-1") for n in ("cloudwatch", "logs", "s3"))
    with report("ops_18435_jan2_checks") as r:
        r.heading("ops 18435 - Jan 2 checks")
        for fn in FNS:
            row = {}
            for metric in ("Invocations", "Errors", "Duration"):
                st = "Maximum" if metric == "Duration" else "Sum"
                for p in cw.get_metric_statistics(Namespace="AWS/Lambda", MetricName=metric, Dimensions=[{"Name": "FunctionName", "Value": fn}],
                                                  StartTime=datetime(2026, 12, 30, tzinfo=timezone.utc), EndTime=datetime.now(timezone.utc),
                                                  Period=86400, Statistics=[st]).get("Datapoints", []):
                    row.setdefault(p["Timestamp"].strftime("%m-%d"), [0, 0, 0])[("Invocations", "Errors", "Duration").index(metric)] = int(p[st])
            r.section(fn)
            r.log("  ".join("%s runs %d err %d max %ds" % (d, v[0], v[1], v[2] // 1000) for d, v in sorted(row.items())) or "no runs")
            lines, token, pages = [], None, 0
            while pages < 25:
                kw = dict(logGroupName="/aws/lambda/" + fn, startTime=int((time.time() - 60 * 3600) * 1000), limit=10000)
                if token:
                    kw["nextToken"] = token
                try:
                    resp = logs.filter_log_events(**kw)
                except Exception as e:  # noqa: BLE001
                    r.warn("logs: %s" % type(e).__name__)
                    break
                for ev in resp.get("events", []):
                    m = ev.get("message", "")
                    if PAT.search(m) and "REPORT RequestId" not in m:
                        t = datetime.fromtimestamp(ev["timestamp"] / 1000, timezone.utc).strftime("%m-%d %H:%M")
                        lines.append("%s %s" % (t, SCRUB.sub("<x>", " ".join(m.split()))[:280]))
                token, pages = resp.get("nextToken"), pages + 1
                if not token:
                    break
            r.log("%d matching lines" % len(lines))
            for ln in lines[-8:]:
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
