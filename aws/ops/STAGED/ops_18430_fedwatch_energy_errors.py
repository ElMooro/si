"""ops 18430 (read only) - failing-engines task, Jan 1: runs/errors per day Dec 28 - Jan 1 and the last error lines (cut
short, addresses removed) of the FedWatch engine and the energy map, named by the Jan 1 freshness notice, and when their
files were last written. Nothing is invoked or changed."""
from pathlib import Path
import re
import sys
import time
from datetime import datetime, timezone

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "aws" / "ops"), str(ROOT / "aws" / "shared")]
FNS = ("justhodl-fedwatch-rate-probability", "justhodl-energy-map")
KEYS = ("data/fedwatch.json", "energy-map-bank/v1/outline.json", "energy-map-bank/v1/places.json", "energy-map-bank/v1/gas.json")
PAT = re.compile(r"(error|exception|traceback|timed out|refus|fail|429|403|503|memory|stale|skip)", re.I)
SCRUB = re.compile(r"(https?://\S+|[A-Za-z0-9_\-]{32,})")


def main():
    import boto3
    from ops_report import report
    cw, logs, s3 = (boto3.client(n, region_name="us-east-1") for n in ("cloudwatch", "logs", "s3"))
    with report("ops_18430_fedwatch_energy_errors") as r:
        r.heading("ops 18430 - FedWatch and energy map")
        for fn in FNS:
            row = {}
            for metric in ("Invocations", "Errors", "Duration"):
                st = "Maximum" if metric == "Duration" else "Sum"
                for p in cw.get_metric_statistics(Namespace="AWS/Lambda", MetricName=metric, Dimensions=[{"Name": "FunctionName", "Value": fn}],
                                                  StartTime=datetime(2026, 12, 28, tzinfo=timezone.utc), EndTime=datetime.now(timezone.utc),
                                                  Period=86400, Statistics=[st]).get("Datapoints", []):
                    row.setdefault(p["Timestamp"].strftime("%m-%d"), [0, 0, 0])[("Invocations", "Errors", "Duration").index(metric)] = int(p[st])
            r.log("%s %s" % (fn, "  ".join("%s runs %d err %d max %ds" % (d, v[0], v[1], v[2] // 1000) for d, v in sorted(row.items())) or "no runs"))
            lines, token, pages = [], None, 0
            while pages < 30:
                kw = dict(logGroupName="/aws/lambda/" + fn, startTime=int((time.time() - 96 * 3600) * 1000), limit=10000)
                if token:
                    kw["nextToken"] = token
                try:
                    resp = logs.filter_log_events(**kw)
                except Exception as e:  # noqa: BLE001
                    r.warn("%s logs: %s" % (fn, type(e).__name__))
                    break
                for ev in resp.get("events", []):
                    m = ev.get("message", "")
                    if (PAT.search(m) or m.startswith("START")) and "REPORT RequestId" not in m:
                        t = datetime.fromtimestamp(ev["timestamp"] / 1000, timezone.utc).strftime("%m-%d %H:%M")
                        lines.append("%s %s" % (t, SCRUB.sub("<x>", " ".join(m.split()))[:300]))
                token, pages = resp.get("nextToken"), pages + 1
                if not token:
                    break
            r.log("%s: %d lines" % (fn, len(lines)))
            for ln in lines[-30:]:
                r.log("  " + ln)
        for k in KEYS:
            try:
                h = s3.head_object(Bucket="justhodl-dashboard-live", Key=k)
                r.log("%s %s %d bytes" % (k, h["LastModified"].strftime("%m-%d %H:%M"), h["ContentLength"]))
            except Exception as e:  # noqa: BLE001
                r.log("%s missing (%s)" % (k, type(e).__name__))


if __name__ == "__main__":
    main()
