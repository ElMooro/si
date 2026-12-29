"""ops 18425 (read only) - failing-engines task, Dec 29: runs and errors per UTC day, Dec 24-29, from CloudWatch metrics (the
log filter of ops 18424 read only a first page), for the engines behind the Dec 29 freshness notice, the two other engines
that ask the IMF's map service (portwatch, trade nowcast) and port cargo. Nothing is invoked or changed."""
from pathlib import Path
import sys
from datetime import datetime, timezone

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "aws" / "ops"), str(ROOT / "aws" / "shared")]
FNS = ("justhodl-port-cargo", "justhodl-portwatch", "justhodl-trade-nowcast", "justhodl-ici-flows", "justhodl-repo",
       "justhodl-data-library", "justhodl-katlin", "justhodl-usgov-direct", "justhodl-theme-classifier")


def main():
    import boto3
    from ops_report import report
    cw = boto3.client("cloudwatch", region_name="us-east-1")
    start, end = datetime(2026, 12, 24, tzinfo=timezone.utc), datetime(2026, 12, 29, 10, tzinfo=timezone.utc)
    with report("ops_18425_daily_runs_metrics") as r:
        r.heading("ops 18425 - runs and errors per day")
        for fn in FNS:
            row = {}
            for metric in ("Invocations", "Errors"):
                pts = cw.get_metric_statistics(Namespace="AWS/Lambda", MetricName=metric, Dimensions=[{"Name": "FunctionName", "Value": fn}],
                                               StartTime=start, EndTime=end, Period=86400, Statistics=["Sum"]).get("Datapoints", [])
                for p in pts:
                    row.setdefault(p["Timestamp"].strftime("%m-%d"), [0, 0])[0 if metric == "Invocations" else 1] = int(p["Sum"])
            r.log("%s %s" % (fn, "  ".join("%s %d/%d" % (d, v[0], v[1]) for d, v in sorted(row.items())) or "no runs"))


if __name__ == "__main__":
    main()
