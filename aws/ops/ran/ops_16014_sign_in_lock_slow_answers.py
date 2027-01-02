"""ops 16014 - read-only: how long the slow engines took to answer before and after the sign-in door was put in front of them
(Dec 23, 19:37 UTC), and what they said last. Findings sealed, nothing is changed."""
from pathlib import Path
import datetime as dt
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
for p in ("aws/ops", "aws/ops/checks"):
    sys.path.insert(0, str(ROOT / p))
from ops_report import report  # noqa: E402
import boto3  # noqa: E402

cw, logs, lam = (boto3.client(x, region_name="us-east-1") for x in ("cloudwatch", "logs", "lambda"))


def main():
    import sealed_report
    out = []
    with report("ops_16014_sign_in_lock_slow_answers") as rep:
        rep.heading("16014 - slow answers before and after the door")
        now = dt.datetime.now(dt.timezone.utc)
        for n in ("securities-banking-agent", "volatility-monitor-agent", "xccy-basis-agent", "justhodl-news-sentiment"):
            c = lam.get_function_configuration(FunctionName=n)
            out.append("\n%s timeout %s memory %s" % (n, c["Timeout"], c["MemorySize"]))
            got = cw.get_metric_statistics(Namespace="AWS/Lambda", MetricName="Duration", Dimensions=[{"Name": "FunctionName", "Value": n}], StartTime=now - dt.timedelta(days=6), EndTime=now, Period=3600, Statistics=["Maximum", "Average", "SampleCount"])["Datapoints"]
            for d in sorted(got, key=lambda d: d["Timestamp"])[-30:]:
                out.append("  %s  n %d  avg %.1f s  max %.1f s" % (d["Timestamp"].strftime("%d %H"), d["SampleCount"], d["Average"] / 1000, d["Maximum"] / 1000))
            ev = logs.filter_log_events(logGroupName="/aws/lambda/" + n, startTime=int((time.time() - 3 * 3600) * 1000), limit=80)["events"]
            out.extend("    " + e["message"].strip()[:170] for e in ev[-22:])
        rep.lines.append("```\n" + sealed_report.seal("\n".join(out)) + "```\n")
        rep.log("done, findings sealed")


if __name__ == "__main__":
    main()
