"""ops 16030 - read-only: have any engines failed, or been refused by our own lock, since it went on (Dec 25 19:29 UTC)?
Compares each engine's errors with the 24 hours before. Findings sealed."""
from pathlib import Path
import datetime as dt
import sys
import time
from concurrent.futures import ThreadPoolExecutor

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "aws/ops/checks"), str(ROOT / "aws/ops"), str(ROOT / "aws/shared")]
import boto3  # noqa: E402
import sealed_report  # noqa: E402
from ops_report import report  # noqa: E402

ON = dt.datetime(2026, 12, 25, 19, 29, tzinfo=dt.timezone.utc)
cw, lam, logs = (boto3.client(s, "us-east-1") for s in ("cloudwatch", "lambda", "logs"))


def sums(names, metric, start, end):
    got = {}

    def part(chunk):
        q = [{"Id": "m%d" % i, "MetricStat": {"Metric": {"Namespace": "AWS/Lambda", "MetricName": metric, "Dimensions": [{"Name": "FunctionName", "Value": n}]}, "Period": 60 if end - start < dt.timedelta(hours=3) else 3600, "Stat": "Sum"}} for i, n in enumerate(chunk)]
        r = {}
        for p in cw.get_paginator("get_metric_data").paginate(MetricDataQueries=q, StartTime=start, EndTime=end):
            for m in p["MetricDataResults"]:
                n = chunk[int(m["Id"][1:])]
                r[n] = r.get(n, 0) + sum(m["Values"])
        return r
    with ThreadPoolExecutor(3) as ex:
        for r in ex.map(part, [names[i:i + 400] for i in range(0, len(names), 400)]):
            got.update(r)
    return got


def refused(name):
    hits = []
    for pat in ('"HTTP Error 401"', '"HTTP Error 403"', '"[door]"'):
        try:
            for e in logs.filter_log_events(logGroupName="/aws/lambda/" + name, startTime=int(ON.timestamp() * 1000), filterPattern=pat, limit=4)["events"]:
                hits.append(e["message"].strip()[:260])
        except logs.exceptions.ResourceNotFoundException:
            break
        except Exception as e:  # noqa: BLE001
            hits.append("could not look: " + type(e).__name__)
            time.sleep(1)
    return name, hits


def main():
    out = []
    with report("ops_16030_engines_since_the_lock") as rep:
        names = [f["FunctionName"] for p in lam.get_paginator("list_functions").paginate() for f in p["Functions"]]
        now = dt.datetime.now(dt.timezone.utc)
        ran, bad = sums(names, "Invocations", ON, now), sums(names, "Errors", ON, now)
        before = sums(names, "Errors", ON - dt.timedelta(hours=24), ON)
        used = sorted(n for n, v in ran.items() if v)
        out.append("%s to %s: %d engines ran, %d times, %d errors" % (ON, now, len(used), sum(ran.values()), sum(bad.values())))
        out += ["ERRORS %s: %d of %d runs (24 h before: %d)" % (n, v, ran.get(n, 0), before.get(n, 0)) for n, v in sorted(bad.items()) if v]
        with ThreadPoolExecutor(6) as ex:
            for n, h in ex.map(refused, used):
                out += ["%s | %s" % (n, x) for x in h]
        rep.lines.append("```\n" + sealed_report.seal("\n".join(out)) + "```\n")
        rep.log("done, findings sealed")


if __name__ == "__main__":
    main()
