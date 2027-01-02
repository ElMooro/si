#!/usr/bin/env python3
"""ops 18020 - do the engines that now carry the publishers' stand-in still run clean? Read-only: AWS's own counts of runs and
errors per engine since its package was last changed, next to the seven days before. Starts no engine. Prints no keys."""
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[3]
for p in ("aws/ops", "scripts/direct_sources"):
    sys.path.insert(0, str(ROOT / p))


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    import install_stand_in as I
    c = Config(max_pool_connections=16, retries={"max_attempts": 8, "mode": "adaptive"})
    lam, cw = boto3.client("lambda", region_name="us-east-1", config=c), boto3.client("cloudwatch", region_name="us-east-1", config=c)
    now = datetime.now(timezone.utc)
    names = [e for e in I.engines() if "direct_stand_in" in (ROOT / "aws/lambdas" / e / "source/lambda_function.py").read_text(encoding="utf-8", errors="replace")]

    def total(fn, metric, a, b):
        d = cw.get_metric_statistics(Namespace="AWS/Lambda", MetricName=metric, Dimensions=[{"Name": "FunctionName", "Value": fn}], StartTime=a, EndTime=b, Period=3600, Statistics=["Sum"])
        return int(sum(x["Sum"] for x in d["Datapoints"]))

    def one(fn):
        t = datetime.strptime(lam.get_function_configuration(FunctionName=fn)["LastModified"][:19], "%Y-%m-%dT%H:%M:%S").replace(tzinfo=timezone.utc)
        if t < datetime(2026, 12, 25, 0, 40, tzinfo=timezone.utc):                               # its group has not gone out yet
            return fn, t, (0, 0), (0, 0)
        a = (t + timedelta(minutes=59)).replace(minute=0, second=0, microsecond=0)               # the first whole hour after the change
        after = (total(fn, "Invocations", a, now), total(fn, "Errors", a, now)) if a < now else (0, 0)
        return fn, t, after, (total(fn, "Invocations", t - timedelta(days=7), t), total(fn, "Errors", t - timedelta(days=7), t))
    with report("ops_18020_engines_after_stand_in") as r:
        with ThreadPoolExecutor(8) as ex:
            got = list(ex.map(one, names))
        got = [g for g in got if g[1] >= datetime(2026, 12, 25, 0, 40, tzinfo=timezone.utc)]
        ran = [g for g in got if g[2][0]]
        r.log("%d engines carry it, %d have run since, %d runs, %d errors" % (len(got), len(ran), sum(g[2][0] for g in ran), sum(g[2][1] for g in ran)))
        r.section("engines with an error since: engine | changed | runs, errors since | runs, errors in the week before")
        for fn, t, a, b in got:
            if a[1]:
                r.lines.append("%s | %s | %s | %s" % (fn, str(t)[:16], a, b))
        r.section("ran clean since")
        r.lines.append(", ".join("%s %d" % (g[0], g[2][0]) for g in ran if not g[2][1]))
        r.kv(problems=0)


if __name__ == "__main__":
    main()
