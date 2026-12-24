"""ops 16013 - read-only: when the callers that do not say who they are ask our engines, and which engines of ours start in
the same minute, so the last ones can be found before the sign-in lock goes on. Findings sealed, nothing is changed."""
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import ast
import datetime as dt
import re
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
for p in ("aws/ops", "aws/ops/checks"):
    sys.path.insert(0, str(ROOT / p))
from ops_report import report  # noqa: E402
import boto3  # noqa: E402
from botocore.config import Config  # noqa: E402

CFG = Config(max_pool_connections=30, connect_timeout=10, read_timeout=30, retries={"max_attempts": 6})
logs = boto3.client("logs", region_name="us-east-1", config=CFG)
lam = boto3.client("lambda", region_name="us-east-1", config=CFG)
cw = boto3.client("cloudwatch", region_name="us-east-1", config=CFG)
SRC = next(ROOT.glob("aws/ops/*/ops_16005_sign_in_lock_engine_addresses.py")).read_text()
ENGINES = ast.literal_eval(re.search(r"^ENGINES = (\{.*?^\})", SRC, re.S | re.M)[1])
HOURS = 14


def asked(name):
    got = []
    for page in logs.get_paginator("filter_log_events").paginate(logGroupName="/aws/lambda/" + name, startTime=int((time.time() - HOURS * 3600) * 1000), filterPattern='"Python-urllib"', PaginationConfig={"MaxItems": 200}):
        got += [e["timestamp"] // 60000 for e in page["events"] if "[door]" in e["message"]]
    return name, got


def main():
    import sealed_report
    out = []
    with report("ops_16013_sign_in_lock_unnamed_callers") as rep:
        rep.heading("16013 - callers that do not say who they are")
        when = defaultdict(list)
        with ThreadPoolExecutor(10) as ex:
            for name, got in ex.map(asked, ENGINES):
                for m in got:
                    when[m].append(name)
        for m in sorted(when):
            out.append("%s  %s" % (dt.datetime.fromtimestamp(m * 60, dt.timezone.utc).strftime("%d %H:%M"), ", ".join(when[m])))
        names = [f["FunctionName"] for p in lam.get_paginator("list_functions").paginate() for f in p["Functions"]]
        minutes, start = set(when), dt.datetime.fromtimestamp((time.time() // 3600 - HOURS) * 3600, dt.timezone.utc)
        near = {x for m in minutes for x in (m - 2, m - 1, m)}
        runs = defaultdict(set)

        def batch(chunk):
            q = [{"Id": "m%d" % i, "MetricStat": {"Metric": {"Namespace": "AWS/Lambda", "MetricName": "Invocations", "Dimensions": [{"Name": "FunctionName", "Value": n}]}, "Period": 60, "Stat": "Sum"}} for i, n in enumerate(chunk)]
            got = []
            for page in cw.get_paginator("get_metric_data").paginate(MetricDataQueries=q, StartTime=start, EndTime=dt.datetime.now(dt.timezone.utc)):
                for r in page["MetricDataResults"]:
                    got += [(chunk[int(r["Id"][1:])], int(t.timestamp()) // 60) for t in r["Timestamps"]]
            return got
        # only the hours that hold such a question are read
        with ThreadPoolExecutor(6) as ex:
            for got in ex.map(batch, [names[i:i + 100] for i in range(0, len(names), 100)]):
                for n, m in got:
                    if m in near:
                        runs[n].add(m)
        groups, last = [], None
        for m in sorted(minutes):
            if last is None or m - last > 5:
                groups.append(set())
            groups[-1].add(m)
            last = m
        c = Counter()
        for n, ms in runs.items():
            c[n] = sum(any(x in ms for m in g for x in (m - 2, m - 1, m)) for g in groups)
        out.append("\n%d groups of questions; engines that ran in most of them:" % len(groups))
        out.extend("  %d  %s" % (v, k) for k, v in c.most_common(45) if k not in ENGINES)
        rep.lines.append("```\n" + sealed_report.seal("\n".join(out)) + "```\n")
        rep.log("done, findings sealed")


if __name__ == "__main__":
    main()
