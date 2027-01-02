"""ops 16047 - once: takes the refusals of gateways that can't reach JustHodl (aws/ops/checks/reach.py) off the stranger watch's refused counts of Dec 29 and 30, 2026, which
were counted before the watch told them apart. A second run changes nothing. Prints counts only."""
from datetime import datetime, timezone
from pathlib import Path
import sys

import boto3

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "scripts"), str(ROOT / "aws/ops/checks"), str(ROOT / "aws/ops"), str(ROOT / "aws/shared")]
import stranger_watch as w  # noqa: E402
from ops_report import report  # noqa: E402
from reach import Reach  # noqa: E402

AT = lambda d, h: datetime(2026, 12, d, h, tzinfo=timezone.utc)  # noqa: E731
WINDOWS = {"2026-12-29": (AT(28, 20), AT(29, 20)), "2026-12-30": (AT(29, 20), AT(30, 14))}      # the hours that the looks of each day read


def main():
    s, store = boto3.Session(region_name="us-east-1"), w.Store()
    r, v2, cw = Reach(s), s.client("apigatewayv2"), s.client("cloudwatch")
    with report("ops_16047_refusals_of_other_projects") as rep:
        apart = [a["ApiId"] for p in v2.get_paginator("get_apis").paginate() for a in p["Items"] if not r.gateway(a["ApiId"])]
        off = {day: sum(int(x["Sum"]) for i in apart for x in cw.get_metric_statistics(Namespace="AWS/ApiGateway", MetricName="4xx", Dimensions=[{"Name": "ApiId", "Value": i}], StartTime=a, EndTime=b, Period=3600,
                                                                                    Statistics=["Sum"])["Datapoints"]) for day, (a, b) in WINDOWS.items()}
        record = store.get("counts.json", {})
        if record.get("refusals_of_other_projects_taken_off") or any(record["days"][d]["by_place"]["the gateways"]["refused"] < n for d, n in off.items()):
            rep.log("nothing changed: done before, or the counts don't fit")
            return
        for d, n in off.items():
            record["days"][d]["refused"] -= n
            record["days"][d]["by_place"]["the gateways"]["refused"] -= n
        record["refusals_of_other_projects_taken_off"] = off
        w.totals(record)
        store.put("counts.json", record)
        rep.log("taken off: %s; since the lock now: %s" % (off, record["total_since_the_lock"]))


if __name__ == "__main__":
    main()
