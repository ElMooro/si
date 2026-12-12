#!/usr/bin/env python3
"""ops 7563 - read only: which series of chart-macro's default preset (SPY vs Khalid Index) comes back empty.

ops 7562 saw one "No data" row in chart-macro's stats panel. Invokes justhodl-chart-data for both default series and
reads data/khalid-index.json's shape. Writes only this report.
"""
from pathlib import Path
import json
import sys

import boto3

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7563_chart_macro_default_probe"


def main():
    from ops_report import report
    lam = boto3.client("lambda", region_name="us-east-1")
    s3 = boto3.client("s3", region_name="us-east-1")
    with report(NAME) as r:
        r.heading("ops 7563 - chart-macro default preset probe")
        for q in ({"series": "SPY", "kind": "stock", "from": "2025-12-01"}, {"series": "khalid_index", "kind": "internal", "from": "2025-12-01"}):
            ev = {"queryStringParameters": q, "rawQueryString": "&".join("%s=%s" % kv for kv in q.items()),
                  "requestContext": {"http": {"method": "GET"}}, "headers": {}}
            res = lam.invoke(FunctionName="justhodl-chart-data", Payload=json.dumps(ev).encode())
            raw = res["Payload"].read().decode()
            try:
                body = json.loads(json.loads(raw).get("body") or "{}")
            except Exception:  # noqa: BLE001
                body = {}
            data = body.get("data") or []
            r.log("%s: error %s, %d points, first %s, last %s, keys %s, note %s" % (
                q["series"], res.get("FunctionError"), len(data), data[:1], data[-1:], list(body)[:8], str(body.get("error") or body.get("note") or "")[:200]))
        try:
            o = s3.get_object(Bucket="justhodl-dashboard-live", Key="data/khalid-index.json")
            d = json.loads(o["Body"].read())
            h = d.get("history")
            r.log("khalid-index.json written %s, keys %s, history %s (%s), score %s" % (
                o["LastModified"].isoformat(), list(d)[:15], type(h).__name__, len(h) if hasattr(h, "__len__") else None, d.get("score")))
            if isinstance(h, list) and h:
                r.log("history first %s last %s" % (json.dumps(h[0])[:200], json.dumps(h[-1])[:200]))
        except Exception as e:  # noqa: BLE001
            r.log("khalid-index.json: %s" % str(e)[:200])
        r.ok("probe ran")


if __name__ == "__main__":
    main()
