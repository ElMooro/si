#!/usr/bin/env python3
"""ops 18903 - read only: how September's verified coding rows are built (public MBPP and APPS problems), so that the coding AI can keep
building on them (Khalid Dec 27 14:44 UTC: "we can also add it to my ai coding and keep building on it"). Changes nothing."""
import collections
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
B, P = "justhodl-ai-857687956942", "factory/curriculum/code/verified/"


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")
    with report("ops_18903_september_rows_shape") as r:
        keys = [o["Key"] for p in s3.get_paginator("list_objects_v2").paginate(Bucket=B, Prefix=P) for o in p.get("Contents", [])]
        r.log("%d files" % len(keys))
        c, seen = collections.Counter(), {}
        for k in keys[:: max(1, len(keys) // 60)]:
            d = json.loads(s3.get_object(Bucket=B, Key=k)["Body"].read())
            f = str(d.get("family") or d.get("task_id") or k.split("/")[-1])[:30]
            c[(f.split("-")[0], tuple(sorted(d))[:20])] += 1
            seen.setdefault(f.split("/")[0].split("-")[0], (k, d))
        for x, n in c.most_common(8):
            r.log("%d x %s" % (n, x))
        for f, (k, d) in list(seen.items())[:5]:
            r.log("%s %s" % (k, json.dumps({a: (str(b)[:700] if not isinstance(b, (int, float)) else b) for a, b in d.items()})[:3500]))


if __name__ == "__main__":
    main()
