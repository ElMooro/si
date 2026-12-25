#!/usr/bin/env python3
"""ops 17908 - which histories the system already keeps that "Moves" on the phone can measure a move against. Read only: names,
counts and dates, no figures."""
from pathlib import Path
import gzip
import json
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "aws" / "ops")]
B = "justhodl-dashboard-live"


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1", config=Config(max_pool_connections=40))

    def ls(p, most=4000, bucket=B):
        out = []
        for g in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=p):
            out += [(o["Key"], o["Size"], o["LastModified"].strftime("%m-%d")) for o in g.get("Contents", [])]
            if len(out) >= most:
                break
        return out

    def rd(k):
        b = s3.get_object(Bucket=B, Key=k)["Body"].read()
        return json.loads(gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b)

    def shape(x, n=0):
        if isinstance(x, dict):
            return "{" + ", ".join(f"{k}:{shape(v, n + 1) if n < 2 else type(v).__name__}" for k, v in list(x.items())[:14]) + (" ..%d" % len(x) if len(x) > 14 else "") + "}"
        if isinstance(x, list):
            return f"[{len(x)} x {shape(x[-1], n + 1) if x and n < 3 else ''}]"
        return x[:12] if isinstance(x, str) and len(x) < 40 and x[:2] in ("19", "20") else type(x).__name__
    with report("ops_17908_moves_sources") as r:
        for p in ("risk-engine-bank/v1/", "asset-performance-bank/v2/", "quant-tools-bank/v1/", "asset-picker-bank/pm/", "beta-leaders-bank/v1/", "surprise-bank/", "release-history/", "em-baskets-bank/v1/"):
            l = ls(p)
            r.log(f"## {p}: {len(l)} files, {sum(x[1] for x in l) // 1000} KB, newest {max((x[2] for x in l), default='')}, " + " ".join(x[0].rsplit('/', 1)[1].split('.')[0] for x in l[:70]))
            if l:
                try:
                    r.log("   shape " + shape(rd(l[len(l) // 2][0]))[:500])
                except Exception as e:
                    r.log(f"   {type(e).__name__}")
        for p in ("data/etf-flow-hist/", "data/warm/tv-bars/universe/US__", "data/dark-pool-weekly/t/", "data/stock-signals/t/", "data/warm/polygon-full/", "data/warm/free-lanes/", "data/warm/natstats/", "data/plumbing-gauges/", "data/repo/", "data/warm/nyfed-full/", "data/warm/ofr/", "data/campaign-scan/", "data/sec-ftd/"):
            l = ls(p, 9000)
            r.log(f"## {p}: {len(l)} files, {sum(x[1] for x in l) // 1000} KB, newest {max((x[2] for x in l), default='')}, " + " ".join(x[0][len(p):] for x in l[:12]))
            if l:
                try:
                    k = min(l, key=lambda x: abs(x[1] - 40000))[0]
                    r.log(f"   {k[len(p):]} shape " + shape(rd(k))[:600])
                except Exception as e:
                    r.log(f"   {type(e).__name__}")
        r.ok("read")


if __name__ == "__main__":
    main()
