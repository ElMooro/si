#!/usr/bin/env python3
"""ops 16403 - READ-ONLY.  What the system already keeps of other countries' daily yields (Trading Economics, TradingView
bars, the bond war room), for the world yield curves engine (Khalid Dec 23 19:31 UTC)."""
import gzip
import json
import pathlib
import re
import sys

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
BUCKET = "justhodl-dashboard-live"


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", "us-east-1")

    def keys(p, most=6000):
        out = []
        for page in s3.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix=p, PaginationConfig={"MaxItems": most}):
            out += [(o["Key"], o["Size"], o["LastModified"].strftime("%m-%d")) for o in page.get("Contents") or []]
        return out
    with report("ops_16403_world_curves_places") as r:
        for p in ("data/warm/te-yields/", "data/warm/bond-warroom/", "data/warm/tv-bars/", "data/series-cache/TVC", "data/series-cache/tvc", "data/series-cache/"):
            q = keys(p)
            pick = [k for k in q if re.search(r"10.?y", k[0], re.I)]
            r.log("%s %d files | sample %s | 10y %d %s" % (p, len(q), q[:4], len(pick), pick[:20]))
            for k, _s, _d in (pick or q)[:2]:
                b = s3.get_object(Bucket=BUCKET, Key=k)["Body"].read()
                b = gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b
                r.log("  %s: %s ... %s" % (k, b[:260].decode("utf-8", "replace"), b[-160:].decode("utf-8", "replace")))
        r.ok("done")


if __name__ == "__main__":
    main()
