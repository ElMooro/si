#!/usr/bin/env python3
"""ops 15806 - removes the working files this build left behind (Khalid Dec 23 03:47 UTC): only data/em-baskets/_dev/*, all written by ops 15800, 15801 and 15804
and by nothing else.  Lists them first and stops if one is not on the list of names those ops write.  The bank and its .before-15805 copies stay."""
from pathlib import Path
import re
import sys

import boto3

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
B, PRE = "justhodl-dashboard-live", "data/em-baskets/_dev/"


def main():
    from ops_report import report
    with report("ops_15806_em_baskets_tidy") as r:
        s3 = boto3.client("s3", region_name="us-east-1")
        rows = [o for p in s3.get_paginator("list_objects_v2").paginate(Bucket=B, Prefix=PRE) for o in p.get("Contents", [])]
        for o in rows:
            r.log("%s %d bytes %s" % (o["Key"], o["Size"], o["LastModified"].isoformat()))
        odd = [o["Key"] for o in rows if not re.fullmatch(PRE + NAMES, o["Key"]) or o["LastModified"].strftime("%Y-%m-%d") != "2026-12-23"]
        if odd:
            r.fail("not written by this build, nothing removed: %s" % odd[:10])
            sys.exit(1)
        for o in rows:
            s3.delete_object(Bucket=B, Key=o["Key"])
        left = s3.list_objects_v2(Bucket=B, Prefix=PRE).get("KeyCount")
        (r.ok if not left else r.fail)("%d working files removed, %d left" % (len(rows), left))


NAMES = r"(?:[a-z0-9_-]+\.json|(?:h|holes)_[A-Z]+\.json\.gz|frontier_funds\.json\.gz|funds_daily\.json\.gz)"        # what ops 15800, 15801 and 15804 put there

if __name__ == "__main__":
    main()
