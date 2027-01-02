#!/usr/bin/env python3
"""ops 16409 - takes away the working files that ops 16400-16403 of this same task left under data/world-curves/_dev/ (raw copies
of publishers' answers, read by nothing).  Lists them first; touches nothing outside that folder."""
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
BUCKET, FOLDER = "justhodl-dashboard-live", "data/world-curves/_dev/"


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", "us-east-1")
    with report("ops_16409_world_curves_tidy") as r:
        keys = [(o["Key"], o["Size"]) for p in s3.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix=FOLDER) for o in p.get("Contents", [])]
        r.log("%d files, %d bytes: %s" % (len(keys), sum(b for _k, b in keys), [k.rsplit("/", 1)[1] for k, _b in keys]))
        for k, _b in keys:
            if k.startswith(FOLDER) and k != FOLDER:
                s3.delete_object(Bucket=BUCKET, Key=k)
        left = s3.list_objects_v2(Bucket=BUCKET, Prefix=FOLDER).get("KeyCount", 0)
        (r.ok if not left else r.fail)("left in the folder: %d" % left)


if __name__ == "__main__":
    main()
