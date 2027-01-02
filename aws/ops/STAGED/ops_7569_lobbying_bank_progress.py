#!/usr/bin/env python3
"""ops 7569 - read only: how far the lobbying backfill (workflow lobbying-backfill.yml) has got, quarter by quarter.

For the lobbying panel rebuild (his "Rebuild it", 2026-12-12). Reads data/lobbying-bank/*.json.gz: records, the
API's filing count, next page, saved time. Writes only this report.
"""
from pathlib import Path
import gzip
import json
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7569_lobbying_bank_progress"


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")
    with report(NAME) as r:
        r.heading("ops 7569 - lobbying bank progress")
        objs = s3.list_objects_v2(Bucket="justhodl-dashboard-live", Prefix="data/lobbying-bank/").get("Contents", [])
        if not objs:
            r.log("no bank files yet")
        for o in sorted(objs, key=lambda o: o["Key"]):
            if not o["Key"].endswith(".gz"):
                continue
            d = json.loads(gzip.decompress(s3.get_object(Bucket="justhodl-dashboard-live", Key=o["Key"])["Body"].read()))
            pages_total = -(-int(d.get("count") or 0) // 25)
            r.log(f"{d['quarter']}: page {d.get('next_page')} of ~{pages_total}, {len(d['records'])} records, complete "
                  f"{d.get('complete')}, saved {d.get('updated_at')} ({o['LastModified']:%H:%M:%S}), {o['Size']:,} bytes")
        r.ok("read")


if __name__ == "__main__":
    main()
