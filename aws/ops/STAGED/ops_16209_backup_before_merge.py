"""Keeps a private copy of the earnings call scores before the repaired engine merges the same call listed under many
tickers (Khalid, 2026-12-23 17:39 UTC page audit). Copies one object inside the bucket; changes nothing else.
"""
from pathlib import Path
import sys

import boto3

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

BUCKET, KEY = "justhodl-dashboard-live", "screener/earnings-sentiment.json"
with report("ops_16209_backup_before_merge") as r:
    s3 = boto3.client("s3", region_name="us-east-1")
    dest = "backups/page-audit-20261223/earnings-sentiment.json.bak"
    size = s3.head_object(Bucket=BUCKET, Key=KEY)["ContentLength"]
    s3.copy_object(Bucket=BUCKET, Key=dest, CopySource={"Bucket": BUCKET, "Key": KEY})
    ok = s3.head_object(Bucket=BUCKET, Key=dest)["ContentLength"] == size
    (r.ok if ok else r.fail)("copy kept, %d bytes" % size)
