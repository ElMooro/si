#!/usr/bin/env python3
"""ops 8173 - delete the private scratch copy that ops 8170 wrote for the carry trade build (ops-scratch/8170-carry-inputs.json.gz).

ops 8170's report printed a 3-day signed link to that object; the link named the access key id, which the secret scan
refuses. The report line is redacted in the same commit; deleting the object makes the old link worthless too.
"""
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_8173_carry_scratch_cleanup"
BUCKET, KEY = "justhodl-dashboard-live", "ops-scratch/8170-carry-inputs.json.gz"


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")
    with report(NAME) as r:
        r.heading("ops 8173 - delete ops 8170's private scratch copy")
        s3.delete_object(Bucket=BUCKET, Key=KEY)
        try:
            s3.head_object(Bucket=BUCKET, Key=KEY)
            r.fail("the object is still there")
            sys.exit(1)
        except s3.exceptions.ClientError:
            r.ok("deleted s3://%s/%s" % (BUCKET, KEY))


if __name__ == "__main__":
    main()
