#!/usr/bin/env python3
"""ops 19632 - did tonight's own run of Asset returns (22:23 UTC) use the repaired version?  If the old one ran, the repository's engine runs once more so
that the readers of 23:33 and 00:35 UTC find the repaired lines.  Counts only in this report."""
from pathlib import Path
import gzip
import json
import sys

ROOT = Path(__file__).resolve().parents[3]
for p in ("aws/ops", "aws/shared", "aws/lambdas/justhodl-asset-returns/source"):
    sys.path.insert(0, str(ROOT / p))


def main():
    from ops_report import report
    import boto3
    import lambda_function as L
    s3 = boto3.client("s3", region_name="us-east-1")

    def read(key):
        b = s3.get_object(Bucket="justhodl-dashboard-live", Key=key)["Body"].read()
        return json.loads(gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b)

    def look(r):
        d = read("data/asset-returns.json")
        x = read(L.bank_key("XLU"))
        r.log("document %s written %s, closes of %s; XLU bank has plain closes and payouts: %s, last day %s" % (d["version"], s3.head_object(Bucket="justhodl-dashboard-live", Key="data/asset-returns.json")["LastModified"], d.get("as_of"), bool(x.get("px") and x.get("pay")), x["rows"][-1][0]))
        return d["version"] == L.VERSION and bool(x.get("pay"))
    with report("ops_19632_asset_returns_tonight") as r:
        c = boto3.client("lambda", region_name="us-east-1").get_function_configuration(FunctionName="justhodl-asset-returns")
        r.log("in AWS since %s, %s MB" % (c["LastModified"], c["MemorySize"]))
        if not look(r):
            r.log("the old version ran: running the repaired one, %s" % L.lambda_handler())
            if not look(r):
                sys.exit(1)
        r.ok("repaired lines in place")


if __name__ == "__main__":
    main()
