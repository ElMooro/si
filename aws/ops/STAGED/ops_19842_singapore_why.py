#!/usr/bin/env python3
"""ops 19842 - why Singapore's composite leading index (table M240421) did not reach the national statistics bank: the engine's own errors for that office, the tables
it did bank, and any series whose name says leading. Reads only."""
from pathlib import Path
import gzip
import json
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws/ops"))


def main():
    import re
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")
    src = (ROOT / "aws/lambdas/justhodl-national-stats/source/lambda_function.py").read_text()
    key = re.search(r'^STATUS\s*=\s*(.+)$', src, re.M).group(1)
    pre = re.search(r'^PREFIX\s*=\s*"([^"]+)"', src, re.M).group(1)
    key = pre + re.search(r'"([^"]+)"', key).group(1) if key.startswith("PREFIX") else re.search(r'"([^"]+)"', key).group(1)

    def doc(k):
        b = s3.get_object(Bucket="justhodl-dashboard-live", Key=k)["Body"].read()
        return json.loads(gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b)
    with report("ops_19842_singapore_why") as r:
        p = next(x for x in doc(key)["publishers"] if x["slug"] == "ns-singapore")
        r.log("read %s, tables %s, failed %s, left %s" % (p["read_at"], p["tables"], p["tables_failed"], p["tables_left"]))
        r.log("errors %s" % json.dumps(p["errors"]))
        have = doc(pre + "ns-singapore/series.json.gz")["series"]
        r.log("tables banked %s" % sorted({x["id"].split(".")[0] for x in have}))
        r.log("leading %s" % [(x["id"], x["name"], x["obs"][-1]) for x in have if "leading" in x["name"].lower()][:20])
        r.ok("read")


if __name__ == "__main__":
    main()
