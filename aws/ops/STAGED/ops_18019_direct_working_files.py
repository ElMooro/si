#!/usr/bin/env python3
"""ops 18019 - removes the working files this task made while matching FRED's numbers to their publishers (ops 18002-18018 wrote
them: _survey and _fred_now.json.gz, a copy of FRED's histories for the comparison, and the _match_* results). Nothing reads them any more.
Lists the folder first and touches only those names; anything else in it is listed and stays."""
from pathlib import Path
import re
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
BUCKET, PRE = "justhodl-dashboard-live", "data/warm/fred-direct/"
MINE = re.compile(r"^data/warm/fred-direct/(_fred_now|_survey|_match_[A-Za-z0-9_-]+)\.json\.gz$")


def main():
    import boto3
    from ops_report import report
    with report("ops_18019_direct_working_files") as r:
        s3 = boto3.client("s3", region_name="us-east-1")
        got = [o for p in s3.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix=PRE) for o in p.get("Contents", [])]
        mine = [o for o in got if MINE.match(o["Key"])]
        r.log("in the folder: %s" % [(o["Key"][len(PRE):], o["Size"], str(o["LastModified"])[:16]) for o in got])
        r.log("staying: %s" % [o["Key"][len(PRE):] for o in got if o not in mine])
        assert len(mine) <= 40 and all(str(o["LastModified"]) >= "2026-12-25" or "_match_" in o["Key"] or "_fred_now" in o["Key"] for o in mine)
        for o in mine:
            s3.delete_object(Bucket=BUCKET, Key=o["Key"])
        r.ok("%d working files removed, %.1f MB" % (len(mine), sum(o["Size"] for o in mine) / 1e6))
        r.kv(problems=0)


if __name__ == "__main__":
    main()
