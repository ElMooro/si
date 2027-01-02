#!/usr/bin/env python3
"""ops 19006 - read only: which yearly growth series the OECD's key indicator file (already kept daily) has for the rows still open."""
from pathlib import Path
import csv
import gzip
import io
import json
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME, BUCKET = "ops_19006_kei_china", "justhodl-dashboard-live"


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")
    with report(NAME) as rep:
        b = s3.get_object(Bucket=BUCKET, Key="data/warm/oecd/cycle/DF_KEI.csv.gz")["Body"].read()
        t = gzip.decompress(b).decode("utf-8", "replace")
        r = csv.DictReader(io.StringIO(t))
        print("cols", r.fieldnames)
        dims = [c for c in r.fieldnames if c.isupper() and c not in ("TIME_PERIOD", "OBS_VALUE", "OBS_STATUS", "DATAFLOW", "STRUCTURE", "STRUCTURE_ID", "ACTION", "UNIT_MULT", "DECIMALS", "BASE_PER")]
        got = {}
        for x in r:
            k = ".".join(str(x[c]) for c in dims)
            if x.get("REF_AREA") in ("CHN", "JPN", "CHE", "CHL") or (x.get("MEASURE") == "B1GQ_Q"):
                got.setdefault(k, []).append((x["TIME_PERIOD"], x["OBS_VALUE"]))
        print("dims", dims, len(got))
        for k, v in sorted(got.items()):
            v.sort()
            if v[-1][0] >= "2026" and (".GY" in k or "B1GQ_Q" in k):
                print("kei", k, v[-6:])
        rep.kv(series=len(got))
    print("GREEN")


if __name__ == "__main__":
    main()
