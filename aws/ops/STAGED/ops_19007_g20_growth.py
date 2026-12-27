#!/usr/bin/env python3
"""ops 19007 - read only: China's published growth in the OECD's G20 file already kept (its exact key), and the export and price series of
the direct bank for the rows still open."""
from pathlib import Path
import gzip
import json
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME, BUCKET = "ops_19007_g20_growth", "justhodl-dashboard-live"


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")
    with report(NAME) as rep:
        r = s3.get_object(Bucket=BUCKET, Key="data/warm/oecd/data/DSD_NAMAIN1@DF_QNA_EXPENDITURE_GROWTH_G20.dat.gz")
        t = gzip.decompress(r["Body"].read()).decode("utf-8", "replace")
        print("meta", json.dumps(r.get("Metadata"))[:400], t[:700].replace("\n", " / "))
        lines = [x for x in t.splitlines() if "CHN" in x and "B1GQ" in x and ("2026" in x or "2025-Q4" in x)]
        for x in lines[:40]:
            print("chn", x[:400])
        r = s3.get_object(Bucket=BUCKET, Key="data/warm/oecd/catalog.json.gz")
        c = json.loads(gzip.decompress(r["Body"].read()))
        for f in c.get("dataflows") or []:
            if "GROWTH_G20" in f["id"]:
                print("flow", json.dumps(f)[:300])
        try:
            o = s3.list_objects_v2(Bucket=BUCKET, Prefix="data/warm/oecd/", MaxKeys=30, Delimiter="/")
            print("dirs", [p["Prefix"] for p in o.get("CommonPrefixes") or []], [k["Key"] for k in o.get("Contents") or []])
        except Exception as e:
            print("dirs", e)
        rep.kv(lines=len(lines))
    print("GREEN")


if __name__ == "__main__":
    main()
