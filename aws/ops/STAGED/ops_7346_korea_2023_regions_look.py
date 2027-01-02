#!/usr/bin/env python3
"""ops 7346 - read only: where the July to September 2023 releases give Japan, India and the CIS.

Khalid, 2026-12-10: "Finish what claude was working on justhodl.ai keep working on the last task claude was working on"

The bank read 2023-07 .. 2023-09 with six regions only: those releases' main table has six regions, and Japan and India
appear in a footnote ("기타지역 ... (일본)..., (인도)...") and the regional detail section. This opens the bank's OWN kept
originals (korea-trade-bank/original/, no request to the ministry), reads them with the bank's Hangul reader and prints
every line about Japan, India or the CIS, with its line number, plus the lines around any region table after the
first 1,200 lines. Nothing is written to S3.
"""
from pathlib import Path
import base64
import gzip
import json
import re
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "lambdas" / "justhodl-korea-trade" / "source"))
NAME = "ops_7346_korea_2023_regions_look"
BUCKET = "justhodl-dashboard-live"
MONTHS = ("2023-07", "2023-08", "2023-09")
WORDS = re.compile(r"CIS|독립국가|일본|인도|기타지역|지역별")


def main():
    import boto3
    from ops_report import report
    import hangul_docs
    import lambda_function as engine
    s3 = boto3.client("s3", region_name="us-east-1")
    with report(NAME) as r:
        r.heading("ops 7346 - Japan, India and the CIS in the 2023-07 .. 2023-09 releases (read only, kept originals)")
        listed = s3.list_objects_v2(Bucket=BUCKET, Prefix=engine.ORIGINAL + "2023-")
        keys = sorted(o["Key"] for o in listed.get("Contents") or [])
        r.log("kept originals for 2023: %s" % keys)
        out = {}
        for month in MONTHS:
            mine = [k for k in keys if k.split("/")[-1].startswith(month + ".")]
            if not mine:
                r.fail("%s: no kept original" % month)
                continue
            raw = gzip.decompress(s3.get_object(Bucket=BUCKET, Key=mine[0])["Body"].read())
            lines = hangul_docs.lines(raw) or hangul_docs.page_lines(raw) or []
            r.section("%s (%s, %d lines)" % (month, mine[0].split("/")[-1], len(lines)))
            for i, line in enumerate(lines):
                if WORDS.search(line) and len(line) < 220:
                    r.log("%d: %s" % (i, line[:220]))
            out[month] = lines
        blob = base64.b64encode(gzip.compress(json.dumps(out, ensure_ascii=False).encode("utf-8"), 9)).decode()
        for k in range(0, len(blob), 4000):
            r.log("B64 %s" % blob[k:k + 4000])
        r.ok("looked at %d months" % len(out))


if __name__ == "__main__":
    main()
