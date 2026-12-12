#!/usr/bin/env python3
"""Load one quarter of Lobbying Disclosure Act filings from lda.gov into the lobbying bank (justhodl-lobbying-intel).

Run by .github/workflows/lobbying-backfill.yml, one job per quarter. The anonymous API allows 15 requests a minute
and 25 filings a page, so a full quarter (~27,000 filings, ~1,100 pages) takes about 80 minutes. The file is saved
every 40 pages with the next page number, so a rerun picks up where the last one stopped.

  python3 scripts/lobbying_backfill.py --quarter 2026-Q3 --max-minutes 320
"""
import argparse
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "aws" / "lambdas" / "justhodl-lobbying-intel" / "source"))
import lda_bank as B  # noqa: E402


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--quarter", required=True)
    ap.add_argument("--max-minutes", type=float, default=320)
    ap.add_argument("--restart", action="store_true", help="start the quarter over")
    a = ap.parse_args()
    import boto3
    s3 = boto3.client("s3", region_name="us-east-1")
    doc = B.empty_quarter(a.quarter) if a.restart else B.load_quarter(s3, a.quarter)
    if doc.get("complete") and not a.restart:
        print(f"{a.quarter}: already complete with {len(doc['records'])} records")
        return 0
    reader = B.Reader(deadline=time.time() + a.max_minutes * 60)
    t0 = time.time()
    print(f"{a.quarter}: starting at page {doc.get('next_page')}, {len(doc['records'])} records on file")
    pages = B.fetch_quarter_pages(reader, doc, save_every=40, on_save=lambda d: B.save_quarter(s3, d))
    size = B.save_quarter(s3, doc)
    print(f"{a.quarter}: {pages} pages in {(time.time() - t0) / 60:.1f} min, {reader.n_requests} requests, "
          f"{reader.n_throttled} throttled, {len(doc['records'])} records of {doc.get('count')} filings, "
          f"complete={doc['complete']}, {size:,} bytes gzip, {len(doc['issue_names'])} issue names")
    return 0 if doc["complete"] else 3


if __name__ == "__main__":
    sys.exit(main())
