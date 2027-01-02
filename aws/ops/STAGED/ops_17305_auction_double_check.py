#!/usr/bin/env python3
"""ops 17305 - read-only: every 2024-2026 sale on the auctions page beside Treasury's own list (its data service), so a sale counted
twice or left out shows by day, maturity and size."""
from pathlib import Path
import collections
import gzip
import json
import sys
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
API = ("https://api.fiscaldata.treasury.gov/services/api/fiscal_service/v1/accounting/od/auctions_query?fields=cusip,auction_date,issue_date,security_type,security_term,"
       "offering_amt,bid_to_cover_ratio,cash_management_bill_cmb,inflation_index_security,floating_rate&filter=auction_date:gte:%s&sort=auction_date&page[size]=5000")


def main():
    from ops_report import report
    import boto3
    with report("ops_17305_auction_double_check") as r:
        s3 = boto3.client("s3", region_name="us-east-1")
        raw = s3.get_object(Bucket="justhodl-dashboard-live", Key="data/auction-lab/history.json")["Body"].read()
        h = json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)["cols"]
        page = collections.defaultdict(list)
        n = collections.Counter()
        for d, k, bn, cov in zip(h["d"], h["k"], h["bn"], h["cov"]):
            if d >= "2024-01-01":
                page[(d, k)].append((bn, cov))
                n[d[:4] + k] += 1
        with urllib.request.urlopen(urllib.request.Request(API % "2024-01-01", headers={"User-Agent": "jh-ops"}), timeout=60) as x:
            rows = json.loads(x.read())["data"]
        own = collections.defaultdict(list)
        m = collections.Counter()

        def num(v):
            try:
                return float(v)
            except (TypeError, ValueError):
                return None
        for q in rows:
            if num(q["bid_to_cover_ratio"]) is None:
                continue
            k = "T" if q["inflation_index_security"] == "Yes" else "F" if q["floating_rate"] == "Yes" else "B" if q["security_type"] == "Bill" else "C"
            own[(q["auction_date"], k)].append((round((num(q["offering_amt"]) or 0) / 1e9, 1), num(q["bid_to_cover_ratio"]), q["security_term"], q["cusip"], q["cash_management_bill_cmb"]))
            m[q["auction_date"][:4] + k] += 1
        r.log("page %s" % dict(sorted(n.items())))
        r.log("Treasury %s" % dict(sorted(m.items())))
        off = 0
        for key in sorted(set(page) | set(own)):
            a, b = sorted(c or 0 for _, c in page.get(key, [])), sorted(q[1] for q in own.get(key, []))
            if a != b:
                off += 1
                if off <= 40:
                    r.log("%s page %s | Treasury %s" % (key, page.get(key), own.get(key)))
        r.log("days that differ: %d" % off)


main()
