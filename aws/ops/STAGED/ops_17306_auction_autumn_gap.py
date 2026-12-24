#!/usr/bin/env python3
"""ops 17306 - read-only: the sales of Sep 28 to Dec 24 2026 in TreasuryDirect's own search beside the auctions page and the two
banks (the full one and the desk's), day by day, to settle whether a bill sale is missing."""
from pathlib import Path
import collections
import gzip
import json
import sys
import time
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
TD = "https://www.treasurydirect.gov/TA_WS/securities/search?startDate=%s&endDate=%s&dateFieldName=auctionDate&format=json"
FD = "https://api.fiscaldata.treasury.gov/services/api/fiscal_service/v1/accounting/od/auctions_query?fields=record_date,auction_date,bid_to_cover_ratio&sort=-auction_date&page[size]=400"
WEEKS = [("2026-09-28", "2026-10-11"), ("2026-10-12", "2026-10-25"), ("2026-10-26", "2026-11-08"), ("2026-11-09", "2026-11-22"), ("2026-11-23", "2026-12-06"), ("2026-12-07", "2026-12-24")]


def get(u):
    with urllib.request.urlopen(urllib.request.Request(u, headers={"User-Agent": "jh-ops"}), timeout=60) as x:
        return json.loads(x.read())


def main():
    from ops_report import report
    import boto3
    with report("ops_17306_auction_autumn_gap") as r:
        s3 = boto3.client("s3", region_name="us-east-1")
        raw = s3.get_object(Bucket="justhodl-dashboard-live", Key="data/auction-lab/history.json")["Body"].read()
        h = json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)["cols"]
        page = collections.defaultdict(list)
        for d, bn, cov in zip(h["d"], h["bn"], h["cov"]):
            if d >= "2026-09-28":
                page[d].append((cov, bn))
        own = collections.defaultdict(dict)
        for a, b in WEEKS:
            got = get(TD % (a, b))
            r.log("%s to %s: TreasuryDirect gives %d" % (a, b, len(got)))
            for q in got:
                if q.get("bidToCoverRatio"):
                    own[q["auctionDate"][:10]][q["cusip"]] = (float(q["bidToCoverRatio"]), round(float(q.get("offeringAmount") or 0) / 1e9, 1), q.get("securityTerm"), q["cusip"], q.get("issueDate", "")[:10], q.get("cashManagementBillCMB"))
            time.sleep(1)
        off = 0
        for d in sorted(set(page) | set(own)):
            a, b = sorted(c or 0 for c, _ in page.get(d, [])), sorted(q[0] for q in own.get(d, {}).values())
            if a != b:
                off += 1
                r.log("%s page %s | Treasury %s" % (d, sorted(page.get(d, [])), sorted(own.get(d, {}).values())))
        r.log("sales: page %d, TreasuryDirect %d, days that differ %d" % (sum(map(len, page.values())), sum(map(len, own.values())), off))
        rows = get(FD)["data"]
        by = [(q["auction_date"], q["bid_to_cover_ratio"], q["record_date"]) for q in rows]
        r.log("data service: newest %s; newest with a result %s" % (by[:3], next((x for x in by if x[1] not in (None, "null", "")), None)))


main()
