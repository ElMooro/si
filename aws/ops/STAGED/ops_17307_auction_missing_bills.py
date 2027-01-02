#!/usr/bin/env python3
"""ops 17307 - read-only: the bill sales of Oct 19 to Nov 8 2026 that the auctions page lacks. TreasuryDirect's list gives only the
newest sale of each CUSIP, so a bill sold again later hides its earlier sale: ask by CUSIP."""
from pathlib import Path
import gzip
import json
import sys
import time
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
TD = "https://www.treasurydirect.gov/TA_WS/securities/"
LO, HI = "2026-10-19", "2026-11-08"


def day(q):
    return str(q.get("competitiveAuctionCloseDate") or q.get("auctionDate"))[:10]


def get(u):
    with urllib.request.urlopen(urllib.request.Request(u, headers={"User-Agent": "jh-ops"}), timeout=60) as x:
        return json.loads(x.read())


def main():
    from ops_report import report
    import boto3
    with report("ops_17307_auction_missing_bills") as r:
        s3 = boto3.client("s3", region_name="us-east-1")
        raw = s3.get_object(Bucket="justhodl-dashboard-live", Key="data/auction-lab/history.json")["Body"].read()
        h = json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)["cols"]
        page = {(d, round(c or 0, 2)) for d, c in zip(h["d"], h["cov"]) if d >= LO}
        cusips, found, n, bad = {}, {}, 0, []
        # one call for a span of days, if the service still takes one
        for f, a, b in (("auctionDate", "10/19/2026", "11/08/2026"), ("competitiveAuctionCloseDate", "10/19/2026", "11/08/2026"), ("competitiveAuctionCloseDate", LO, HI)):
            try:
                rows = get(TD + "search?format=json&type=Bill&dateFieldName=%s&startDate=%s&endDate=%s" % (f, a, b))
                r.log("span by %s %s: %d sales, %s" % (f, a, len(rows), sorted((day(q), q.get("securityTerm"), q["cusip"]) for q in rows)[:30]))
                for q in rows:
                    if LO <= day(q) <= HI:
                        found[(day(q), q["cusip"])] = q
            except Exception as ex:  # noqa: BLE001
                r.log("span by %s %s: %s" % (f, a, repr(ex)[:80]))
        for q in get("https://api.fiscaldata.treasury.gov/services/api/fiscal_service/v1/accounting/od/auctions_query?fields=cusip,maturity_date,auction_date"
                     "&filter=maturity_date:gte:2026-11-10,maturity_date:lte:2027-01-05,security_type:eq:Bill&page[size]=1000")["data"]:
            cusips.setdefault(q["cusip"], q["maturity_date"])
        r.log("bills by CUSIP: %d" % len(cusips))
        for c, m in sorted(cusips.items(), key=lambda x: x[1]):
            if not "2026-11-10" <= m <= "2027-01-05":                 # a 4 to 8 week bill sold in those weeks is repaid here
                continue
            try:
                rows = get(TD + "search?format=json&cusip=" + c)
                n += 1
            except Exception as ex:  # noqa: BLE001
                bad.append("%s %s" % (c, repr(ex)[:60]))
                continue
            r.log("%s repaid %s: %s" % (c, m, [(day(q), q.get("securityTerm"), q.get("bidToCoverRatio")) for q in rows]))
            for q in rows:
                if LO <= day(q) <= HI:
                    found[(day(q), c)] = q
            time.sleep(0.2)
        r.log("asked %d, failed %s" % (n, bad[:5]))
        for k, q in sorted(found.items()):
            here = (k[0], round(float(q.get("bidToCoverRatio") or 0), 2)) in page
            r.log("%s %s %s cover %s on the page: %s" % (k[0], k[1], q.get("securityTerm"), q.get("bidToCoverRatio"), here))
            if not here:
                r.log("ROW " + json.dumps({a: b for a, b in q.items() if b not in (None, "", "null")}))


main()
