#!/usr/bin/env python3
"""ops 17307 - read-only: the bill sales of Oct 19 to Nov 8 2026 that the auctions page lacks. TreasuryDirect's list gives only the
newest sale of each CUSIP, so a bill sold again later hides its earlier sale: ask by CUSIP, then by CUSIP and issue date."""
from datetime import date, timedelta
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
        for q in get(TD + "auctioned?format=json&days=88&type=Bill"):
            cusips.setdefault(q["cusip"], str(q.get("maturityDate"))[:10])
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
            if len(rows) < 2:                                          # the search gave one sale: ask for each weekly issue date
                for k in range(4):
                    for base in (date(2026, 10, 22), date(2026, 10, 27)):
                        iss = base + timedelta(days=7 * k)
                        try:
                            q = get(TD + "%s/%s?format=json" % (c, iss.strftime("%m/%d/%Y")))
                        except Exception:  # noqa: BLE001 - no such sale
                            continue
                        q = q[0] if isinstance(q, list) and q else q
                        if isinstance(q, dict) and q.get("bidToCoverRatio") and LO <= day(q) <= HI:
                            found[(day(q), c)] = q
                        time.sleep(0.1)
            time.sleep(0.2)
        r.log("asked %d, failed %s" % (n, bad[:5]))
        for k, q in sorted(found.items()):
            here = (k[0], round(float(q.get("bidToCoverRatio") or 0), 2)) in page
            r.log("%s %s %s cover %s on the page: %s" % (k[0], k[1], q.get("securityTerm"), q.get("bidToCoverRatio"), here))
            if not here:
                r.log("ROW " + json.dumps({a: b for a, b in q.items() if b not in (None, "", "null")}))


main()
