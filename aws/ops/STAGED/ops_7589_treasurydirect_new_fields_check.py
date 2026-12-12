#!/usr/bin/env python3
"""ops 7589 - read only: does the auction desk's new td_legacy/norm_td read TreasuryDirect's renamed fields the same way the
desk's FiscalData-built bank reads the same auctions? Fetch TD auctioned (70 days, back to before Oct 22), normalise with the
committed desk code, and compare every overlapping auction (same CUSIP and date) field by field. Also the newest TD dates.
Nothing is written."""
from pathlib import Path
import gzip
import importlib.util
import json
import sys
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
NAME = "ops_7589_treasurydirect_new_fields_check"
FIELDS = ("total_accepted", "competitive_accepted", "noncompetitive_accepted", "pd", "direct", "indirect", "soma",
          "high_yield", "high_discount_rate", "btc", "pd_tendered", "indirect_tendered", "total_tendered", "allocation_pct",
          "median_yield", "low_yield", "median_discount_rate", "tips", "floating_rate", "instrument_kind", "issue_date")


def get(url):
    with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0 JustHodl/1.0", "Accept": "application/json"}), timeout=60) as resp:
        return json.loads(resp.read())


def main():
    from ops_report import report
    import boto3
    with report(NAME) as r:
        r.heading("ops 7589 - TreasuryDirect renamed fields vs the desk's FiscalData bank (read only)")
        spec = importlib.util.spec_from_file_location("desk", ROOT / "aws/lambdas/justhodl-auction-desk/source/lambda_function.py")
        desk = importlib.util.module_from_spec(spec)
        sys.path.insert(0, str(ROOT / "aws/lambdas/justhodl-auction-desk/source"))
        spec.loader.exec_module(desk)
        r.kv(desk_version=desk.VERSION)
        rows = get("https://www.treasurydirect.gov/TA_WS/securities/auctioned?format=json&days=70")
        recs = [desk.norm_td(x) for x in rows]
        ok = [x for x in recs if x["cusip"] and x["auction_date"]]
        r.kv(td_rows=len(rows), with_date=len(ok), with_total=sum(1 for x in ok if x["total_accepted"]),
             newest=max((x["auction_date"] for x in ok), default=None), oldest=min((x["auction_date"] for x in ok), default=None))
        body = boto3.client("s3").get_object(Bucket="justhodl-dashboard-live", Key=desk.HIST_KEY)["Body"].read()
        try:
            body = gzip.decompress(body)
        except OSError:
            pass
        bank = json.loads(body).get("records") or {}
        byk = {(v.get("cusip"), v.get("auction_date")): v for v in bank.values()}
        r.kv(bank_records=len(bank), bank_newest=max((v.get("auction_date") or "" for v in bank.values()), default=None))
        r.section("Overlap, field by field (TD new shape vs bank)")
        same, diff, n = {f: 0 for f in FIELDS}, {f: [] for f in FIELDS}, 0
        for x in ok:
            b = byk.get((x["cusip"], x["auction_date"]))
            if not b:
                continue
            n += 1
            for f in FIELDS:
                a1, b1 = x.get(f), b.get(f)
                if a1 == b1 or (isinstance(a1, (int, float)) and isinstance(b1, (int, float)) and abs(a1 - b1) <= max(1e-6, abs(b1) * 1e-6)):
                    same[f] += 1
                else:
                    diff[f].append("%s %s %s td=%s bank=%s" % (x["auction_date"], x["term"], x["cusip"], a1, b1))
        r.kv(overlapping_auctions=n)
        for f in FIELDS:
            r.log("%-24s same %d of %d%s" % (f, same[f], n, ("; e.g. " + " | ".join(diff[f][:3])) if diff[f] else ""))
        r.section("Newest TD auctions after normalising")
        for x in sorted(ok, key=lambda z: z["auction_date"], reverse=True)[:8]:
            r.log("%s %s %s total=%s pd=%s ind=%s dir=%s soma=%s hy=%s btc=%s" % (x["auction_date"], x["term"], x["type"], x["total_accepted"],
                  x["pd"], x["indirect"], x["direct"], x["soma"], x["high_yield"], x["btc"]))


if __name__ == "__main__":
    main()
