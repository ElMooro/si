#!/usr/bin/env python3
"""ops 17923 - read only: what the Treasury's open auction data holds for 1996 to 1999, where the bid-to-cover ratio is blank."""
import json
import urllib.parse
import urllib.request

U = "https://api.fiscaldata.treasury.gov/services/api/fiscal_service/v1/accounting/od/auctions_query?"


def main():
    q = urllib.parse.urlencode({"filter": "auction_date:gte:1996-01-01,auction_date:lte:2001-12-31", "sort": "auction_date", "page[size]": 3000})
    with urllib.request.urlopen(urllib.request.Request(U + q, headers={"User-Agent": "JustHodl research"}), timeout=90) as r:
        d = json.loads(r.read())["data"]
    f = ["bid_to_cover_ratio", "total_tendered", "total_accepted", "comp_tendered", "comp_accepted", "offering_amt", "high_yield", "high_discnt_rate", "high_investment_rate", "avg_med_yield", "avg_med_discnt_rate", "avg_med_investment_rate", "int_rate", "price_per100", "high_price"]
    for y in range(1996, 2002):
        l = [x for x in d if x["auction_date"][:4] == str(y)]
        print("YEAR", y, len(l), {k: sum(x.get(k) not in (None, "null", "") for x in l) for k in f})
    for x in [x for x in d if x["auction_date"] < "1999-11"][::120]:
        print("ROW", {k: v for k, v in x.items() if v not in (None, "null", "", "No")})


if __name__ == "__main__":
    main()
