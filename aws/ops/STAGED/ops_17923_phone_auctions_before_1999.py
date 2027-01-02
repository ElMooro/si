#!/usr/bin/env python3
"""ops 17923 - read only: how the Treasury's published bid-to-cover ratio follows from its own totals (1999 to 2004), so that the sales of
1996 to 1999, where the open data set leaves the ratio blank, can be worked out the same way or left out."""
import json
import urllib.parse
import urllib.request
from collections import Counter

U = "https://api.fiscaldata.treasury.gov/services/api/fiscal_service/v1/accounting/od/auctions_query?"


def num(x):
    try:
        return float(x)
    except (TypeError, ValueError):
        return 0.0


def main():
    q = urllib.parse.urlencode({"filter": "auction_date:gte:1996-01-01,auction_date:lte:2004-12-31", "sort": "auction_date", "page[size]": 4000})
    with urllib.request.urlopen(urllib.request.Request(U + q, headers={"User-Agent": "JustHodl research"}), timeout=90) as r:
        d = json.loads(r.read())["data"]
    money = [k for k in d[-1] if any(w in k for w in ("tendered", "accepted", "noncomp", "soma", "fima", "offering"))]
    for y in range(1996, 2005):
        l = [x for x in d if x["auction_date"][:4] == str(y)]
        print("YEAR", y, len(l), {k: sum(num(x.get(k)) > 0 for x in l) for k in money})
    t = lambda x, k: num(x.get(k))
    ways = {
        "all": lambda x: t(x, "total_tendered") / t(x, "total_accepted"),
        "less soma": lambda x: (t(x, "total_tendered") - t(x, "soma_accepted")) / (t(x, "total_accepted") - t(x, "soma_accepted")),
        "less soma tendered": lambda x: (t(x, "total_tendered") - t(x, "soma_tendered")) / (t(x, "total_accepted") - t(x, "soma_accepted")),
        "over offering": lambda x: t(x, "total_tendered") / t(x, "offering_amt"),
        "less soma over offering": lambda x: (t(x, "total_tendered") - t(x, "soma_accepted")) / t(x, "offering_amt"),
        "less over-offer": lambda x: (t(x, "total_tendered") - (t(x, "total_accepted") - t(x, "offering_amt"))) / t(x, "offering_amt"),
        "competitive": lambda x: t(x, "comp_tendered") / t(x, "comp_accepted"),
    }
    for y in range(1999, 2005):
        l = [x for x in d if x["auction_date"][:4] == str(y) and num(x.get("bid_to_cover_ratio"))]
        for n, f in ways.items():
            g = []
            for x in l:
                try:
                    g.append(abs(f(x) - num(x["bid_to_cover_ratio"])))
                except ZeroDivisionError:
                    pass
            if g:
                print("WAY", y, n, len(g), "within .01", sum(v <= .0101 for v in g), "within .05", sum(v <= .05 for v in g), "middle", round(sorted(g)[len(g) // 2], 3), "farthest", round(max(g), 2))
    for x in [x for x in d if "2000-01" < x["auction_date"] < "2002"][::40]:
        print("ROW", x["auction_date"], x["security_term"], x["bid_to_cover_ratio"], {k: round(num(x.get(k)) / 1e9, 3) for k in money if num(x.get(k))})
    print(Counter(x["security_type"] for x in d))


if __name__ == "__main__":
    main()
