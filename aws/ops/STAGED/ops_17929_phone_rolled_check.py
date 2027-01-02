#!/usr/bin/env python3
"""ops 17929 - read only: is what the Fed took at Treasury auctions in 2026 counted once and in full? The Treasury's open data set and the
auction desk's copies of the Treasury's own results, security by security (CUSIP and day), against mv_rolled's sum. Official figures."""
import json
import sys
import urllib.parse
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "aws" / "shared"), str(ROOT / "aws" / "lambdas" / "justhodl-moves" / "source")]


def main():
    import boto3
    import lambda_function as F
    s3 = boto3.client("s3", region_name="us-east-1")
    q = urllib.parse.urlencode({"fields": "cusip,auction_date,issue_date,security_type,security_term,inflation_index_security,floating_rate,soma_accepted", "filter": "auction_date:gte:2025-12-01", "sort": "auction_date", "page[size]": 5000})
    raw = F.http_json(F.TREASURY + "?" + q)["data"]
    desk = [a for a in (F.read(s3, "data/auction-desk.json") or {}).get("auctions") or [] if (a.get("auction_date") or "") >= "2025-12-01"]
    A = {(r["cusip"], r["auction_date"]): r for r in raw}
    B = {(a.get("cusip"), a["auction_date"]): a for a in desk}
    print("open data", len(A), "with a figure", sum(F.num(r["soma_accepted"]) is not None for r in A.values()), "last with a figure", max(r["auction_date"] for r in A.values() if F.num(r["soma_accepted"]) is not None), "; desk", len(B), "with a figure", sum(a.get("soma") is not None for a in B.values()))
    one = {}
    for k in set(A) | set(B):
        v = (B.get(k) or {}).get("soma")
        v = F.num((A.get(k) or {}).get("soma_accepted")) if v is None else v
        one[k] = v
    both = [(k, F.num(A[k]["soma_accepted"]), B[k]["soma"]) for k in set(A) & set(B) if F.num(A[k]["soma_accepted"]) is not None and B[k].get("soma") is not None]
    print("in both", len(both), "different", [(k, a, b) for k, a, b in both if abs(a - b) > 1e6][:5])
    for y in ("2026",):
        print(y, "by security", round(sum(v or 0 for (c, d), v in one.items() if d[:4] == y) / 1e9, 1), "without a figure", sorted((d, (A.get((c, d)) or {}).get("security_term")) for (c, d), v in one.items() if v is None and d[:4] == y and d <= "2026-12-31")[:12])
        i = {k: (A.get(k) or {}).get("issue_date") or str((B.get(k) or {}).get("issue_date"))[:10] for k in one}
        print(y, "by day paid for", round(sum(v or 0 for k, v in one.items() if i[k][:4] == y) / 1e9, 1))
        m = {}
        for k, v in one.items():
            m[i[k][:7]] = m.get(i[k][:7], 0) + (v or 0) / 1e9
        print({a: round(b, 1) for a, b in sorted(m.items())})
    t = F.O.taken(F.auctions() + F.desk_rows({"auctions": desk}))
    print("ours 2026", round(sum(sum(v.values()) for d, v in t.items() if d[:4] == "2026"), 1))
    h = {x["m"]: x["auction_addons"] for x in (F.read(s3, "data/treasury-buyers.json") or {}).get("history") or []}
    print("the buyers engine", {k: v for k, v in h.items() if k >= "2026"})


if __name__ == "__main__":
    main()
