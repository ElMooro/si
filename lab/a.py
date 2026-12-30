from common import *
import collections
# compact profile table for every US listed symbol + funds
def last(p):
    r = [o for q in s3.get_paginator("list_objects_v2").paginate(Bucket=B, Prefix=p) for o in q.get("Contents", [])]; return r
rows = []
for i in range(4):
    b = raw("data/warm/fmp-bank/profile-bulk/part-%d/latest.csv.gz" % i)
    rd = csv.DictReader(io.StringIO(b.decode("utf-8", "replace"))); n = 0
    for r in rd:
        n += 1
        if r["exchange"] in ("NYSE", "NASDAQ", "AMEX", "CBOE", "BATS", "OTC", "PNK") or r["isEtf"] == "true" and "." not in r["symbol"]:
            rows.append([r[k] for k in ("symbol", "companyName", "exchange", "price", "marketCap", "averageVolume", "beta", "lastDividend", "industry", "sector", "country", "isEtf", "isFund", "isActivelyTrading", "cusip", "cik", "ipoDate", "isAdr")])
    print("part", i, n, len(rows))
put("prof.json", rows); print(collections.Counter((r[2], r[11], r[12]) for r in rows).most_common(20))
