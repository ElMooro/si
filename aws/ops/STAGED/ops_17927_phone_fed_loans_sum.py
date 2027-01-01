#!/usr/bin/env python3
"""ops 17927 - read only: in which weeks the Federal Reserve's line of all loans differs from the discount window and the programmes added
up, and by how much. Official public figures."""
import gzip
import json
import sys
from pathlib import Path

import boto3

sys.path[:0] = [str(Path(__file__).resolve().parents[3] / "aws" / "lambdas" / "justhodl-fed-buying" / "source")]
sys.path.append(str(Path(__file__).resolve().parents[3] / "aws" / "shared"))
import fm_loans as L  # noqa: E402


def main():
    s3 = boto3.client("s3", region_name="us-east-1")
    g = lambda i: dict(map(tuple, json.loads(gzip.decompress(s3.get_object(Bucket="justhodl-dashboard-live", Key="fed-buying-bank/v1/fred_%s.json.gz" % i)["Body"].read()))["v"]))  # noqa: E731
    try:
        x = {i: g(i) for i in L.IDS if i not in (L.RATE,)}
    except Exception as e:
        print("bank", type(e).__name__)
        import lambda_function as F
        k = F.fred_key()
        x = {i: {o["date"]: float(o["value"]) for o in json.loads(F.http(F.FRED % (i, k)))["observations"] if o["value"] != "."} for i in L.IDS}
    inside = [i for p in L.PROGRAMMES if p[4] for i in p[3]] + [w[0] for w in L.WINDOW]
    for d, v in sorted(x[L.TOTAL].items()):
        s = sum(x[i].get(d, 0) for i in inside)
        if abs(v - s) > 50:
            print("DIFF", d, round(v), round(s), round(v - s), {i: round(x[i].get(d, 0)) for i in inside if x[i].get(d)})


if __name__ == "__main__":
    main()
