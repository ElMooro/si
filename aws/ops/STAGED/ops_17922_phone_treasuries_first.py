#!/usr/bin/env python3
"""ops 17922 - first copy of the phone app's Treasuries (data/moves/yields.json, and money.json with every maturity's auctions by quarter
since 1996), worked out by justhodl-moves 1.4.0's own code on the runner, before the engine's next evening run. Reads the Treasury, FRED
and what stands in the bucket; writes those two files only. With --look nothing is written. Counts go to the log, the files to the session, encrypted."""
import importlib.util
import json
import os
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "aws" / "shared"), str(ROOT / "aws" / "lambdas" / "justhodl-moves" / "source")]
os.environ.setdefault("AWS_DEFAULT_REGION", "us-east-1")


def main():
    import boto3
    import lambda_function as F
    from concurrent.futures import ThreadPoolExecutor
    s3 = boto3.client("s3")
    with ThreadPoolExecutor(6) as ex:
        f = dict(zip(F.T.FRED, ex.map(lambda x: F.quiet(F.fred, x), F.T.FRED)))
        a, b = ex.map(F.par, ("daily_treasury_yield_curve", "daily_treasury_real_yield_curve"))
    print("FRED up to", {k: v[-1][0] if v else None for k, v in f.items()}, "Treasury up to", {k: max(v) for k, v in a.items() if v}, {k: max(v) for k, v in b.items() if v})
    y = F.T.build(f, a, b)
    assert y and len(y["rows"]) >= 10, "no curve"
    print("yields", y["d"], [r["k"] for r in y["rows"] + y["gaps"] + y["real"] + y["hope"]], len(json.dumps(y, separators=(",", ":"))))
    old = F.read(s3, F.MONEY)
    desk = F.read(s3, "data/auction-desk.json") or {}
    rows = F.auctions()
    both = [(r["auction_date"], F.num(r["bid_to_cover_ratio"]) - F.cover(r)) for r in rows if r["auction_date"] < "2005" and F.num(r.get("bid_to_cover_ratio")) and F.cover(r)]
    far = [d for d, g in both if abs(g) > 0.0101]
    print("published ratio against ours, 1999 to 2004:", len(both), "sales, last day apart", max(far), "; from", F.SAME, sum(d >= F.SAME for d, _ in both), "equal")
    assert max(far) < F.SAME, "the published ratio is another measure after the day we switch to it"
    by = F.sales(rows + F.desk_rows(desk))
    new = F.Y.auctions(by, old["auctions"]["next"])
    assert [r["d"] for r in new["recent"]][:5] == [r["d"] for r in old["auctions"]["recent"]][:5], "the newest sales differ"
    print("auctions", {t: (x["q"][0][0], len(x["q"])) for t, x in new["terms"].items()})
    head = {"engine": F.ENGINE, "version": F.VERSION, "generated_at": F.datetime.now(F.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")}
    out = {"data/moves/yields.json": {**head, **y}, F.MONEY: {**old, "auctions": new}}
    print("money", len(json.dumps(out[F.MONEY], separators=(",", ":"))))
    if "--look" not in sys.argv:
        for k, d in out.items():
            s3.put_object(Bucket=F.BUCKET, Key=k, Body=json.dumps(d, separators=(",", ":"), allow_nan=False).encode(), ContentType="application/json", CacheControl="max-age=300")
        print(len(out), "files written")
    if os.environ.get("GH_TOKEN"):
        spec = importlib.util.spec_from_file_location("dump", ROOT / "aws/ops/STAGED/ops_17914_phone_sources_dump.py")
        m = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(m)
        m.LOCAL = out
        sys.argv = ["dump", "moves/yields", "moves/money"]
        m.main()


if __name__ == "__main__":
    main()
