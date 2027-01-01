#!/usr/bin/env python3
"""ops 17928 - first copy of two parts of the phone app's Markets and Numbers screens, worked out by justhodl-moves 1.5.0's own code on the
runner before the engine's next evening run: the ICE BofA indexes with thirteen gaps and every year's return (data/moves/credit.json and
credit/), and what the Fed took at Treasury auctions by day with the Treasury's own buybacks (data/moves/rolled.json). Reads the Treasury
and the bucket; with --look nothing is written. Counts go to the log, the files to the session, encrypted."""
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
    s3 = boto3.client("s3")
    head = {"engine": F.ENGINE, "version": F.VERSION, "generated_at": F.datetime.now(F.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")}
    desk = F.read(s3, "data/auction-desk.json") or {}
    raw = F.auctions()
    rolled = F.O.build(raw + F.desk_rows(desk), (desk.get("buybacks") or {}).get("operations"))
    assert rolled, "too few auctions with what the Fed took"
    print("auctions", len(raw), "days with the Fed", sum(y[2] for y in rolled["years"]), "from", rolled["from"], "to", rolled["d"], "; buybacks", rolled["buyback"] and (rolled["buyback"]["n"], rolled["buyback"]["from"], rolled["buyback"]["d"]))
    index, each = F.K.build(F.read(s3, F.K.DOC))
    assert index and len(index["gaps"]) >= 12, "gaps missing"
    out = {"data/moves/rolled.json": {**head, **rolled}, "data/moves/credit.json": {**head, **index}, **{"data/moves/credit/%s.json" % k: {**head, **d} for k, d in each.items()}}
    print(len(out), "files,", len(index["gaps"]), "gaps, index", len(json.dumps(out["data/moves/credit.json"], separators=(",", ":"))))
    if "--look" not in sys.argv:
        for k, d in out.items():
            s3.put_object(Bucket=F.BUCKET, Key=k, Body=json.dumps(d, separators=(",", ":"), allow_nan=False).encode(), ContentType="application/json", CacheControl="max-age=300")
        print("written")
    if os.environ.get("GH_TOKEN"):
        spec = importlib.util.spec_from_file_location("dump", ROOT / "aws/ops/STAGED/ops_17914_phone_sources_dump.py")
        m = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(m)
        m.LOCAL = out
        sys.argv = ["dump", *[k[5:-5] for k in out]]
        m.main()


if __name__ == "__main__":
    main()
