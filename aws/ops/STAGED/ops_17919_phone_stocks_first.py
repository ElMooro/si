#!/usr/bin/env python3
"""ops 17919 - first copy of the phone app's Stocks, ETFs and Economies (data/moves/stocks, funds, economies), worked out by
justhodl-moves 1.3.0's own code on the runner, before the engine's next evening run. Reads what stands in the bucket; writes those three
files only. With --look nothing is written. Counts go to the log, the files to the session, encrypted."""
import importlib.util
import json
import os
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "aws" / "shared"), str(ROOT / "aws" / "lambdas" / "justhodl-moves" / "source")]
os.environ.setdefault("AWS_DEFAULT_REGION", "us-east-1")
NEW = ("stocks", "funds", "economies")


def main():
    import boto3
    import lambda_function as F
    import mv_stocks as S
    s3 = boto3.client("s3")
    docs = {k: F.read(s3, v) for k, v in S.DOCS.items()}
    print("without", [k for k, v in docs.items() if not v])
    got = {"stocks": S.stocks(docs), "funds": S.funds(docs), "economies": S.economies(docs)}
    for k, d in got.items():
        print(k, d and len(d["rows"]), d and len(json.dumps(d, separators=(",", ":"))))
    d = got["stocks"]
    if d:
        print("no figure:", {c: sum(r[6 + i] is None for r in d["rows"]) for i, c in enumerate(d["cols"])}, "the whole index has", sorted(d["whole"]), "dates", d["d"], d["f"], d["short"])
    assert all(got.values()), "not whole: nothing written"
    head = {"engine": F.ENGINE, "version": F.VERSION}
    out = {k: {**head, "generated_at": F.datetime.now(F.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"), **v} for k, v in got.items()}
    if "--look" not in sys.argv:
        for k, d in out.items():
            s3.put_object(Bucket=F.BUCKET, Key=f"data/moves/{k}.json", Body=json.dumps(d, separators=(",", ":"), allow_nan=False).encode(), ContentType="application/json", CacheControl="max-age=300")
        print(len(out), "files written")
    if os.environ.get("GH_TOKEN"):
        spec = importlib.util.spec_from_file_location("dump", ROOT / "aws/ops/STAGED/ops_17914_phone_sources_dump.py")
        m = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(m)
        m.LOCAL = {f"data/moves/{k}.json": d for k, d in out.items()}
        sys.argv = ["dump"] + [f"moves/{k}" for k in NEW]
        m.main()


if __name__ == "__main__":
    main()
