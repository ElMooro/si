#!/usr/bin/env python3
"""ops 17918 - first copy of the phone app's Markets screen (data/moves/world, assets, fall, credit with one file per index, inflows,
managers), worked out by justhodl-moves 1.2.0's own code on the runner, so the app's new screens have figures before the engine's next
evening run. Reads what stands in the bucket; writes those files only. With --look nothing is written. The files go to the session, encrypted."""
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
    out, miss = F.markets(s3)
    for k, d in out.items():
        if "/" not in k:
            print(k, len(json.dumps(d, separators=(",", ":"))), sorted(d)[:20])
    a = out.get("assets") or {}
    print("assets without the fall:", [r["s"] for r in a.get("rows") or [] if "f" not in r], "without years:", [r["s"] for r in a.get("rows") or [] if "y" not in r])
    print("fall", {k: v for k, v in (a.get("fall") or {}).items() if k not in ("worst",)} and "there" if a.get("fall") else "none")
    assert not miss, "not whole: nothing written: %s" % miss
    if "--look" not in sys.argv:
        for k, d in out.items():
            s3.put_object(Bucket=F.BUCKET, Key=f"data/moves/{k}.json", Body=json.dumps(d, separators=(",", ":"), allow_nan=False).encode(), ContentType="application/json", CacheControl="max-age=300")
        print(len(out), "files written")
    if os.environ.get("GH_TOKEN"):
        spec = importlib.util.spec_from_file_location("dump", ROOT / "aws/ops/STAGED/ops_17914_phone_sources_dump.py")
        m = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(m)
        if "--look" in sys.argv:                                       # what would have been written, from this machine
            m.LOCAL = {f"data/moves/{k}.json": d for k, d in out.items()}
        sys.argv = ["dump"] + [f"moves/{k}" for k in out if "/" not in k] + ["moves/credit/BAMLC0A0CM", "moves/credit/gap-hy-ig"]
        m.main()


if __name__ == "__main__":
    main()
