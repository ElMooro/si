#!/usr/bin/env python3
"""ops 17915 - first copy of the phone app's key numbers and heat maps (data/moves/board.json, board-history.json, maps.json), worked out by
justhodl-moves 1.1.0's own code on the runner, so the app's new screens have figures before the engine's next evening run. Reads what
stands in the bucket and FRED through the data proxy; writes those three files only. The files also go to the session, encrypted."""
import importlib.util
import json
import os
import sys
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "aws" / "shared"), str(ROOT / "aws" / "lambdas" / "justhodl-moves" / "source")]
os.environ.setdefault("AWS_DEFAULT_REGION", "us-east-1")


def main():
    import boto3
    import lambda_function as F
    s3 = boto3.client("s3")

    def one(sid):
        try:
            return sid, F.fred(sid)
        except Exception as e:  # noqa: BLE001
            print("without", sid, type(e).__name__, str(e)[:80])
            return sid, []
    with ThreadPoolExecutor(5) as ex:
        fr = dict(ex.map(one, F.B.FRED_MORE))
    board, long, maps = F.screens(s3, fr)
    for r in board["rows"]:
        print(r["id"], r["d"], r["s"], "since", r["from"], len(r["sp"]))
    assert len(board["rows"]) >= 38 and len(maps["maps"]) == 6, "not whole: nothing written"
    for k, d in ((F.BOARD, board), (F.LONG, long), (F.MAPS, maps)):
        b = json.dumps(d, separators=(",", ":"), allow_nan=False).encode()
        s3.put_object(Bucket=F.BUCKET, Key=k, Body=b, ContentType="application/json", CacheControl="max-age=300")
        print(k, len(b))
    if os.environ.get("GH_TOKEN"):
        spec = importlib.util.spec_from_file_location("dump", ROOT / "aws/ops/STAGED/ops_17914_phone_sources_dump.py")
        m = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(m)
        sys.argv = ["dump", "moves/board", "moves/board-history", "moves/maps"]
        m.main()


if __name__ == "__main__":
    main()
