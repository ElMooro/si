#!/usr/bin/env python3
"""ops 17933 (read only): the moves engine of this tree, run dry on the runner. Days and counts only, no prices."""
import os
import sys
import time

ROOT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "..")
sys.path[:0] = [os.path.join(ROOT, "lambdas", "justhodl-moves", "source"), os.path.join(ROOT, "shared")]
import lambda_function as M  # noqa: E402

t = time.time()
out = M.lambda_handler({"dry": True})
print("dry run", M.VERSION, "%.0fs" % (time.time() - t), "cards", out["cards"])
b = {r["id"]: r for r in (out.get("board") or {}).get("rows") or []}
for k in ("vix", "y2", "y10", "y30", "c2s10", "c3m10", "real10", "be10", "hy", "ff", "riskon"):
    print(k, (b.get(k) or {}).get("d"))
print("cards:", [(c.get("id") or c.get("s"), c.get("d")) for c in (out["doc"] or {}).get("moves") or []][:24])
import boto3  # noqa: E402
c = boto3.client("s3", region_name="us-east-1")
for k in (M.RISK, M.AP, M.TR):
    r = M.read(c, k % "%5EVIX")
    print("VIX in", k[:22], ((r or {}).get("rows") or [[None]])[-1][0], len((r or {}).get("rows") or []))
