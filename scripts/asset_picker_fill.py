#!/usr/bin/env python3
"""Fill the justhodl-asset-picker banks (company prices, fundamentals, funds) in rounds of ten minutes until every
bank is read, then stop.  Run by .github/workflows/asset-picker-fill.yml, which allows hours where the ops lane allows
one.  The engine keeps its place in its own state file, so a rerun continues.  Prints counts only, never a key."""
import argparse
import json
import sys
import time

import boto3
from botocore.config import Config

FN = "justhodl-asset-picker"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--max-minutes", type=float, default=320)
    ap.add_argument("--threads", type=int, default=12)
    ap.add_argument("--publish-partial", default="false",
                    help="true: one daily run that publishes even if a few banks are short")
    a = ap.parse_args()
    lam = boto3.client("lambda", region_name="us-east-1",
                       config=Config(read_timeout=960, connect_timeout=20, retries={"max_attempts": 0}))
    if a.publish_partial.lower() == "true":
        t1 = time.time()
        resp = lam.invoke(FunctionName=FN, InvocationType="RequestResponse",
                          Payload=json.dumps({"publish_partial": True, "threads": a.threads}).encode())
        out = json.loads(resp["Payload"].read() or b"{}")
        print("daily run %.0fs error=%s %s" % (time.time() - t1, bool(resp.get("FunctionError")),
                                             json.dumps({k: v for k, v in out.items() if k != "log"})[:800]))
        for line in (out.get("log") or [])[:80]:
            print("LOG " + str(line)[:300])
        return 1 if resp.get("FunctionError") or not out.get("ok") else 0
    t0, errs, seen, same = time.time(), 0, None, 0
    for i in range(200):
        if time.time() - t0 > a.max_minutes * 60 - 16 * 60:
            print("time is up after %d rounds; run again to continue" % i)
            return 0
        t1 = time.time()
        try:
            resp = lam.invoke(FunctionName=FN, InvocationType="RequestResponse",
                              Payload=json.dumps({"mode": "fill", "fill_seconds": 600, "threads": a.threads}).encode())
            out = json.loads(resp["Payload"].read() or b"{}")
            if resp.get("FunctionError"):
                raise RuntimeError(str(out)[:400])
        except Exception as e:  # noqa: BLE001
            errs += 1
            print("round %d error: %s %s" % (i + 1, type(e).__name__, str(e)[:300]))
            if errs >= 4:
                return 1
            time.sleep(60)
            continue
        print("round %d %.0fs read=%s of=%s calls=%s stats=%s" % (i + 1, time.time() - t1, out.get("read"), out.get("of"),
                                                               out.get("calls"), json.dumps(out.get("stats"))[:400]))
        sys.stdout.flush()
        same = same + 1 if (out.get("read"), out.get("of")) == seen else 0
        seen = (out.get("read"), out.get("of"))
        if out.get("mode") == "fill" and same >= 3:
            print("no progress in 3 rounds (read %s of %s); stopping" % seen)
            return 1
        if out.get("mode") != "fill":
            print("every bank read; the engine went on and published (ok=%s picks=%s)" % (out.get("ok"), out.get("picks")))
            return 0
    return 0


if __name__ == "__main__":
    sys.exit(main())
