#!/usr/bin/env python3
"""ops 18021 - four engines that read consumer sentiment, run once each with the publishers' numbers beside FRED: what they
published before and after (Khalid Dec 24 23:41 UTC: FRED's numbers from their main sources too). University of Michigan has
December; FRED still ends in November. One run each, retries off. Prints no keys."""
from pathlib import Path
import json
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
BUCKET = "justhodl-dashboard-live"
WHO = ["consumer-pulse", "macro-surprise", "macro-nowcast", "put-call-extreme"]


def leaves(x, at=""):
    if isinstance(x, dict):
        for k, v in x.items():
            yield from leaves(v, at + "." + str(k))
    elif isinstance(x, list):
        for i, v in enumerate(x[:60]):
            tag = next((str(v[k]) for k in ("id", "series_id", "key", "name", "label") if isinstance(v, dict) and v.get(k)), str(i))
            yield from leaves(v, at + "[" + tag[:40] + "]")
    else:
        yield at, x


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")
    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=300, retries={"max_attempts": 0}))
    bad = 0
    with report("ops_18021_before_and_after") as r:
        for e in WHO:
            key = "data/%s.json" % e
            a = json.loads(s3.get_object(Bucket=BUCKET, Key=key)["Body"].read())
            t = time.time()
            res = lam.invoke(FunctionName="justhodl-" + e, InvocationType="RequestResponse", Payload=b"{}")
            err = res.get("FunctionError")
            res["Payload"].read()
            b = json.loads(s3.get_object(Bucket=BUCKET, Key=key)["Body"].read())
            A, B = dict(leaves(a)), dict(leaves(b))
            diff = [(k, A.get(k), v) for k, v in B.items() if A.get(k) != v and not any(w in k.lower() for w in ("generated", "elapsed", "duration", "as_of", "timestamp", "updated"))]
            r.section("%s: %s, %.0f s, %d of %d values changed" % (e, err or "ran clean", time.time() - t, len(diff), len(B)))
            bad += bool(err)
            r.lines += ["%s | %s | %s" % (k[-90:], str(x)[:110], str(y)[:110]) for k, x, y in diff[:45]]
        r.kv(problems=bad)
    if bad:
        sys.exit(1)


if __name__ == "__main__":
    main()
