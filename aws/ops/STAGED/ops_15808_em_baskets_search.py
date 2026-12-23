#!/usr/bin/env python3
"""ops 15808 - the search library learns the emerging and frontier baskets now instead of at 07:10 UTC (Khalid Dec 23 03:47 UTC).
The data library is listed once more so that it holds the new provider, then the search library is rebuilt from it.  Prints no keys."""
from pathlib import Path
from datetime import datetime, timezone
import gzip
import json
import sys
import time

import boto3

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
B, T0 = "justhodl-dashboard-live", time.time()


def main():
    from ops_report import report
    ok = True
    with report("ops_15808_em_baskets_search") as r:
        s3 = boto3.client("s3", region_name="us-east-1")
        lam = boto3.client("lambda", region_name="us-east-1")

        def doc(k):
            raw = s3.get_object(Bucket=B, Key=k)["Body"].read()
            return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)

        def step(fn, key, good, most):
            t = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")
            lam.invoke(FunctionName=fn, InvocationType="Event", Payload=b"{}")
            t1 = time.time()
            while time.time() - t1 < most:
                time.sleep(10)
                d = doc(key)
                if (d.get("generated_at") or "")[:19] >= t:
                    done = good(d)
                    (r.ok if done else r.fail)("%s ran in %d s: %s" % (fn, time.time() - t1, done))
                    return bool(done)
            r.fail("%s wrote nothing in %d s" % (fn, most))
            return False
        ok = step("justhodl-data-library", "data/library/index.json", lambda d: [(p["slug"], p.get("series")) for p in d["providers"] if p["slug"] == "embaskets"], 600) \
            and step("justhodl-search-library", "data/search-lib/manifest.json", lambda d: "%s documents, library of %s" % (d["docs"], d["library_generated_at"]), 840)
        r.kv(seconds=round(time.time() - T0))
    if not ok:
        sys.exit(1)


if __name__ == "__main__":
    main()
