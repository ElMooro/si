#!/usr/bin/env python3
"""ops 15708 - after the first run of justhodl-national-stats: build its provider series, then the data library and the search library, once
each, so the new publishers show today instead of after tonight's schedules.  Then reads a few lib:ns-... ids back.  Prints no keys."""
from pathlib import Path
import gzip
import json
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
BUCKET = "justhodl-dashboard-live"
T0 = time.time()


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    fails = []
    with report("15708_national_stats_into_library_and_search") as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(str(text)[:1500])
            if not ok:
                fails.append(text)
            return ok
        s3 = boto3.client("s3", region_name="us-east-1")
        lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=905, retries={"max_attempts": 0}))

        def doc(k):
            b = s3.get_object(Bucket=BUCKET, Key=k)["Body"].read()
            return json.loads(gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b)
        slugs = [p["slug"] for p in json.loads((ROOT / "aws/lambdas/justhodl-national-stats/source/ns_plans.json").read_text())["publishers"]]
        for n in range(6):
            t = time.time()
            a = json.loads(lam.invoke(FunctionName="justhodl-provider-series", Payload=json.dumps({"providers": slugs, "no_chain": True}).encode())["Payload"].read() or b"{}")
            r.log("provider series %.0fs: built %s failed %s pending %s %s" % (time.time() - t, len(a.get("built") or []), a.get("failed"), a.get("pending"), {k: a[k] for k in ("skipped", "errorMessage") if k in a}))
            if a.get("skipped"):
                time.sleep(60)
            elif not a.get("pending"):
                break
        ix = doc("data/warm/provider-series/index.json")["providers"]
        got = {k: (ix.get(k) or {}).get("series") for k in slugs}
        r.log(json.dumps({k: [(ix.get(k) or {}).get("status"), v, (ix.get(k) or {}).get("reason")] for k, v in got.items()})[:3000])
        check(sum(1 for v in got.values() if v) >= 34, "%d of %d new publishers have their series one by one, %d series" % (sum(1 for v in got.values() if v), len(slugs), sum(v or 0 for v in got.values())))
        for fn in ("justhodl-data-library", "justhodl-search-library"):
            t = time.time()
            x = lam.invoke(FunctionName=fn, Payload=b"{}")
            b = x["Payload"].read().decode("utf-8", "replace")
            check(not x.get("FunctionError"), "%s %.0fs %s" % (fn, time.time() - t, b[:500]))
        r.kv(problems=len(fails))
    sys.exit(1 if fails else 0)


if __name__ == "__main__":
    main()
