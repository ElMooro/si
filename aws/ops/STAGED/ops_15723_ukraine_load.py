#!/usr/bin/env python3
"""ops 15723 (second use) - Ukraine's central bank read for the first time (its service is closed 02:00-04:00 UTC), built into the library, its watchlist row wired."""
import gzip
import importlib.util
import json
import sys
import time
from pathlib import Path

import boto3
from botocore.config import Config

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws/ops"))
from ops_report import report  # noqa: E402

BUCKET, SLUG = "justhodl-dashboard-live", "ns-ukraine"


def main():
    s3 = boto3.client("s3", region_name="us-east-1")
    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=905, retries={"max_attempts": 0}))
    good = False
    with report("ops_15723_ukraine_load") as r:
        for n in range(3):
            t = time.time()
            a = lam.invoke(FunctionName="justhodl-national-stats", Payload=json.dumps({"only": [SLUG]}).encode())["Payload"].read()[:300]
            b = s3.get_object(Bucket=BUCKET, Key="data/national-stats.json")["Body"].read()
            d = json.loads(gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b)
            p = next((p for p in d["publishers"] if p["slug"] == SLUG), {})
            r.log("run %d %.0fs %s" % (n + 1, time.time() - t, a))
            r.log(json.dumps({k: p.get(k) for k in ("series", "observations", "first", "last", "since_1996", "calls", "tables", "tables_failed", "tables_left", "errors")})[:900])
            if p.get("series") and not p.get("tables_left") and not p.get("tables_failed"):
                break
        good = bool(p.get("series"))
        (r.ok if good else r.fail)("%s publishers live, Ukraine %s series" % (d["publishers_live"], p.get("series")))
        if good:
            b = json.loads(gzip.decompress(s3.get_object(Bucket=BUCKET, Key="data/warm/natstats/%s/series.json.gz" % SLUG)["Body"].read()))
            t = [[s["id"], s["name"], s["unit"], s["freq"], s["cat"], len(s["obs"]), s["obs"][0][0], s["obs"][-14:]] for s in b["series"]]
            s3.put_object(Bucket=BUCKET, Key="data/natstats/_dev/tail/%s.json" % SLUG, Body=json.dumps(t, ensure_ascii=False, separators=(",", ":")).encode(), ContentType="application/json", CacheControl="no-store")
            for x in t[:60]:
                r.log("%s | %s | %s %s | %d from %s | %s" % (x[0], x[1][:80], x[2], x[3], x[5], x[6], x[7][-2:]))
            r.log(str(lam.invoke(FunctionName="justhodl-provider-series", Payload=json.dumps({"providers": [SLUG], "no_chain": True}).encode())["Payload"].read()[:300]))
            r.log(str(lam.invoke(FunctionName="justhodl-data-library", Payload=b"{}")["Payload"].read()[:200]))
    if not good:
        sys.exit(1)
    spec = importlib.util.spec_from_file_location("w70", ROOT / "aws/ops/STAGED/ops_10370_wire_econ_matches.py")
    W = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(W)
    sys.argv = [sys.argv[0], "--picks", str(ROOT / "aws/ops/STAGED/ops_15723_ukraine_picks.json")]
    W.main()


if __name__ == "__main__":
    main()
