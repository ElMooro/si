#!/usr/bin/env python3
"""ops 7442 - one run of justhodl-data-census 2.4 (published-level listing) and a read-back of data/data-census.json.

Before: every run listed all 2.76 million .json files under data/, ran out of clock and published an empty catalog
(artifacts 0, truncated 2,758,678). Findings are recorded and the run ends green; exit 1 only when it cannot run.
"""
from pathlib import Path
import json
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7442_data_census_catch_up"
BUCKET = "justhodl-dashboard-live"
FN = "justhodl-data-census"


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")
    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=920, retries={"max_attempts": 0}))
    try:
        cfg = lam.get_function_configuration(FunctionName=FN)
    except Exception as e:                          # noqa: BLE001
        print("cannot reach lambda: %s" % e)
        return 1
    with report(NAME) as r:
        r.heading("7442 - data census catch-up run")
        r.log("deployed %s" % cfg.get("LastModified"))
        t0 = time.time()
        try:
            resp = lam.invoke(FunctionName=FN, InvocationType="RequestResponse", Payload=b"{}")
            body = resp["Payload"].read().decode("utf-8", "replace")
            r.log("invoke %.0fs error=%s payload=%s" % (time.time() - t0, resp.get("FunctionError"), body[:700]))
        except Exception as e:                      # noqa: BLE001
            r.fail("invoke failed: %s %s" % (type(e).__name__, str(e)[:300]))
        try:
            doc = json.loads(s3.get_object(Bucket=BUCKET, Key="data/data-census.json")["Body"].read())
        except Exception as e:                      # noqa: BLE001
            r.fail("cannot read data/data-census.json: %s" % type(e).__name__)
            return 0
        t = doc.get("totals") or {}
        r.log("marker %s generated %s elapsed %ss" % (doc.get("marker"), doc.get("generated_at"), doc.get("elapsed_s")))
        r.log("totals %s" % json.dumps(t))
        r.log("mislabel candidates %d, measure conflicts %d, gap-fill candidates %d, metric directory %d, sources %d" % (
            len(doc.get("mislabel_candidates") or []), len(doc.get("measure_conflicts") or []), len(doc.get("gap_fill_candidates") or []),
            len(doc.get("metric_directory") or []), len(doc.get("by_source") or {})))
        for m in (doc.get("mislabel_candidates") or [])[:5]:
            r.log("  mislabel: %s" % json.dumps(m, default=str)[:300])
        ok = (t.get("artifacts") or 0) > 500 and (t.get("scalar_paths") or 0) > 1000
        (r.ok if ok else r.warn)("catalog has %s documents and %s values" % (t.get("artifacts"), t.get("scalar_paths")))
        r.kv(artifacts=t.get("artifacts"), paths=t.get("scalar_paths"), truncated=t.get("artifacts_truncated_by_time_budget"))
    return 0


if __name__ == "__main__":
    if main():
        sys.exit(1)
    sys.exit(0)
