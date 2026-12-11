#!/usr/bin/env python3
"""ops 7434 - audit fix 5 confirmation (Khalid, 2026-12-11). After polygon_bankfirst 2.0.1 (bank bars dated by their
New York session), run each stopped chart engine once to catch up and check that it publishes:
  justhodl-campaign-scan, justhodl-stock-volatility (refused every run since 2026-12-08), justhodl-sector-rotation
  (publish failures since 2026-12-08). One run each, the day's only extra run; nothing else is changed."""
from pathlib import Path
import json
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report

BUCKET = "justhodl-dashboard-live"
RUNS = [("justhodl-campaign-scan", "data/campaign-scan.json"), ("justhodl-stock-volatility", "data/stock-volatility.json"),
        ("justhodl-sector-rotation", "data/sector-rotation.json")]


def main():
    import boto3
    from botocore.config import Config
    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=920, retries={"max_attempts": 0}))
    s3 = boto3.client("s3", region_name="us-east-1")
    fails = []
    with report("ops_7434_chart_engines_catch_up") as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(str(text)[:1500])
            if not ok:
                fails.append(text)
        r.heading("7434 - chart engines: one catch-up run after the bank date fix")
        sys.path.insert(0, str(ROOT / "aws" / "shared"))
        import polygon_bankfirst as pb
        check(pb.VERSION == "2.0.1", "repo polygon_bankfirst is %s" % pb.VERSION)
        for fn, key in RUNS:
            r.section(fn)
            c = lam.get_function_configuration(FunctionName=fn)
            r.log("deployed %s (last_modified %s)" % (c.get("CodeSha256", "")[:12], c["LastModified"]))
            before = s3.head_object(Bucket=BUCKET, Key=key)["LastModified"]
            t0 = time.time()
            resp = lam.invoke(FunctionName=fn, InvocationType="RequestResponse", Payload=b"{}")
            body = resp["Payload"].read().decode("utf-8", "replace")
            r.log("invoke %.0fs status=%s error=%s payload=%s" % (time.time() - t0, resp.get("StatusCode"), resp.get("FunctionError"), body[:900]))
            after = s3.head_object(Bucket=BUCKET, Key=key)["LastModified"]
            check(not resp.get("FunctionError") and after > before, "%s published %s (before %s)" % (key, after.isoformat(), before.isoformat()))
            try:
                doc = json.loads(s3.get_object(Bucket=BUCKET, Key=key)["Body"].read())
                r.log("doc: %s" % {k: doc.get(k) for k in ("version", "as_of", "generated_at", "status", "errors") if k in doc})
                if fn != "justhodl-sector-rotation":
                    check(doc.get("as_of") == "2026-12-10", "%s is dated the 2026-12-10 session (%s)" % (key, doc.get("as_of")))
            except Exception as e:  # noqa: BLE001
                r.log("doc read: %r" % e)
        (r.ok if not fails else r.fail)("clean" if not fails else "%d check(s) failed" % len(fails))
    if fails:
        sys.exit(1)


if __name__ == "__main__":
    main()
