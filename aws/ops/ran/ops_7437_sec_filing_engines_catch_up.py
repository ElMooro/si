#!/usr/bin/env python3
"""ops 7437 - catch-up run (Khalid, 2026-12-11, audit item 13). SEC's current-filings feed refused count=200 with
HTTP 400, so justhodl-sec-10kq and justhodl-sec-8k kept their Nov 16 / Oct 16 output. sec_atom_model now asks for
100 (commit 54aacdf2, redeployed by a recovery deploy). This invokes each deployed engine once, exactly as its own
4-hourly schedule does, then reads back its public document and records whether it is new. A finding ends green;
only a probe that could not run exits 1."""
from pathlib import Path
import json
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report

BUCKET = "justhodl-dashboard-live"
ENGINES = [("justhodl-sec-10kq", "data/10kq-filings.json"), ("justhodl-sec-8k", "data/8k-filings.json")]


def scalars(d):
    return {k: v for k, v in (d or {}).items() if not isinstance(v, (dict, list))}


def main():
    import boto3
    from botocore.config import Config
    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=900, retries={"max_attempts": 0}))
    s3 = boto3.client("s3", region_name="us-east-1")
    with report("ops_7437_sec_filing_engines_catch_up") as r:
        r.heading("7437 - SEC filing engines: one catch-up run after the feed-size fix")
        for fn, key in ENGINES:
            r.section(fn)
            before = s3.head_object(Bucket=BUCKET, Key=key)["LastModified"]
            cfg = lam.get_function_configuration(FunctionName=fn)
            r.log("deployed %s (code sha %s)" % (cfg["LastModified"], cfg["CodeSha256"][:12]))
            out = lam.invoke(FunctionName=fn, InvocationType="RequestResponse", Payload=b"{}")
            body = out["Payload"].read().decode("utf-8", "replace")
            r.log("invoke status %s error=%s returned %s" % (out["StatusCode"], out.get("FunctionError"), body[:400]))
            head = s3.head_object(Bucket=BUCKET, Key=key)
            doc = json.loads(s3.get_object(Bucket=BUCKET, Key=key)["Body"].read())
            r.log("%s before %s, now %s; generated_at %s" % (key, before, head["LastModified"], doc.get("generated_at")))
            r.log("stats %s" % json.dumps(scalars(doc.get("stats")), default=str))
            if head["LastModified"] > before:
                r.ok("%s published again" % fn)
            else:
                r.log("FINDING: %s did not publish" % fn)


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:  # noqa: BLE001
        print("probe could not run: %s: %s" % (type(exc).__name__, exc))
        sys.exit(1)
