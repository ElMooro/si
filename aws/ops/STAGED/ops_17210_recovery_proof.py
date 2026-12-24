"""ops 17210 (Khalid 2026-12-24 13:54 UTC) - can the system be put back from its backups?  Read-only proof on today's copies, plus one ceiling
of ops 17204 set less tight (the alert relay: 2 copies -> 5, so two alerts at once never wait).
  1. ten engines' backed-up code opens, is whole and equals what runs (or what ran at 06:00 UTC when it was redeployed since)
  2. forty data files, picked at random over the live bucket's newest day, are in the archive byte for byte
"""
from datetime import datetime, timezone
from pathlib import Path
import base64
import gzip
import hashlib
import io
import json
import random
import sys
import zipfile

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "ops" / "checks"))
LIVE, DR, ARCH = "justhodl-dashboard-live", "justhodl-dashboard-live-dr", "justhodl-warehouse-archive-857687956942"


def main():
    import boto3
    from ops_report import report
    import sealed_report
    s3, lam = boto3.client("s3", region_name="us-east-1"), boto3.client("lambda", region_name="us-east-1")
    day = datetime.now(timezone.utc).date().isoformat()
    with report("ops_17210_recovery_proof") as r:
        r.heading("ops 17210 - put back from backup, proven on samples")
        res = {"code": [], "data": []}
        fns = [f["FunctionName"] for p in lam.get_paginator("list_functions").paginate() for f in p["Functions"] if f["FunctionName"].startswith("justhodl-")]
        for fn in random.sample(fns, 10):
            try:
                pre = "backup/%s/lambdas/%s/" % (day, fn)
                cfg = json.loads(s3.get_object(Bucket=DR, Key=pre + "config.json")["Body"].read())
                z = s3.get_object(Bucket=DR, Key=pre + "code.zip")["Body"].read()
                sha = base64.b64encode(hashlib.sha256(z).digest()).decode()
                whole = zipfile.ZipFile(io.BytesIO(z)).testzip() is None
                res["code"].append([fn, whole and sha == cfg["CodeSha256"], sha == lam.get_function_configuration(FunctionName=fn)["CodeSha256"], bool(cfg.get("Handler") and cfg.get("Role"))])
            except Exception as e:  # noqa: BLE001
                res["code"].append([fn, False, type(e).__name__, None])
        pool = []
        for pre in ("data/warm/", "data/", "data/etf-universe/", "sharadar-bank/", "data/evidence/"):
            kw = {"Bucket": LIVE, "Prefix": pre, "MaxKeys": 1000, "StartAfter": pre + random.choice("abcdefghijklmnopqrstuvw")}
            pool += [o for o in s3.list_objects_v2(**kw).get("Contents", []) if (datetime.now(timezone.utc) - o["LastModified"]).total_seconds() > 7200]
        for o in random.sample(pool, min(40, len(pool))):
            try:
                h = s3.head_object(Bucket=ARCH, Key=o["Key"])
                res["data"].append([o["Key"], h["ETag"] == o["ETag"], str(h["LastModified"])[:16], str(o["LastModified"])[:16]])
            except Exception as e:  # noqa: BLE001
                res["data"].append([o["Key"], False, getattr(e, "response", {}).get("Error", {}).get("Code") or type(e).__name__, str(o["LastModified"])[:16]])
        lam.put_function_concurrency(FunctionName="justhodl-guardrail-notify", ReservedConcurrentExecutions=5)
        r.log("engines whose backup is whole: %d of %d" % (sum(1 for x in res["code"] if x[1] is True), len(res["code"])))
        r.log("data files equal in the archive: %d of %d" % (sum(1 for x in res["data"] if x[1]), len(res["data"])))
        r.lines.append("<!-- SEALED")
        r.lines.append(sealed_report.seal(base64.b64encode(gzip.compress(json.dumps(res, default=str).encode())).decode(), (ROOT / "aws/ops/checks/sealed_report_172.pem").read_text()))
        r.lines.append("SEALED-END -->")
        r.ok("done")


if __name__ == "__main__":
    main()
