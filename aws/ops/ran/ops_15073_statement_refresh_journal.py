"""Read only: why the accounting source refresh of run 52729874652 (the first with all 503 S&P 500 members) stopped after three
requests. Reads its refresh journal and the journals of the failed provider requests (status, rate headers; no key, no body)."""
from pathlib import Path
import json
import re
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "ops" / "checks"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
from ops_report import report  # noqa: E402

with report("ops_15073_statement_refresh_journal") as r:
    import boto3
    import financial_statement_campaign as C
    s3 = boto3.client("s3", region_name="us-east-1")
    for run in ("52729874652", "52622227850"):
        req = "scheduled-accounting-source:" + run
        key = C.request_key(req, "refresh")
        try:
            doc = json.loads(s3.get_object(Bucket=C.BUCKET, Key=key)["Body"].read())
        except Exception as e:  # noqa: BLE001
            r.log("%s: no journal (%s)" % (run, type(e).__name__))
            continue
        errs = doc.get("source_errors") or {}
        r.log("%s: status %s, started %s, error %s, captures %d, source errors %s" % (run, doc.get("status"), doc.get("started_at"), doc.get("error_type"), len(doc.get("captures") or {}), errs))
        if run != "52729874652":
            continue
        for url, kind in list(errs.items())[:5]:
            sk = C.request_key(req, url)
            try:
                v = json.loads(s3.get_object(Bucket=C.BUCKET, Key=sk)["Body"].read())
            except Exception as e:  # noqa: BLE001
                r.log("  %s: no request journal (%s)" % (url.split("?")[0][-60:], type(e).__name__))
                continue
            spec = v.get("spec") or {}
            r.log("  %s %s %s: status %s, http %s, error %s, headers %s, bytes %s" % (spec.get("symbol"), spec.get("endpoint"), spec.get("period"), v.get("status"),
                  v.get("http_status"), v.get("error_type"), v.get("headers"), (v.get("original") or {}).get("bytes")))
            orig = (v.get("original") or {})
            if orig.get("key") and (orig.get("bytes") or 0) < 2000:
                try:
                    body = s3.get_object(Bucket=C.BUCKET, Key=orig["key"])["Body"].read()[:300].decode("utf-8", "replace")
                    r.log("    body: %s" % re.sub(r"[A-Za-z0-9]{20,}", "<redacted>", body))
                except Exception as e:  # noqa: BLE001
                    r.log("    body not read (%s)" % type(e).__name__)
    r.ok("journal read")
    if False:
        sys.exit(1)
