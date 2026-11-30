"""ops 7088 - READ-ONLY: what the three provider errors in accounting refresh run 46408312075 were (daily health run 2026-11-30).

The daily health run dispatched the accounting source refresh at 11:19 UTC to prove the restored ops_6107 report fixed
its test gate (it did: step 5 green). The retain step then stopped at 480 of 3000 sources with 3 source errors at
11:26:29-30 UTC and journaled 'failed' (per-request journal; the 15:53 UTC schedule is not blocked). This reads the
run's refresh journal and the three errored source journals - http status and the provider's rate-limit headers only,
never a URL query string - to say whether a daytime dispatch collided with the FMP walkers (429) or something else broke.
No request to the provider, no write. Exit 1 only if the refresh journal cannot be read.
"""
from pathlib import Path
from urllib.parse import urlsplit
import hashlib
import json
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))

BUCKET = "justhodl-dashboard-live"
PRIVATE = "audit-private/20260909-originals/financial-statement-research/"
REQUEST = "scheduled-accounting-source:46408312075"


def request_key(request_id, label):
    return PRIVATE + "requests/" + hashlib.sha256((request_id + ":" + label).encode()).hexdigest() + ".json"


def safe_url(url):
    p = urlsplit(url)
    return p.netloc + p.path


def main():
    import boto3
    from ops_report import report

    s3 = boto3.client("s3", region_name="us-east-1")
    with report("ops_7088_accounting_refresh_rerun_errors") as r:
        r.heading("ops 7088 - the three provider errors of accounting refresh run 46408312075 (journals only; read-only)")
        r.section("A. the refresh journal")
        try:
            doc = json.loads(s3.get_object(Bucket=BUCKET, Key=request_key(REQUEST, "refresh"))["Body"].read())
        except Exception as exc:  # noqa: BLE001
            r.fail("refresh journal unreadable: %s: %s" % (type(exc).__name__, str(exc)[:200]))
            sys.exit(1)
        errors = doc.get("source_errors") or {}
        r.log("status %s | started %s | error_type %s | captures %d | source_errors %d" % (
            doc.get("status"), doc.get("started_at"), doc.get("error_type"), len(doc.get("captures") or {}), len(errors)))
        r.section("B. the errored source journals (host + path, status, rate-limit headers)")
        statuses = []
        for url, err in list(errors.items())[:10]:
            try:
                j = json.loads(s3.get_object(Bucket=BUCKET, Key=request_key(REQUEST, url))["Body"].read())
                h = j.get("headers") or {}
                statuses.append(j.get("http_status"))
                r.log("%s -> %s | status %s | journal status %s | requested %s received %s | ratelimit limit %s remaining %s reset %s | bytes %s" % (
                    safe_url(url), err, j.get("http_status"), j.get("status"), j.get("requested_at"), j.get("received_at"),
                    h.get("x-ratelimit-limit"), h.get("x-ratelimit-remaining"), h.get("x-ratelimit-reset"), (j.get("original") or {}).get("bytes")))
                orig = (j.get("original") or {}).get("key")
                if orig and (j.get("original") or {}).get("bytes", 0) <= 2000:
                    body = s3.get_object(Bucket=BUCKET, Key=orig)["Body"].read().decode("utf-8", "replace")
                    r.log("  body: %s" % body[:300].replace("\n", " "))
            except Exception as exc:  # noqa: BLE001
                r.warn("%s -> %s: journal unreadable: %s" % (safe_url(url), err, type(exc).__name__))
        if statuses and all(s == 429 for s in statuses):
            r.log("verdict: all three were HTTP 429 - the provider's rate limit; a daytime dispatch shares the FMP key with the walkers, the nightly slot does not")
        elif statuses:
            r.warn("verdict: statuses %s - not (only) a rate limit; inspect before the next scheduled run" % statuses)
        r.ok("read-only; nothing requested from the provider, nothing written")
    sys.exit(0)


if __name__ == "__main__":
    main()
