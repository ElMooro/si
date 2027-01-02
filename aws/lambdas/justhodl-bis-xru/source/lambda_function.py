"""justhodl-bis-xru - the BIS exchange-rate bank.

Once a day it asks the BIS for WS_XRU, monthly, every economy, since 2000 (one request, about 0.7 MB on the wire), and
keeps
  data/warm/bis/xru/WS_XRU_M.csv.gz     the BIS's answer as it came (rewritten only when it changed)
  data/warm/bis/xru/monthly.json.gz     the same as one compact document: every economy's currency for one dollar, the
                                        end of each month and its average (rewritten only when the answer changed)
  data/warm/bis/xru/latest-summary.json what the last check found (small, every run)
An answer that is not the whole file (too few economies or values, or nothing newer than four months) replaces nothing.

Read by justhodl-dollar-desk (dw_monthly.py): the currencies no price bank quotes are drawn from these month-ends.

Events:  {}                 the daily check
         {"dry_run": true}  ask and parse, write nothing, return the summary
Why: the bulk walk of August kept WS_XRU cut at 40 MB and never asks again; the Dollar desk draws the currencies no
price bank quotes from these monthly prints.  Khalid 2026-11-29: "Yes" (refresh the BIS exchange-rate file so the
countries with no quote can be shown monthly).
"""
from datetime import datetime, timezone
import gzip
import hashlib
import json
import os
import time
import urllib.request

import boto3

import xru_bank as B

S3_BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
SOURCE = "https://stats.bis.org/api/v1/data/WS_XRU/M.../all?startPeriod=2000-01&format=csv"
AGENT = "JustHodlBot/1.0 justhodl-bis-xru"
RAW_KEY = "data/warm/bis/xru/WS_XRU_M.csv.gz"
BANK_KEY = "data/warm/bis/xru/monthly.json.gz"
SUMMARY_KEY = "data/warm/bis/xru/latest-summary.json"

s3 = boto3.client("s3")


def ask(url=SOURCE, timeout=90):
    """The BIS's answer as text.  One request."""
    req = urllib.request.Request(url, headers={"User-Agent": AGENT, "Accept": "text/csv", "Accept-Encoding": "gzip"})
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        raw = resp.read()
    body = gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw
    return body.decode("utf-8-sig", "replace")


def _before():
    try:
        return json.loads(s3.get_object(Bucket=S3_BUCKET, Key=SUMMARY_KEY)["Body"].read())
    except Exception:                                       # noqa: BLE001 - no summary yet: this is the first run
        return {}


def lambda_handler(event, context):
    event = event or {}
    started = time.time()
    now = datetime.now(timezone.utc).replace(microsecond=0)
    text = ask()
    digest = hashlib.sha256(text.encode("utf-8")).hexdigest()
    areas = B.parse(text)
    values = sum(len(a[c]["d"]) for a in areas.values() for c in B.COLLECTIONS)
    refused = B.check(areas, values, now.strftime("%Y-%m"))
    before = _before()
    out = {"checked_at": now.isoformat(), "source": SOURCE, "sha256": digest, "bytes": len(text.encode("utf-8")), "areas": len(areas), "values": values, "newest": B.newest(areas),
           "changed": digest != before.get("sha256"), "seconds": round(time.time() - started, 1)}
    if refused:
        raise RuntimeError("the BIS's answer replaces nothing: %s" % refused)
    if event.get("dry_run"):
        out["dry_run"] = True
        print("DRY RUN, nothing written: %s" % json.dumps(out))
        return out
    if out["changed"]:
        doc = B.document(areas, now.isoformat(), SOURCE, digest)
        s3.put_object(Bucket=S3_BUCKET, Key=RAW_KEY, Body=gzip.compress(text.encode("utf-8"), 6), ContentType="application/gzip")
        s3.put_object(Bucket=S3_BUCKET, Key=BANK_KEY, Body=gzip.compress(json.dumps(doc, separators=(",", ":"), allow_nan=False).encode("utf-8"), 6), ContentType="application/gzip")
        out["changed_at"] = now.isoformat()
    else:
        out["changed_at"] = before.get("changed_at")
    summary = dict(out, schema="bis-xru-summary.v1", bank=BANK_KEY, raw=RAW_KEY)
    s3.put_object(Bucket=S3_BUCKET, Key=SUMMARY_KEY, Body=json.dumps(summary, separators=(",", ":")).encode("utf-8"), ContentType="application/json", CacheControl="public, max-age=300")
    print("DONE %s" % json.dumps(out))
    return out
