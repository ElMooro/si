#!/usr/bin/env python3
"""Which FRED series may not go into a public picture (Khalid, 2026-12-24: "a feature of you can view and post charts on x").

FRED tags every series with its owner's terms. "Copyrighted: pre-approval required" means the owner's written permission is
needed before anyone publishes it (S&P, ICE BofA, Nasdaq and others); the public-domain and citation-required ones may be shown with
their source named. This lists the first kind, ids only, for the Post to X window (jh-post-x.js).

Writes data/x-post/fred-rights.json: {generated_at, tag, count, ids: [...]}. Run by .github/workflows/x-post-rights.yml on the
1st of each month; the window treats a list older than 70 days, or a missing one, as "not checked" and says so."""
import json
import os
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timezone

BUCKET, KEY = "justhodl-dashboard-live", "data/x-post/fred-rights.json"
TAG = "copyrighted: pre-approval required"
API = "https://api.stlouisfed.org/fred/tags/series"
PAGE = 1000


def fetch(key, offset, tries=4):
    q = urllib.parse.urlencode({"tag_names": TAG, "api_key": key, "file_type": "json", "limit": PAGE, "offset": offset, "order_by": "series_id"})
    for i in range(tries):
        try:
            with urllib.request.urlopen(API + "?" + q, timeout=60) as r:
                return json.load(r)
        except urllib.error.HTTPError as e:                     # never print the address: it carries the key
            if e.code not in (429, 500, 502, 503, 504) or i == tries - 1:
                raise RuntimeError("FRED answered %d at offset %d" % (e.code, offset)) from None
        except (urllib.error.URLError, TimeoutError):
            if i == tries - 1:
                raise RuntimeError("FRED did not answer at offset %d" % offset) from None
        time.sleep(3 * (i + 1))


def collect(get, pause=0.6):
    """Every id under the tag; raises when the pages do not add up to FRED's own count."""
    ids, offset, total = set(), 0, None
    while total is None or offset < total:
        d = get(offset)
        total = int(d["count"])
        rows = d.get("seriess") or []
        if not rows and offset < total:
            raise RuntimeError("empty page at %d of %d" % (offset, total))
        ids.update(str(x["id"]).upper() for x in rows)
        offset += PAGE
        time.sleep(pause)
    if len(ids) < 0.99 * total or total < 100:
        raise RuntimeError("%d ids for a count of %d" % (len(ids), total))
    return sorted(ids)


def build(ids):
    return {"generated_at": datetime.now(timezone.utc).isoformat(timespec="seconds"), "tag": TAG, "count": len(ids), "ids": ids}


def key_of():
    for n in ("FRED_API_KEY", "FRED_KEY"):
        if os.environ.get(n):
            return os.environ[n]
    import boto3
    env = boto3.client("lambda", "us-east-1").get_function_configuration(FunctionName="dollar-strength-agent")["Environment"]["Variables"]
    return env.get("FRED_API_KEY") or env["FRED_KEY"]


def main():
    import boto3
    key = key_of()
    print("::add-mask::" + key)
    doc = build(collect(lambda o: fetch(key, o)))
    boto3.client("s3", "us-east-1").put_object(Bucket=BUCKET, Key=KEY, Body=json.dumps(doc, separators=(",", ":")).encode(), ContentType="application/json", CacheControl="public, max-age=3600")
    print("%d FRED series need their owner's permission" % doc["count"])
    return doc


if __name__ == "__main__":
    main()
    sys.exit(0)
