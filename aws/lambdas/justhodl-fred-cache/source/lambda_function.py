"""justhodl-fred-cache 1.0.0: keeps data/fred-cache.json current.

The FRED cache was last written on 2026-09-18, when the daily report moved to its
own stores and stopped refreshing it; the shared FRED shim and several engines kept
reading three-month-old values. This engine refetches every series in the cache
from FRED once a day (newest 120 observations each, about one request every half
second, under FRED's 120 a minute) and writes the same document shape back.
A series FRED does not answer keeps its old list, so its old fetched_at shows
readers it is stale. It starts nothing and logs no signal."""
try:  # FRED first, the publisher's own number when FRED is missing or late (aws/shared/direct_stand_in)
    import direct_stand_in  # noqa: F401
except Exception:  # noqa: BLE001 - it never blocks the engine
    pass
import json
import os
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timezone

import boto3

from fc_build import SERIES, merge, parse, healthy
from managed_secret import managed_secret

VERSION = "1.0.0"
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
CACHE_KEY = "data/fred-cache.json"
STATUS_KEY = "data/fred-cache-status.json"
GAP_S = 0.55
s3 = boto3.client("s3", region_name="us-east-1")


def _read(key):
    try:
        return json.loads(s3.get_object(Bucket=BUCKET, Key=key)["Body"].read())
    except Exception as e:  # noqa: BLE001
        print(f"[fred-cache] read {key}: {str(e)[:80]}")
        return None


def _fetch(sid, key):
    q = urllib.parse.urlencode({"series_id": sid, "api_key": key, "file_type": "json",
                                "sort_order": "desc", "limit": 130})
    url = "https://api.stlouisfed.org/fred/series/observations?" + q
    for attempt in range(3):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": "JustHodl-fred-cache/1.0"})
            with urllib.request.urlopen(req, timeout=20) as r:
                return parse(json.loads(r.read()), datetime.now(timezone.utc).isoformat())
        except urllib.error.HTTPError as e:
            if e.code in (429, 500, 502, 503, 504) and attempt < 2:
                time.sleep(3 * (attempt + 1)); continue
            print(f"[fred-cache] {sid}: HTTP {e.code}")
            return []
        except Exception as e:  # noqa: BLE001
            if attempt < 2:
                time.sleep(1.5); continue
            print(f"[fred-cache] {sid}: {type(e).__name__}")
            return []
    return []


def lambda_handler(event, context):
    t0 = time.time()
    key = managed_secret(("FRED_API_KEY", "FRED_KEY"), ("/justhodl/fred/api-key",))
    if not key:
        return {"statusCode": 500, "body": "no FRED key"}
    old = _read(CACHE_KEY) or {}
    series = list(SERIES) + sorted(k for k in old if k not in SERIES and isinstance(old.get(k), list))
    fresh, failed = {}, []
    for sid in series:
        if context is not None and hasattr(context, "get_remaining_time_in_millis") \
                and context.get_remaining_time_in_millis() < 20000:
            failed.append(sid); continue
        got = _fetch(sid, key)
        if got:
            fresh[sid] = got
        else:
            failed.append(sid)
        time.sleep(GAP_S)
    doc, counts = merge(old, fresh, series)
    wrote = healthy(counts)
    if wrote:
        s3.put_object(Bucket=BUCKET, Key=CACHE_KEY, Body=json.dumps(doc).encode(),
                      ContentType="application/json", CacheControl="max-age=1800")
    newest = sorted(((v[0]["date"], k) for k, v in fresh.items()), reverse=True)[:1]
    status = {"engine": "justhodl-fred-cache", "version": VERSION,
              "generated_at": datetime.now(timezone.utc).isoformat(), "wrote_cache": wrote,
              "counts": counts, "failed": failed[:60], "seconds": round(time.time() - t0, 1),
              "newest_observation": newest[0][0] if newest else None}
    s3.put_object(Bucket=BUCKET, Key=STATUS_KEY, Body=json.dumps(status).encode(),
                  ContentType="application/json", CacheControl="max-age=300")
    print(json.dumps(status)[:800])
    return {"statusCode": 200, "body": json.dumps(counts)}
