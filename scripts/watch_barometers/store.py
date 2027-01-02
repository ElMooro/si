"""store - reads and writes of the watchlist barometers. What the page shows goes to data/watch-barometers*; histories (licensed closes
among them) and the working record stay in the private bucket. It can put files under those two places and nowhere else."""
from __future__ import annotations

import gzip
import hashlib
import json
import os

BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
PRIVATE = os.environ.get("AI_PRIVATE_BUCKET", "justhodl-ai-857687956942")
READ = [0, 0]
WROTE = [0, 0]
_S3 = None


def s3():
    global _S3
    if _S3 is None:
        import boto3
        from botocore.config import Config
        _S3 = boto3.client("s3", region_name="us-east-1", config=Config(max_pool_connections=40, retries={"max_attempts": 5}))
    return _S3


def raw(key, bucket=BUCKET):
    b = s3().get_object(Bucket=bucket, Key=key)["Body"].read()
    READ[0] += 1
    READ[1] += len(b)
    return gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b


def get(key, bucket=BUCKET, default=None):
    try:
        return json.loads(raw(key, bucket))
    except Exception:  # noqa: BLE001 - a missing input is named by the caller, never invented
        return default


def private(key):
    """A private file, or None when it was never written. Any other refusal is an error: a lost bank is never mistaken for a new one."""
    try:
        return raw(key, PRIVATE)
    except Exception as e:  # noqa: BLE001
        if getattr(e, "response", {}).get("Error", {}).get("Code") in ("NoSuchKey", "404"):
            return None
        raise


def names(prefix, bucket=BUCKET):
    out, more = [], {}
    while True:
        d = s3().list_objects_v2(Bucket=bucket, Prefix=prefix, **more)
        out += [o["Key"] for o in d.get("Contents") or []]
        if not d.get("IsTruncated"):
            return out
        more = {"ContinuationToken": d["NextContinuationToken"]}


def allowed(key, bucket):
    return (bucket == BUCKET and (key == "data/watch-barometers.json" or key.startswith("data/watch-barometers/"))) or \
           (bucket == PRIVATE and key.startswith("watch-barometers/"))


def digest(doc):
    return hashlib.sha1(json.dumps(doc, sort_keys=True, separators=(",", ":"), default=str).encode()).hexdigest()[:16]


def put(key, doc, bucket=BUCKET, max_age=300):
    assert allowed(key, bucket), "the barometers may not write " + key
    kw = {"CacheControl": "max-age=%d" % max_age if bucket == BUCKET else "no-store", "ContentType": "application/json"}
    if isinstance(doc, bytes):
        body, kw["ContentType"] = doc, "application/octet-stream"
    else:
        body = gzip.compress(json.dumps(doc, separators=(",", ":"), allow_nan=False, ensure_ascii=False).encode(), 6)
        kw["ContentEncoding"] = "gzip"
    s3().put_object(Bucket=bucket, Key=key, Body=body, **kw)
    WROTE[0] += 1
    WROTE[1] += len(body)
