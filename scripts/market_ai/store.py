"""store - reads and writes for the market AI. Everything it learns from sits in the system's own bucket or at a free public
source; everything private (panels, models, licensed prices) stays under PRIVATE. Nothing here can start an engine, change a
schedule or a limit, or place an order: it only gets and puts files under three prefixes."""
from __future__ import annotations

import gzip
import io
import json
import os
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "aws" / "shared"))
import copp_gate_docs  # noqa: E402
try:
    import jh_pass  # noqa: F401,E402  (from here on every request to the site carries its pass, whoever imports this first)
except Exception:  # noqa: BLE001
    pass
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
PRIVATE = os.environ.get("AI_PRIVATE_BUCKET", "justhodl-ai-857687956942")
PUB = "data/market-ai/"          # public: predictions, odds, grades, records (never a licensed price or a note)
PRIV = "market-ai/"              # in the private bucket: panels, models, versions
UA = "JustHodl-MarketAI/1.0"
_S3 = None
READ = [0, 0]                    # files and bytes read from the bucket, so the run can say what it costs


def s3():
    global _S3
    if _S3 is None:
        import boto3
        from botocore.config import Config
        _S3 = boto3.client("s3", region_name="us-east-1", config=Config(max_pool_connections=40, retries={"max_attempts": 5}))
    return _S3


def raw(key, bucket=BUCKET):
    b = s3().get_object(Bucket=bucket, Key=key)["Body"].read()
    READ[0], READ[1] = READ[0] + 1, READ[1] + len(b)
    return gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b


def get(key, bucket=BUCKET, default=None):
    try:
        return json.loads(raw(key, bucket))
    except Exception:  # noqa: BLE001 - a missing input is named by the caller, never invented
        return default


def names(prefix, bucket=PRIVATE):
    out, more = [], {}
    while True:
        d = s3().list_objects_v2(Bucket=bucket, Prefix=prefix, **more)
        out += [o["Key"] for o in d.get("Contents") or []]
        if not d.get("IsTruncated"):
            return out
        more = {"ContinuationToken": d["NextContinuationToken"]}


def allowed(key, bucket):
    return (bucket == BUCKET and (key.startswith(PUB) or key == "data/market-ai.json")) or (bucket == PRIVATE and key.startswith(PRIV))


def put(key, doc, bucket=BUCKET, max_age=300, once=False):
    """once=True: written only if nothing is there yet (a published prediction is never rewritten). Returns True when written."""
    assert allowed(key, bucket), "the market AI may not write " + key
    body = doc if isinstance(doc, bytes) else json.dumps(doc, separators=(",", ":"), allow_nan=False, default=str).encode()
    kw = {"ContentType": "application/json", "CacheControl": "max-age=%d" % max_age}
    if key in copp_gate_docs.DOCS:                                     # no stock as a buy while Copp says no (Khalid, 2027-01-02)
        body = copp_gate_docs.body(key, body)
    if not isinstance(doc, bytes):
        body, kw["ContentEncoding"] = gzip.compress(body, 6), "gzip"
    if once:
        kw["IfNoneMatch"] = "*"
    try:
        s3().put_object(Bucket=bucket, Key=key, Body=body, **kw)
        return True
    except Exception as ex:  # noqa: BLE001
        if once and "PreconditionFailed" in str(ex):
            return False
        raise


def put_npz(key, **arrays):
    import numpy as np
    f = io.BytesIO()
    np.savez_compressed(f, **arrays)
    put(key, f.getvalue(), PRIVATE)


def get_npz(key):
    import numpy as np
    try:
        return dict(np.load(io.BytesIO(s3().get_object(Bucket=PRIVATE, Key=key)["Body"].read()), allow_pickle=False))
    except Exception:  # noqa: BLE001
        return None


def http(url, timeout=60, tries=3, pause=2.0):
    last = None
    for k in range(tries):
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": UA, "Accept-Encoding": "gzip"}), timeout=timeout) as r:
                b = r.read()
                return gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b
        except urllib.error.HTTPError as ex:
            last = ex
            if ex.code in (400, 401, 403, 404, 410):     # a refusal is an answer: never asked again by another way
                break
            time.sleep(pause * (k + 1))
        except Exception as ex:  # noqa: BLE001
            last = ex
            time.sleep(pause * (k + 1))
    raise last


def secret(names, params):
    from managed_secret import managed_secret
    return managed_secret(names, params) or ""


def quote(x):
    return urllib.parse.quote(x, safe="")
