"""Where the industry booms and busts study keeps its inputs: the private boom-signs-bank/v1/ beside the site's files.  Prints counts only."""
import gzip
import json
import os
import re
import threading
import time
import urllib.parse
import urllib.request

BUCKET, ROOT = "justhodl-dashboard-live", "boom-signs-bank/v1/"
UA = {"User-Agent": "Mozilla/5.0 (JustHodl research)"}
CACHE = os.environ.get("BOOM_CACHE")
_S, _L = {}, threading.Lock()


def s3():
    if "c" not in _S:
        import boto3
        from botocore.config import Config
        _S["c"] = boto3.client("s3", region_name="us-east-1", config=Config(max_pool_connections=64, retries={"max_attempts": 6}))
    return _S["c"]


def raw(key):
    if CACHE and key.startswith("sharadar-bank/"):          # read once a run: the industries and the single stocks use the same files
        p = os.path.join(CACHE, key.replace("/", "~"))
        if not os.path.exists(p):
            os.makedirs(CACHE, exist_ok=True)
            b = s3().get_object(Bucket=BUCKET, Key=key)["Body"].read()
            with open(p + ".part%d" % threading.get_ident(), "wb") as f:
                f.write(b)
            os.replace(p + ".part%d" % threading.get_ident(), p)
        with open(p, "rb") as f:
            b = f.read()
    else:
        b = s3().get_object(Bucket=BUCKET, Key=key)["Body"].read()
    return gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b


def doc(key):
    return json.loads(raw(key))


def keep(name, body):
    """into the private bank, packed"""
    b = body if isinstance(body, bytes) else json.dumps(body, separators=(",", ":"), allow_nan=False).encode()
    s3().put_object(Bucket=BUCKET, Key=ROOT + name + ".gz", Body=gzip.compress(b, 6), ContentType="application/octet-stream", CacheControl="no-store")
    return len(b)


def kept(name):
    return raw(ROOT + name + ".gz")


def web(url, timeout=120, headers=UA, tries=3):
    for k in range(tries):
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers=headers), timeout=timeout) as f:
                return f.read()
        except Exception as ex:  # noqa: BLE001
            if k == tries - 1 or "404" in str(ex) or "400" in str(ex):
                raise
            time.sleep(4 * (k + 1))


def fred_key():
    from managed_secret import managed_secret
    return managed_secret(("FRED_API_KEY",), ("/justhodl/fred/api-key",)).strip()


def fred(path, **q):
    k = fred_key()
    url = "https://api.stlouisfed.org/fred/" + path + "?" + urllib.parse.urlencode(dict(q, api_key=k, file_type="json"))
    try:
        with _L:                     # one question every half second whoever asks (FRED allows 120 a minute)
            time.sleep(.52)
        return json.loads(web(url, 60, tries=4))
    except Exception as ex:  # noqa: BLE001
        raise RuntimeError(re.sub(re.escape(k), "", str(ex))[:120]) from None
