import sys, os, json, gzip, re, urllib.request, urllib.parse, io, zipfile, csv, time
from concurrent.futures import ThreadPoolExecutor
sys.path.insert(0, "aws/shared")
import boto3
from botocore.config import Config
OUT = sys.argv[1] if len(sys.argv) > 1 else "/tmp/o"; B = "justhodl-dashboard-live"
s3 = boto3.client("s3", region_name="us-east-1", config=Config(max_pool_connections=48))
def raw(k):
    try: b = s3.get_object(Bucket=B, Key=k)["Body"].read()
    except Exception as e: print("MISSING", k, str(e)[:90]); return None
    return gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b
def put(name, b):
    p = os.path.join(OUT, name); os.makedirs(os.path.dirname(p), exist_ok=True); open(p, "wb").write(b if isinstance(b, bytes) else json.dumps(b).encode())
def save(k, cap=None):
    b = raw(k)
    if b is None: return
    put("s3/" + k.replace("/", "__"), b[:cap] if cap else b); print("saved", k, len(b))
def ls(p, delim=None, n=60, tail=False):
    kw = {"Bucket": B, "Prefix": p, "MaxKeys": 1000}
    if delim: kw["Delimiter"] = delim
    c, q = [], []
    for r in s3.get_paginator("list_objects_v2").paginate(**kw):
        c += r.get("Contents", []); q += [x["Prefix"] for x in r.get("CommonPrefixes", [])]
        if len(c) > 40000: break
    f = [(o["Key"][len(p):], o["Size"], str(o["LastModified"])[:10]) for o in c]
    print("LS", p, len(c), len(q), q[:n], f[:n] if not tail else f[:3] + ["..."] + f[-n:])
_K = None
def key():
    global _K
    if _K is None:
        from managed_secret import managed_secret
        _K = managed_secret(("FMP_KEY",), ("/justhodl/fmp/api-key",))
    return _K
def fmp(path, raw_=False, **q):
    q["apikey"] = key()
    for i in range(3):
        try:
            with urllib.request.urlopen("https://financialmodelingprep.com/stable/" + path + "?" + urllib.parse.urlencode(q), timeout=60) as r: b = r.read(); return b if raw_ else json.loads(b)
        except Exception as e: err = re.sub("apikey=[^&\\s]+", "", str(e))[:200]; time.sleep(2)
    return {"_err": err}
UA = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36"
def get(url, hdr=None, t=60):
    with urllib.request.urlopen(urllib.request.Request(url, headers=hdr or {"User-Agent": UA}), timeout=t) as r: return r.read()
SEC = {"User-Agent": "research-client contact@example.com", "Accept-Encoding": "identity"}
