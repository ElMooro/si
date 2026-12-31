# read-only: today's risk readings of every engine, and the free series a risk on / risk off call can be tested on
import json, gzip, time, sys, os, urllib.request, urllib.parse
from concurrent.futures import ThreadPoolExecutor
import boto3
import jh_pass  # noqa
from managed_secret import managed_secret
s3 = boto3.client("s3"); B = "justhodl-dashboard-live"
os.makedirs("out/docs", exist_ok=True)
def get(k):
    b = s3.get_object(Bucket=B, Key=k)["Body"].read()
    return gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b
def doc(k):
    try:
        o = s3.head_object(Bucket=B, Key=k); b = get(k); open("out/docs/" + k.replace("/", "~"), "wb").write(b)
        return k, len(b), str(o["LastModified"])[:16]
    except Exception as e: return k, "MISSING", type(e).__name__
fk = managed_secret(("FRED_API_KEY", "FRED_KEY"), ("/justhodl/fred/api-key",))
S = {}
def http(u, h=None):
    for k in range(4):
        try:
            b = urllib.request.urlopen(urllib.request.Request(u, headers=h or {"User-Agent": "Mozilla/5.0", "Accept-Encoding": "gzip"}), timeout=60).read()
            return gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b
        except Exception as e: err = e; time.sleep(2 * (k + 1))
    raise RuntimeError(type(err).__name__ + str(getattr(err, "code", "")))
def fred(i):
    o = json.loads(http("https://api.stlouisfed.org/fred/series/observations?file_type=json&observation_start=1985-01-01&series_id=%s&api_key=%s" % (i, fk)))
    return [(x["date"], float(x["value"])) for x in o["observations"] if x["value"] not in (".", "")]
def own(i):
    o = json.loads(http("https://justhodl-data-proxy.raafouis.workers.dev" + i)); out = {}
    from datetime import datetime, timedelta
    for b in o.get("bars") or o.get("obs") or []:
        t, v = (b[0], b[-1]) if isinstance(b, (list, tuple)) else (b.get("time", b.get("t", b.get("date"))), b.get("close", b.get("c", b.get("value", b.get("v")))))
        if v is not None: out[t[:10] if isinstance(t, str) else (datetime(1970,1,1)+timedelta(seconds=t/1000 if abs(t)>4e10 else t)).date().isoformat()] = float(v)
    return sorted(out.items())
def yahoo(sym):
    from datetime import datetime, timezone
    from zoneinfo import ZoneInfo
    x = json.loads(http("https://query1.finance.yahoo.com/v8/finance/chart/%s?period1=315532800&period2=%d&interval=1d" % (urllib.parse.quote(sym), time.time() + 86400)))["chart"]["result"][0]
    z = ZoneInfo(x["meta"].get("exchangeTimezoneName") or "UTC")
    return sorted({datetime.fromtimestamp(t, z).date().isoformat(): p for t, p in zip(x["timestamp"], x["indicators"]["quote"][0]["close"]) if p}.items())
