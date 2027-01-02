"""ops 8006 - prove spot gold and friends are current again after the symdir series-cache top-up fix.

Coordinator relay 2026-12-15 (chart-pro thread): spot gold (TVC:GOLD) still ended December 11 on both charts. Cause (ops 8004):
warehouse_routing reads the directory's own data/series-cache/ copy at any age, so ids first answered by the free lanes or
the FMP lane froze at that answer. symdir now tops up a stale saved copy from the lanes when the last 30 shared days agree.

This op waits until the deployed symdir carries the fix, asks it for each id with nocache (one call each), and logs the last
date, source and top-up. It also blanks the saved copies of the 3 wrong OpenFIGI proxies (ops 8005 took them off the map, but
the bucket refuses deletes, so their saved copies would keep answering): each copy is overwritten with an empty answer,
only when it still holds the foreign listing's prices.
"""
from pathlib import Path
import base64
import gzip
import hashlib
import io
import json
import sys
import time
import urllib.request
import zipfile

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
BUCKET = "justhodl-dashboard-live"
FN = "justhodl-symdir"
CHECK = ["TVC:GOLD", "TVC:SILVER", "OANDA:XAUUSD", "TVC:DXY", "TVC:VIX", "FX:EURUSD", "SSE:931479"]
WRONG = {"NASDAQ:KRX": "KRX.F", "NASDAQ:KRZ": "KRZ.F", "NYSE:HUV": "HUV.F"}


def deployed_has_fix(lam):
    loc = lam.get_function(FunctionName=FN)["Code"]["Location"]
    z = zipfile.ZipFile(io.BytesIO(urllib.request.urlopen(loc, timeout=60).read()))
    return b"def _series_cache_topup(" in z.read("lambda_function.py")


def series(lam, sid):
    ev = {"mode": "series", "id": sid, "queryStringParameters": {"id": sid, "nocache": "1"}}
    out = lam.invoke(FunctionName=FN, Payload=json.dumps(ev).encode())
    p = json.loads(out["Payload"].read())
    body = p.get("body") or "{}"
    if p.get("isBase64Encoded"):
        body = gzip.decompress(base64.b64decode(body)).decode()
    return p.get("statusCode"), json.loads(body)


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=300, retries={"max_attempts": 0}))
    s3 = boto3.client("s3", region_name="us-east-1")
    with report("ops_8006_stale_saved_copy_topup_check") as r:
        t0 = time.time()
        while not deployed_has_fix(lam):
            if time.time() - t0 > 1800:
                r.fail("the deployed symdir still lacks the top-up after 30 minutes")
                return
            time.sleep(60)
        r.log("deployed symdir carries the top-up (waited %ds)" % (time.time() - t0))
        blanked = 0
        for sid, foreign in WRONG.items():
            for s in (sid, "tv:" + sid):
                h = hashlib.sha1(s.encode()).hexdigest()
                key = "data/series-cache/%s/%s.json" % (h[:2], h)
                try:
                    raw = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
                except Exception:  # noqa: BLE001
                    continue
                if foreign.encode() not in raw:
                    r.log("%s saved copy %s holds no %s, left alone" % (s, key, foreign))
                    continue
                stub = {"id": sid, "provider": "tv", "n": 0, "obs": [], "first": None, "last": None,
                        "note": "blanked 2026-12-15: an OpenFIGI look-alike (%s, another company) was wrongly served here" % foreign}
                s3.put_object(Bucket=BUCKET, Key=key, Body=json.dumps(stub).encode(), ContentType="application/json",
                              CacheControl="public, max-age=1800")
                blanked += 1
                r.log("%s saved copy %s blanked" % (s, key))
        res = {}
        for sid in CHECK + list(WRONG):
            try:
                st, d = series(lam, sid)
            except Exception as e:  # noqa: BLE001
                r.log("%s invoke failed %s" % (sid, type(e).__name__))
                continue
            rows = d.get("ohlc") or d.get("obs") or []
            last = rows[-1][0] if rows else None
            res[sid] = last
            r.log("%s status %s last %s n %s source %s topped_up %s error %s" % (
                sid, st, last, d.get("n"), str(d.get("source"))[:140], d.get("topped_up"), str(d.get("error") or "")[:120]))
            time.sleep(1)
        r.kv(blanked=blanked, gold_last=res.get("TVC:GOLD"), silver_last=res.get("TVC:SILVER"), vix_last=res.get("TVC:VIX"),
             eurusd_last=res.get("FX:EURUSD"), krx_last=res.get("NASDAQ:KRX"))
        good = (res.get("TVC:GOLD") or "") >= "2026-12-14" and (res.get("TVC:SILVER") or "") >= "2026-12-14"
        (r.ok if good else r.fail)("spot gold and silver current" if good else "gold or silver still stale")


if __name__ == "__main__":
    main()
