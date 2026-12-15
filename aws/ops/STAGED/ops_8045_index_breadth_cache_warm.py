"""ops 8045 - the ops 8009 recount showed 5 index breadth ids (INDEX:S1FI, S1OF, S1OH, S1TW, R3TW) as blank although
the engine wrote them and symdir's series route answers them (ops 8008). /quote reuses any cached copy up to 10 days
old and fetches at most 12 misses per call, so an older empty answer can hide a new lane.

1. Read the engine summary's ids (data/warm/free-lanes/index-breadth.json) plus the 3 lag ids.
2. Ask symdir for each id's series with nocache (one call each, 0.5 s apart) so its cached copy is the lane's.
3. Ask /quote for all of them in batches of 20 and log any id that still answers no value.
"""
from pathlib import Path
import base64
import gzip
import json
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
LAGS = ["INDEX:MNTH", "INDEX:MOTH", "INDEX:MPTH"]


def call(lam, ev):
    out = lam.invoke(FunctionName="justhodl-symdir", Payload=json.dumps(ev).encode())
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
    with report("ops_8045_index_breadth_cache_warm") as r:
        summ = json.loads(s3.get_object(Bucket="justhodl-dashboard-live", Key="data/warm/free-lanes/index-breadth.json")["Body"].read())
        ids = sorted(summ.get("ids") or []) + LAGS
        r.kv(ids=len(ids))
        bad_series = []
        for sid in ids:
            try:
                st, b = call(lam, {"mode": "series", "id": sid, "queryStringParameters": {"id": sid, "nocache": "1"}})
                obs = b.get("obs") or b.get("ohlc") or b.get("data") or []
                if st != 200 or not obs:
                    bad_series.append(sid)
                    r.log("series %s status %s keys %s" % (sid, st, list(b)[:8]))
            except Exception as e:  # noqa: BLE001
                bad_series.append(sid)
                r.log("series %s failed %s" % (sid, type(e).__name__))
            time.sleep(0.5)
        r.kv(series_without_data=len(bad_series))
        bad_quote = []
        for i in range(0, len(ids), 20):
            part = ids[i:i + 20]
            st, b = call(lam, {"mode": "quote", "ids": ",".join(part), "queryStringParameters": {"ids": ",".join(part)}})
            q = b.get("quotes") or {}
            for sid in part:
                v = q.get(sid) or {}
                if not v.get("ok"):
                    bad_quote.append(sid)
            time.sleep(1)
        r.kv(quote_without_value=len(bad_quote))
        r.log("quote still blank: %s" % bad_quote)
        r.ok("%d of %d ids quote a value" % (len(ids) - len(bad_quote), len(ids)))


if __name__ == "__main__":
    main()
