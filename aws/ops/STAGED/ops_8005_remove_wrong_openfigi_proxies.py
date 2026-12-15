"""ops 8005 - take out the 3 wrong OpenFIGI proxies that ops 8001 added.

NASDAQ:KRX, NASDAQ:KRZ and NYSE:HUV are US watchlist listings. OpenFIGI's ticker search answered with other
companies that share the ticker abroad (Kingspan, Kerry Group, Hung Hing Printing), and 8001's proxy rule wired their
Frankfurt lines in. Wrong data is worse than blank: this removes the 3 map entries, their alias banks and the chart's
saved copies of them, then checks that each id no longer charts those prices. The 3 exact NEO matches stay.
"""
from pathlib import Path
import hashlib
import importlib.util
import json
import re
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
WRONG = ["NASDAQ:KRX", "NASDAQ:KRZ", "NYSE:HUV"]


def main():
    import boto3
    from ops_report import report
    spec = importlib.util.spec_from_file_location("p7987", ROOT / "aws/ops/STAGED/ops_7987_alias_map_build_warm.py")
    P = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(P)
    s3 = boto3.client("s3", region_name="us-east-1")
    with report("ops_8005_remove_wrong_openfigi_proxies") as r:
        cur = json.loads(s3.get_object(Bucket=P.BUCKET, Key=P.MAP_KEY)["Body"].read())
        s3.put_object(Bucket=P.BUCKET, Key="data/backups/alias-map-before-8005.json", Body=json.dumps(cur).encode(),
                      ContentType="application/json")
        gone = []
        for t in WRONG:
            e = cur["map"].get(t)
            if e and e.get("rule") == "openfigi-proxy":
                del cur["map"][t]
                gone.append(t)
            r.log("%s entry %s" % (t, e))
        cur.update(built_by=(cur.get("built_by") or "") + " - 8005", built_at=time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()))
        s3.put_object(Bucket=P.BUCKET, Key=P.MAP_KEY, Body=json.dumps(cur, indent=1).encode(),
                      ContentType="application/json", CacheControl="no-store")
        deleted = []
        for t in WRONG:
            keys = ["data/warm/free-lanes/alias/" + re.sub(r"[^A-Za-z0-9_.\-!]", "__", t.upper()) + ".json.gz"]
            for s in (t, "tv:" + t):
                h = hashlib.sha1(s.encode()).hexdigest()
                keys.append("data/series-cache/%s/%s.json" % (h[:2], h))
            for k in keys:
                try:
                    s3.head_object(Bucket=P.BUCKET, Key=k)
                except Exception:  # noqa: BLE001
                    continue
                s3.delete_object(Bucket=P.BUCKET, Key=k)
                deleted.append(k)
        r.kv(removed=len(gone), objects_deleted=len(deleted), map_size=len(cur["map"]))
        r.log("deleted %s" % deleted)
        time.sleep(660)                                  # the alias lane rereads its map every 10 minutes
        bad = 0
        for t in WRONG:
            ok, why, src = P.chart_accepts(t)
            if ok and src and "Yahoo" in str(src):
                bad += 1
            r.log("%s now: %s %s %s" % (t, ok, why, src))
        r.kv(still_serving_proxy=bad)
        (r.ok if not bad else r.fail)("wrong proxies removed" if not bad else "a proxy still answers")


if __name__ == "__main__":
    main()
