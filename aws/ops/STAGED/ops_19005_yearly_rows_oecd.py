#!/usr/bin/env python3
"""ops 19005 - read only: the OECD's published yearly growth series the system already keeps (industry, retail trade, exports), the newest
readings of each, and China's output in every banked form. Reads our own bucket only."""
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import gzip
import json
import re
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME, BUCKET = "ops_19005_yearly_rows_oecd", "justhodl-dashboard-live"


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1", config=Config(max_pool_connections=20))

    def doc(key):
        b = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
        return json.loads(gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b)
    with report(NAME) as rep:
        m = json.loads((ROOT / "aws/lambdas/justhodl-direct-sources/source/ds_map.json").read_text())
        m = m.get("series") or next(v for v in m.values() if isinstance(v, dict) and "JPNCPIALLMINMEI" in v)
        ids = [k for k in m if re.search(r"PRINTO01GYSAM$|SLRTTO01GYSAM$|^PRINTO01..Q659S$|^SLRTTO01..Q659S$|^XTEXVA01|PROINDMISMEI$|^JPNCPIALLMINMEI$", k)]

        def one(i):
            try:
                d = doc("data/warm/direct/s/%s.json.gz" % i)
                return i, [d.get("ok"), d.get("check"), d.get("native"), (d.get("obs") or [])[-26:]]
            except Exception as e:
                return i, [None, type(e).__name__, None, []]
        with ThreadPoolExecutor(16) as pool:
            for i, v in pool.map(one, ids):
                print("d", i, json.dumps(v))
        P = {s["id"]: s for s in doc("data/warm/natstats/ns-imf-gdp/series.json.gz")["series"] if s["id"].startswith("CHN.") and ("B1GQ" in s["id"] or "NGDP_R" in s["id"])}
        G = {s["id"]: s for s in doc("data/warm/natstats/ns-world-gem/series.json.gz")["series"] if s["id"].endswith(".CHN") and ("GDP" in s["id"] or "IPTOT" in s["id"])}
        for d in (P, G):
            for k, s in d.items():
                print("chn", k, s["name"], json.dumps(s["obs"][-14:]))
        seen = set()
        for p in ("data/warm/oecd", "data/warm/eurostat-oecd", "data/warm/sdmx", "data/warm/direct/_"):
            for page in s3.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix=p, PaginationConfig={"MaxItems": 4000}):
                for o in page.get("Contents") or []:
                    if re.search(r"KEI|QNA|G20", o["Key"]):
                        seen.add((o["Key"], o["Size"], str(o["LastModified"])[:10]))
        for x in sorted(seen)[:40]:
            print("key", *x)
        try:
            for key in ("data/oecd-cli.json", "data/global-business-cycle.json"):
                d = doc(key)
                print("doc", key, list(d)[:20])
        except Exception as e:
            print("doc", str(e)[:100])
        rep.kv(series=len(ids))
    print("GREEN")


if __name__ == "__main__":
    main()
