#!/usr/bin/env python3
"""ops 15711 (second use, read-only) - where the old copy of ECONOMICS:MNMPRYY is still served from."""
import gzip
import json
import sys
import urllib.request
from pathlib import Path

import boto3

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws/ops"))
from ops_report import report  # noqa: E402

B, T = "justhodl-dashboard-live", "ECONOMICS:MNMPRYY"


def main():
    s3 = boto3.client("s3", region_name="us-east-1")
    lam = boto3.client("lambda", region_name="us-east-1")
    import importlib.util
    sp = importlib.util.spec_from_file_location("p79", ROOT / "aws/ops/STAGED/ops_7987_alias_map_build_warm.py")
    P = importlib.util.module_from_spec(sp)
    sp.loader.exec_module(P)
    with report("ops_15711_old_copy_look") as r:
        r.log("map: %s" % json.loads(s3.get_object(Bucket=B, Key="data/warm/free-lanes/alias-map.json")["Body"].read())["map"].get(T))
        o = s3.get_object(Bucket=B, Key="data/warm/free-lanes/alias/ECONOMICS__MNMPRYY.json.gz")
        d = json.loads(gzip.decompress(o["Body"].read()))
        r.log("copy: %s %s %s last %s" % (o["LastModified"], d.get("lane"), d.get("entry"), d["ohlc"][-2:]))
        for u in ("/series?id=" + T, "/series?id=" + T + "&nocache=1", "/series?id=lib:ns-mongolia/DT_NSO_1100_015V12.0.6"):
            with urllib.request.urlopen(urllib.request.Request(P.PROXY + u, headers={"User-Agent": "Mozilla/5.0", "Origin": "https://justhodl.ai"}), timeout=60) as h:
                b = json.loads(h.read())
                r.log("%s %s | %s" % (u, {k: v for k, v in h.headers.items() if k.lower() in ("cache-control", "age", "cf-cache-status", "x-cache", "date")}, str((b.get("ohlc") or b.get("obs") or [None])[-1])))
        x = lam.invoke(FunctionName="justhodl-symdir", Payload=json.dumps({"mode": "fmp-warm", "ids": [T], "nocache": True, "budget_s": 120}).encode())["Payload"].read()
        r.log("refreshed: %s" % x[:300])
        import time
        for n in range(3):
            time.sleep(8)
            with urllib.request.urlopen(urllib.request.Request(P.PROXY + "/series?id=" + T + "&nocache=%d" % time.time(), headers={"User-Agent": "Mozilla/5.0"}), timeout=60) as h:
                r.log("now %s" % (json.loads(h.read()).get("ohlc") or [None])[-2:])
        r.ok("done")


if __name__ == "__main__":
    main()
