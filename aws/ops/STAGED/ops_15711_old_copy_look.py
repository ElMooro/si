#!/usr/bin/env python3
"""ops 15711 (third use, read-only) - every watchlist row wired to a library series shows that series: same last date, same value, as many dates."""
import importlib.util
import json
import sys
import time
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import boto3

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws/ops"))
from ops_report import report  # noqa: E402

PICKS = ("ops_15710_picks", "ops_15721_picks", "ops_15737_picks", "ops_15739_picks", "ops_15738_picks", "ops_15723_ukraine_picks")


def main():
    sp = importlib.util.spec_from_file_location("p79", ROOT / "aws/ops/STAGED/ops_7987_alias_map_build_warm.py")
    P = importlib.util.module_from_spec(sp)
    sp.loader.exec_module(P)
    lam = boto3.client("lambda", region_name="us-east-1")
    want = (ROOT / "aws/lambdas/justhodl-symdir/source/lambda_function.py").read_bytes()
    import io
    import zipfile
    t = time.time()
    while True:                                                                # the live code must be this commit's
        g = lam.get_function(FunctionName="justhodl-symdir")
        z = zipfile.ZipFile(io.BytesIO(urllib.request.urlopen(g["Code"]["Location"], timeout=120).read()))
        if g["Configuration"].get("LastUpdateStatus") == "Successful" and z.read("lambda_function.py") == want:
            break
        if time.time() - t > 1500:
            sys.exit("not deployed yet")
        time.sleep(20)
    with urllib.request.urlopen(urllib.request.Request(P.PROXY + "/series?id=ECONOMICS:MNMPRYY&nocache=1", headers={"User-Agent": "Mozilla/5.0"}), timeout=90) as h:   # its saved answer, still inside its hours, is read anew
        print("read anew", (json.loads(h.read()).get("ohlc") or [None])[-1])
    picks = {}
    for n in PICKS:
        picks.update(json.loads((ROOT / ("aws/ops/STAGED/%s.json" % n)).read_text()))
    s3 = boto3.client("s3", region_name="us-east-1")
    mp = json.loads(s3.get_object(Bucket=P.BUCKET, Key=P.MAP_KEY)["Body"].read())["map"]

    def pull(i):
        for k in range(3):
            try:
                with urllib.request.urlopen(urllib.request.Request(P.PROXY + "/series?id=" + urllib.parse.quote(i, safe="") + "&nocache=%d" % time.time(), headers={"User-Agent": "Mozilla/5.0"}), timeout=90) as h:
                    d = json.loads(h.read())
                return [(str(r[0])[:10], float(r[4])) for r in d.get("ohlc") or []] or [(str(o[0])[:10], float(o[1])) for o in d.get("obs") or [] if o[1] is not None]
            except Exception:  # noqa: BLE001
                time.sleep(2 * (k + 1))
        return []

    def one(k):
        e = mp.get(k) or {}
        row = pull(k)
        lib = pull(e["target"]) if str(e.get("target") or "").startswith("lib:") else None
        if not row:
            return k, False, "silent"
        if lib is None or e.get("transform"):
            ok = lib is None or row[-1][0] == lib[-1][0]
            return k, ok, "%d dates, last %s%s" % (len(row), row[-1], "" if lib is None else ", library ends %s" % lib[-1][0])
        f = float(e.get("scale") or 1)
        a = dict(row)
        off = [d for d, v in lib if d not in a or abs(a[d] - v * f) > abs(v * f) * 1e-6 + 1e-9]
        return k, not off, "%d dates, last %s; library %d, last %s; %d differ %s" % (len(row), row[-1], len(lib), lib[-1], len(off), off[:2])
    with report("ops_15711_old_copy_look") as r:
        bad = 0
        with ThreadPoolExecutor(4) as ex:
            for k, ok, say in ex.map(one, [k for k in picks if k in mp]):
                bad += not ok
                (r.log if ok else r.fail)("%s %s" % (k, say))
        r.log("not in the map: %s" % [k for k in picks if k not in mp])
        r.log("%d rows, %d wrong" % (len(picks), bad))


if __name__ == "__main__":
    main()
