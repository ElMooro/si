#!/usr/bin/env python3
"""ops 16419 - Taiwan's and Iceland's yields answer his watchlist rows (Khalid Dec 28 03:06 UTC: "its taiwan 2 year hob bond yield and
other").  The library learns the new series now instead of at 23:45 UTC, the reviewed map points the rows at them (backup first), and every
row is read back through the site's own series service.  A row that does not answer gets its old route back."""
from pathlib import Path
import gzip
import importlib.util
import json
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
B, MAP = "justhodl-dashboard-live", "data/warm/free-lanes/alias-map.json"
NEW = {"TVC:TW%02dY" % n: ("lib:worldcurves/TW%02dY" % n, "Taiwan %d-year government bond yield" % n,
                          "Taiwan's central bank (%s), then daily closes; last value equal to TradingView's" % ("the traded market's monthly average" if n == 10 else "every Treasury auction since 2005")) for n in (2, 5, 10, 20, 30)}
NEW.update({"TVC:IS%02dY" % n: ("lib:worldcurves/IS%02dY" % n, "Iceland %d-year government bond yield" % n, "Central Bank of Iceland, constant maturity, daily since 2020; within 0.1 points of TradingView") for n in (1, 2, 3, 5, 7, 10)})
LATER = {"TVC:PH10Y": "ph-10y-tv", "TVC:VN02Y": "vn-2y-tv", "TVC:VN03Y": "vn-3y-tv", "TVC:PH03Y": "ph-3y-tv"}       # daily closes kept since Dec 17: they answer once 8 days are in


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    spec = importlib.util.spec_from_file_location("w70", ROOT / "aws/ops/STAGED/ops_10370_wire_econ_matches.py")
    W = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(W)
    P = W.load("p", "aws/ops/STAGED/ops_7987_alias_map_build_warm.py")
    s3 = boto3.client("s3", "us-east-1")
    lam = boto3.client("lambda", "us-east-1", config=Config(read_timeout=600, retries={"max_attempts": 0}))

    def load(k):
        b = s3.get_object(Bucket=B, Key=k)["Body"].read()
        return json.loads(gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b)

    def put(m):
        m["built_at"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
        s3.put_object(Bucket=B, Key=MAP, Body=json.dumps(m, indent=1).encode(), ContentType="application/json", CacheControl="no-store")

    def warm(t):
        try:
            q = json.loads(lam.invoke(FunctionName="justhodl-symdir", Payload=json.dumps({"mode": "fmp-warm", "ids": [t], "nocache": True, "budget_s": 60}).encode())["Payload"].read())
            return str((q.get("results") or {}).get(t))[:120]
        except Exception as e:  # noqa: BLE001
            return type(e).__name__
    with report("ops_16419_wire_taiwan_iceland_rows") as r:
        q = json.loads(lam.invoke(FunctionName="justhodl-provider-series", Payload=json.dumps({"providers": ["worldcurves", "ns-taiwan"], "force": True, "no_chain": True}).encode())["Payload"].read())
        r.log("library: %s" % json.dumps({k: q.get(k) for k in ("built", "failed", "pending", "skipped", "errorMessage")}))
        cur = load(MAP)
        s3.put_object(Bucket=B, Key="data/backups/alias-map-before-16419-%s.json" % time.strftime("%Y%m%dT%H%M%SZ", time.gmtime()), Body=json.dumps(cur).encode(), ContentType="application/json")
        mp = cur.setdefault("map", {})
        was = {t: mp.get(t) for t in list(NEW) + list(LATER)}
        r.log("before: %s" % json.dumps({t: (e or {}).get("target") for t, e in was.items()}))
        for t, (to, name, why) in NEW.items():
            mp[t] = {"kind": "route", "target": to, "name": name, "why": why + " (ops 16419)"}
        for t, s in LATER.items():
            if not mp.get(t):
                mp[t] = {"kind": "route", "target": "official-yields:" + s, "name": "%s government yield, daily close banked by the bond war room" % t.split(":")[1], "why": "daily close kept since Dec 17 2026; serves once 8 days are in (ops 16419)"}
        put(cur)
        t0 = time.time()
        while time.time() - t0 < 720:                              # the directory reads the map again every 10 minutes
            w = warm("TVC:TW02Y")
            ok, msg = W.series(P.PROXY, "TVC:TW02Y")
            if ok and "2005" in msg:
                break
            r.log("waiting: %s | %s" % (msg[:90], w))
            time.sleep(45)
        bad = []
        for t in NEW:
            w = warm(t)
            ok, msg = W.series(P.PROXY, t)
            r.log("%s %s %s | %s" % ("ok   " if ok else "NO   ", t, msg, w))
            if not ok:
                bad.append(t)
        for t in LATER:
            r.log("later %s %s" % (t, W.series(P.PROXY, t)))
        if bad:
            cur = load(MAP)
            for t in bad:
                if was[t]:
                    cur["map"][t] = was[t]
                else:
                    cur["map"].pop(t, None)
            put(cur)
        v = load("data/tradingview.json")
        r.log("vault keys %s" % list(v)[:20])

        def walk(o, path=""):
            if isinstance(o, dict):
                if any(str(x).endswith(("TW02Y", "TW10Y", "IS02Y", "PH02Y", "VN02Y")) for x in o.values() if isinstance(x, str)):
                    r.log("vault %s %s" % (path, json.dumps(o, ensure_ascii=False)[:500]))
                for k, x in o.items():
                    walk(x, path + "/" + str(k))
            elif isinstance(o, list):
                for i, x in enumerate(o):
                    walk(x, path + "/%d" % i)
        walk(v)
        (r.fail if bad else r.ok)("%d of %d rows answer; not: %s" % (len(NEW) - len(bad), len(NEW), bad))


if __name__ == "__main__":
    main()
