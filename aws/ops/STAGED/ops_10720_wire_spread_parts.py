"""ops 10720 (watchlist task): wire the parts of blank spreads that ops 10719 proved equal to TradingView (picks file
ops_10720_picks.json) with the ops 10370 writer (backup, write, read back, drop what does not chart). Then add two routes to the
bond war room's new Iceland and Romania 2-year banks (bond-warroom 1.5.1); they serve once 8 days are banked, so they are not
read back here."""
import importlib.util as iu
import json
import pathlib
import sys
import time

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
YIELDS = {"TVC:IS02Y": "is-2y-tv", "TVC:RO02Y": "ro-2y-tv"}


def main():
    spec = iu.spec_from_file_location("w70", ROOT / "aws/ops/STAGED/ops_10370_wire_econ_matches.py")
    W = iu.module_from_spec(spec)
    spec.loader.exec_module(W)
    sys.argv = [sys.argv[0], "--picks", "aws/ops/STAGED/ops_10720_picks.json"]
    W.main()
    import boto3
    from ops_report import report
    s3 = boto3.client("s3")
    key = "data/warm/free-lanes/alias-map.json"
    with report("ops_10720_yield_routes") as r:
        cur = json.loads(s3.get_object(Bucket="justhodl-dashboard-live", Key=key)["Body"].read())
        mp = cur.setdefault("map", {})
        add = {t: {"kind": "route", "target": "official-yields:" + s, "name": "%s government yield, daily close banked by the bond war room" % t.split(":")[1],
                   "why": "TradingView scanner close banked daily by justhodl-bond-warroom 1.5.1 from Dec 23; serves once 8 days are banked (ops 10720)"}
               for t, s in YIELDS.items() if t not in mp}
        mp.update(add)
        cur["built_at"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
        s3.put_object(Bucket="justhodl-dashboard-live", Key=key, Body=json.dumps(cur, indent=1).encode(), ContentType="application/json", CacheControl="no-store")
        r.kv(yield_routes_added=len(add))
        r.ok("routes: %s" % sorted(add))


if __name__ == "__main__":
    main()
