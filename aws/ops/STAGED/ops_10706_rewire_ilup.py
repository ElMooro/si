"""ops 10706 (watchlist task): ECONOMICS:ILUP (Israel unemployed persons) has an old alias entry from ops 10324 that fails
(fetch error, row blank).  Back the alias map up, take that entry out, then wire the reviewed replacement (OECD monthly
unemployed persons for Israel via FRED, LFHUTTTTILM647N; TradingView's 143,800 equals its September figure) through the
ops 10370 writer, which reads it back and drops it if it does not answer."""
import importlib.util as iu
import json
import pathlib
import sys
import time

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))


def main():
    import boto3
    spec = iu.spec_from_file_location("w70", ROOT / "aws/ops/STAGED/ops_10370_wire_econ_matches.py")
    W = iu.module_from_spec(spec)
    spec.loader.exec_module(W)
    spec2 = iu.spec_from_file_location("p7987", ROOT / "aws/ops/STAGED/ops_7987_alias_map_build_warm.py")
    P = iu.module_from_spec(spec2)
    spec2.loader.exec_module(P)
    s3 = boto3.client("s3")
    cur = json.loads(s3.get_object(Bucket=P.BUCKET, Key=P.MAP_KEY)["Body"].read())
    stamp = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime())
    s3.put_object(Bucket=P.BUCKET, Key="data/backups/alias-map-before-10706-%s.json" % stamp, Body=json.dumps(cur).encode(), ContentType="application/json")
    old = (cur.get("map") or {}).pop("ECONOMICS:ILUP", None)
    print("old ILUP entry: %s" % json.dumps(old)[:300])
    s3.put_object(Bucket=P.BUCKET, Key=P.MAP_KEY, Body=json.dumps(cur, indent=1).encode(), ContentType="application/json", CacheControl="no-store")
    sys.argv = [sys.argv[0], "--picks", str(ROOT / "aws/ops/STAGED/ops_10706_ilup_pick.json")]
    W.main()


if __name__ == "__main__":
    main()
