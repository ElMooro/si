"""ops 10346 - take AQUISUK:IUMOL back out of the alias map (wired by ops 10345 to IUMO.L by venue code).  Its twin
AQUIS:IUMO.GB has a TradingView close 7.7% away from IUMO.L, so the code match isn't proof enough.  Backs up the map."""
import importlib.util
import json
import pathlib
import sys
import time

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))


def main():
    import boto3
    from ops_report import report
    spec = importlib.util.spec_from_file_location("p7987", ROOT / "aws/ops/STAGED/ops_7987_alias_map_build_warm.py")
    P = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(P)
    s3 = boto3.client("s3")
    with report("ops_10346_drop_iumol_alias") as r:
        cur = json.loads(s3.get_object(Bucket=P.BUCKET, Key=P.MAP_KEY)["Body"].read())
        stamp = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime())
        s3.put_object(Bucket=P.BUCKET, Key="data/backups/alias-map-before-10346-%s.json" % stamp,
                      Body=json.dumps(cur).encode(), ContentType="application/json")
        gone = cur.get("map", {}).pop("AQUISUK:IUMOL", None)
        cur["built_at"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
        s3.put_object(Bucket=P.BUCKET, Key=P.MAP_KEY, Body=json.dumps(cur, indent=1).encode(),
                      ContentType="application/json", CacheControl="no-store")
        r.kv(removed=bool(gone), alias_size=len(cur.get("map", {})))
        r.ok("AQUISUK:IUMOL removed" if gone else "not present")


if __name__ == "__main__":
    main()
