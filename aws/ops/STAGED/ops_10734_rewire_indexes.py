"""ops 10734 (watchlist task, web search round): the ten Euronext / OMX index rows from their publishers' own daily history
(free-lanes 2.14.3). Five of them stood on Yahoo's day-by-day value (a few days of history, ops 10361); those five entries are taken
off the alias map first (backup kept), then the ops 10370 writer writes all ten, reads each back and drops what does not answer.
A dropped row that had a Yahoo entry gets that entry back."""
import importlib.util as iu
import json
import pathlib
import sys
import time

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
B, KEY = "justhodl-dashboard-live", "data/warm/free-lanes/alias-map.json"
OLD = ["EURONEXT:ALASI", "EURONEXT:BNEW", "OMXBALTIC:B50PI", "OMXBALTIC:B55GI", "OMXBALTIC:OMXB10"]


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3")
    cur = json.loads(s3.get_object(Bucket=B, Key=KEY)["Body"].read())
    stamp = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime())
    s3.put_object(Bucket=B, Key="data/backups/alias-map-before-10734-%s.json" % stamp, Body=json.dumps(cur).encode(), ContentType="application/json")
    kept = {t: cur["map"].pop(t) for t in OLD if t in cur["map"]}
    s3.put_object(Bucket=B, Key=KEY, Body=json.dumps(cur, indent=1).encode(), ContentType="application/json", CacheControl="no-store")
    spec = iu.spec_from_file_location("w70", ROOT / "aws/ops/STAGED/ops_10370_wire_econ_matches.py")
    W = iu.module_from_spec(spec)
    spec.loader.exec_module(W)
    sys.argv = [sys.argv[0], "--picks", str(ROOT / "aws/ops/STAGED/ops_10731_picks.json")]
    W.main()
    with report("ops_10734_rewire_indexes") as r:
        cur = json.loads(s3.get_object(Bucket=B, Key=KEY)["Body"].read())
        back = {t: e for t, e in kept.items() if t not in cur["map"]}
        cur["map"].update(back)
        if back:
            s3.put_object(Bucket=B, Key=KEY, Body=json.dumps(cur, indent=1).encode(), ContentType="application/json", CacheControl="no-store")
        r.kv(yahoo_entries_taken_off=len(kept), yahoo_entries_restored=len(back))
        r.ok("restored %s" % sorted(back))


if __name__ == "__main__":
    main()
