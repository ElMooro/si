"""ops 10712 (watchlist task, read only): how many of the 651 still-blank economic rows the system's cached Trading Economics
feed (data/te-feed.json, last swept before the key stopped working) holds, and how recent those values are."""
import json
import pathlib
import sys

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))


def main():
    import boto3
    from ops_report import report
    ids = json.loads((ROOT / "aws/ops/STAGED/ops_10712_ids.json").read_text())
    with report("ops_10712_te_cache_count") as r:
        doc = json.loads(boto3.client("s3").get_object(Bucket="justhodl-dashboard-live", Key="data/te-feed.json")["Body"].read())
        p = doc.get("prices") or {}
        have = [i for i in ids if i.split(":")[1] in p]
        fresh = [i for i in have if str(p[i.split(":")[1]].get("asof")) >= "2026-06"]
        r.kv(blank=len(ids), in_te_cache=len(have), value_since_june=len(fresh))
        r.log("not in the cache, e.g.: %s" % [i.split(":")[1] for i in ids if i not in have][:60])
        r.ok("%d of %d" % (len(have), len(ids)))


if __name__ == "__main__":
    main()
