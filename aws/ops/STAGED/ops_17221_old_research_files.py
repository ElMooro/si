"""ops 17221 - the old research files of the live bucket go to S3 Intelligent-Tiering (Khalid, 2026-12-24 16:00 UTC: "Do all three"; choice 3 as put to him:
about $4 once, then $5 to $8 a month less, nothing deleted).  One lifecycle rule per folder: files of 128 KB or more, 60 days after they were written.  Same address,
same millisecond reading, no fee for reading; a file nobody reads for 30 days costs about half, for 90 days about a sixth, and one that is read moves back by itself.
The cost is worked out first from S3's own inventory summary logic (count of files x $0.01 per 1,000) and the script stops above $6.
Every existing rule stays exactly as it is.  Undo: --undo puts the saved rules back (files already moved stay readable in place)."""
from datetime import datetime, timezone
from pathlib import Path
import concurrent.futures as cf
import json
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
LIVE, PRIVATE, KEY = "justhodl-dashboard-live", "justhodl-ops-private-857687956942", "backups/lifecycle/before-ops-17221.json"
FOLDERS = ["audit-private/20260909-originals/", "data/archive/", "data/holdings-research/", "data/option-flow-research/", "data/bond-vol-research/", "data/risk-gate-research/", "data/vintage-research/",
           "data/crisis-research/", "data/etf-research/", "data/fifx-vol-research/", "data/crypto-sentiment-research/", "data/crypto-stablecoin-research/", "data/capital-research/",
           "data/bloomberg-archive/", "data/flow-desk-research/", "history/archive/", "data/holdings-overlap/"]
DAYS, SMALL, MOST_USD = 60, 128 * 1024 - 1, 6.0


def rule(folder):
    return {"ID": "old-research-tiering-" + folder.strip("/").replace("/", "-"), "Status": "Enabled", "Filter": {"And": {"Prefix": folder, "ObjectSizeGreaterThan": SMALL}},
            "Transitions": [{"Days": DAYS, "StorageClass": "INTELLIGENT_TIERING"}]}


def same(a, b):
    return json.dumps(a, sort_keys=True, default=str) == json.dumps(b, sort_keys=True, default=str)


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1", config=Config(retries={"max_attempts": 8, "mode": "adaptive"}, max_pool_connections=24))
    with report("ops_17221_old_research_files") as r:
        r.heading("ops 17221 - old research files to cheaper storage")
        now = s3.get_bucket_lifecycle_configuration(Bucket=LIVE)
        rules, keep = now["Rules"], {k: v for k, v in now.items() if k == "TransitionDefaultMinimumObjectSize"}
        if "--undo" in sys.argv:
            old = json.loads(s3.get_object(Bucket=PRIVATE, Key=KEY)["Body"].read())
            mine = {rule(f)["ID"] for f in FOLDERS}
            s3.put_bucket_lifecycle_configuration(Bucket=LIVE, LifecycleConfiguration={"Rules": [x for x in rules if x["ID"] not in mine]}, **old.get("keep", {}))
            r.ok("our rules are off, the others untouched")
            return 0
        cut = datetime.now(timezone.utc)

        def count(folder):
            n = size = 0
            for p in s3.get_paginator("list_objects_v2").paginate(Bucket=LIVE, Prefix=folder):
                for o in p.get("Contents", []):
                    if o["Size"] > SMALL and (cut - o["LastModified"]).days >= DAYS and o.get("StorageClass", "STANDARD") == "STANDARD":
                        n, size = n + 1, size + o["Size"]
            return folder, n, size
        with cf.ThreadPoolExecutor(12) as ex:
            got = list(ex.map(count, FOLDERS))
        files, gb = sum(x[1] for x in got), sum(x[2] for x in got) / 1e9
        usd = files / 1e5
        after30, after90 = gb * (0.023 - 0.0125) - files / 1e3 * 0.0025, gb * (0.023 - 0.004) - files / 1e3 * 0.0025
        r.log("to move: %s files, %.0f GB; $%.2f once; saves about $%.2f a month after 30 days and up to $%.2f after 90" % (format(files, ","), gb, usd, after30, after90))
        if usd > MOST_USD or after90 < usd / 6:
            r.fail("dearer than he was told, so nothing was changed")
            return 1
        ids = {x["ID"] for x in rules}
        new = [rule(f) for f in FOLDERS if rule(f)["ID"] not in ids]
        if new:
            s3.put_object(Bucket=PRIVATE, Key=KEY, Body=json.dumps({"rules": rules, "keep": keep}, default=str).encode(), ServerSideEncryption="AES256")
            s3.put_bucket_lifecycle_configuration(Bucket=LIVE, LifecycleConfiguration={"Rules": rules + new}, **keep)
        back = s3.get_bucket_lifecycle_configuration(Bucket=LIVE)["Rules"]
        by = {x["ID"]: x for x in back}
        lost = [x["ID"] for x in rules if not same(by.get(x["ID"]), x)]
        there = sum(rule(f)["ID"] in by for f in FOLDERS)
        r.log("rules before %d, now %d; ours %d of %d; older rules changed or missing: %s" % (len(rules), len(back), there, len(FOLDERS), lost or "none"))
        if lost or there != len(FOLDERS):
            s3.put_bucket_lifecycle_configuration(Bucket=LIVE, LifecycleConfiguration={"Rules": rules}, **keep)
            r.fail("put back as it was")
            return 1
        r.ok("AWS moves the files over the next day or two; nothing is deleted")


if __name__ == "__main__":
    raise SystemExit(main())
