#!/usr/bin/env python3
"""ops 19840 - Singapore's composite leading index into the national statistics bank (Khalid, Dec 31 18:04 UTC: "Do the same for Leading
indicators"): runs justhodl-national-stats for that one office and shows what came. Writes only what the engine itself writes."""
from pathlib import Path
import gzip
import json
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws/ops"))


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    s3, lam = boto3.client("s3", region_name="us-east-1"), boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=880, retries={"max_attempts": 0}))

    def bank():
        b = s3.get_object(Bucket="justhodl-dashboard-live", Key="data/warm/natstats/ns-singapore/series.json.gz")["Body"].read()
        return [x for x in json.loads(gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b)["series"] if x["id"].startswith("CLI.")]
    with report("ops_19840_singapore_leading_index") as r:
        got = bank()
        if not got:
            a = lam.invoke(FunctionName="justhodl-national-stats", Payload=json.dumps({"only": ["ns-singapore"], "force": True}).encode())
            r.log("answer %s %s" % (a["StatusCode"], a["Payload"].read()[:600]))
            for _ in range(6):
                got = bank()
                if got:
                    break
                time.sleep(10)
        for x in got:
            r.log("%s %s: %d readings, %s to %s" % (x["id"], x["name"], len(x["obs"]), x["obs"][0], x["obs"][-1]))
        if not got:
            for p in json.loads(s3.get_object(Bucket="justhodl-dashboard-live", Key="data/national-stats.json")["Body"].read())["publishers"]:
                if p["slug"] == "ns-singapore":
                    r.log("read %s, errors %s" % (p.get("read_at"), json.dumps(p.get("errors"))))
            r.fail("no leading index in the bank")
            sys.exit(1)
        r.ok("Singapore's leading index is in the bank")


if __name__ == "__main__":
    main()
