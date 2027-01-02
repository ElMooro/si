"""ops 18625 - runs the index movers engine once more on the stored index levels (its 04:22 UTC run on Jan 1 met FMP's refusal and wrote an empty document) and compares
sizes with the last good one. The engine writes its own three documents; nothing else changes."""
from datetime import datetime, timezone
from pathlib import Path
import json
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws/ops"))
B, K = "justhodl-dashboard-live", "data/index-movers.json"


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=300, retries={"max_attempts": 1}))
    s3 = boto3.client("s3", region_name="us-east-1")
    with report("ops_18625_index_movers_again") as r:
        r.heading("ops 18625 - index movers again")
        r.log("engine updated %s" % lam.get_function_configuration(FunctionName="justhodl-index-movers")["LastModified"][:16])
        old = [x for x in s3.list_object_versions(Bucket=B, Prefix=K)["Versions"] if x["Key"] == K and x["LastModified"] < datetime(2027, 1, 1, tzinfo=timezone.utc)]
        x = lam.invoke(FunctionName="justhodl-index-movers", Payload=b"{}")
        r.log("answer %s %s" % (x.get("FunctionError"), x["Payload"].read()[:300].decode("utf-8", "replace")))
        raw = s3.get_object(Bucket=B, Key=K)["Body"].read()
        d = json.loads(raw)
        h = json.loads(s3.get_object(Bucket=B, Key="data/index-movers/history.json")["Body"].read())["days"]
        good = [i["id"] for i in d["indexes"] if i.get("periods")]
        r.log("document %d bytes (last good %s), as of %s, indexes with figures %s, history %d days, last line %s" % (len(raw), old[0]["Size"] if old else None, d["as_of"], good, len(h), sorted(h[-1])))
        (r.ok if len(good) == 3 else r.fail)("three indexes" if len(good) == 3 else "indexes missing")
        return 0 if len(good) == 3 else 1


if __name__ == "__main__":
    raise SystemExit(main())
