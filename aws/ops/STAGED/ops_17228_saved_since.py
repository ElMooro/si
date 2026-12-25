"""ops 17228 - READ-ONLY: which saved parameters were changed since Dec 24 17:00 UTC (names and dates only), and whether the old secrets and servers still
stand, so the morning refresh knows if Khalid has saved a new key or run the delete block."""
from datetime import datetime, timezone
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))


def main():
    import boto3
    from ops_report import report
    c = lambda n: boto3.client(n, region_name="us-east-1")  # noqa: E731
    with report("ops_17228_saved_since") as r:
        r.heading("ops 17228 - what was saved or deleted since (read only)")
        since = datetime(2026, 12, 24, 17, 0, tzinfo=timezone.utc)
        for p in c("ssm").get_paginator("describe_parameters").paginate():
            for x in p["Parameters"]:
                if x["LastModifiedDate"] >= since and x["Name"].startswith("/justhodl/") and any(w in x["Name"] for w in ("key", "token", "secret")):
                    r.log("changed %s: %s by %s" % (str(x["LastModifiedDate"])[:16], x["Name"], x.get("LastModifiedUser", "").split(":")[-1]))
        s = [y for p in c("secretsmanager").get_paginator("list_secrets").paginate(IncludePlannedDeletion=True) for y in p["SecretList"]]
        r.log("old saved passwords: %d, waiting for deletion: %d" % (len(s), sum(1 for y in s if y.get("DeletedDate"))))
        r.log("old servers: %s" % [i["State"]["Name"] for x in c("ec2").describe_instances()["Reservations"] for i in x["Instances"]])
        r.ok("read only")


if __name__ == "__main__":
    raise SystemExit(main())
