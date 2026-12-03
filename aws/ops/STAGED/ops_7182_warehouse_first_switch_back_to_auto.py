#!/usr/bin/env python3
"""ops 7182 - APPLY, the way back: the switch is set to "auto" (Massive first, the warehouse on a refusal) for every
engine.  One small object is written (nothing is deleted); no function is invoked.  Engines follow within five minutes.

Run this only to undo ops 7181 (or a later widening of it).
"""
from datetime import datetime, timezone
from pathlib import Path
import json
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7182_warehouse_first_switch_back_to_auto"
BUCKET, KEY = "justhodl-dashboard-live", "data/warm/polygon-full/_switch.json"


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")
    with report(NAME) as r:
        now = datetime.now(timezone.utc)
        r.heading("7182 - the switch back to auto, %s (APPLY)" % now.isoformat(timespec="seconds"))
        try:
            r.log("the switch before: %s" % s3.get_object(Bucket=BUCKET, Key=KEY)["Body"].read().decode("utf-8", "replace")[:400])
        except Exception as e:                      # noqa: BLE001
            r.log("no switch object (%s)" % type(e).__name__)
        s3.put_object(Bucket=BUCKET, Key=KEY, Body=json.dumps({"massive": "auto", "set_at": now.isoformat(timespec="seconds"), "set_by": NAME}, indent=1).encode(),
                      ContentType="application/json", CacheControl="no-store")
        back = json.loads(s3.get_object(Bucket=BUCKET, Key=KEY)["Body"].read())
        (r.ok if back.get("massive") == "auto" else r.fail)("the switch as read back: %s" % back.get("massive"))
    return 0 if back.get("massive") == "auto" else 1


if __name__ == "__main__":
    sys.exit(main())
