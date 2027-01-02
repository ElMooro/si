"""Read only: did justhodl-chokepoint run after the census fix (Dec 30 16:50 UTC)? Its last log time and its document's write time."""
from pathlib import Path
import sys
from datetime import datetime, timezone

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

with report("ops_15146_chokepoint_after") as r:
    import boto3
    logs = boto3.client("logs", region_name="us-east-1")
    s3 = boto3.client("s3", region_name="us-east-1")
    s = logs.describe_log_streams(logGroupName="/aws/lambda/justhodl-chokepoint", orderBy="LastEventTime", descending=True, limit=1)["logStreams"]
    t = datetime.fromtimestamp(s[0]["lastEventTimestamp"] / 1000, tz=timezone.utc) if s else None
    r.log("chokepoint last run %s" % (t.isoformat()[:16] if t else None))
    for k in ("data/chokepoint.json", "chokepoint.json", "data/chokepoint/latest.json"):
        try:
            h = s3.head_object(Bucket="justhodl-dashboard-live", Key=k)
            r.log("%s written %s" % (k, h["LastModified"].isoformat()[:16]))
        except Exception:  # noqa: BLE001
            pass
    ok = bool(t) and t >= datetime(2026, 12, 30, 16, 50, tzinfo=timezone.utc)
    (r.ok if ok else r.fail)("chokepoint after the census fix: %s" % ok)
# rerun 15:32
