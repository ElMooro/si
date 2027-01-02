"""ops 9972 - read-only: did today's scheduled ecb-derived run (15:30 UTC, first on 2.1) publish, and did
port-cargo's 12:40 UTC run publish."""
from pathlib import Path
import json
import sys
import time
from datetime import datetime, timedelta, timezone

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
B = "justhodl-dashboard-live"


def main():
    import boto3
    from ops_report import report
    lam = boto3.client("lambda", region_name="us-east-1")
    s3 = boto3.client("s3", region_name="us-east-1")
    logs = boto3.client("logs", region_name="us-east-1")
    start = int((datetime.now(timezone.utc) - timedelta(hours=8)).timestamp() * 1000)
    with report("ops_9972_ecb_derived_scheduled_check") as r:
        r.heading("ops 9972 - ecb-derived 2.1 scheduled run + port-cargo")
        for fn, key in (("justhodl-ecb-derived", "data/ecb-derived.json"), ("justhodl-port-cargo", "data/port-cargo.json")):
            r.section(fn)
            c = lam.get_function_configuration(FunctionName=fn)
            r.log("timeout %s last modified %s" % (c.get("Timeout"), c.get("LastModified")))
            h = s3.head_object(Bucket=B, Key=key)
            r.log("%s written %s size %d" % (key, h["LastModified"], h["ContentLength"]))
            if fn == "justhodl-ecb-derived":
                d = json.loads(s3.get_object(Bucket=B, Key=key)["Body"].read())
                r.log("generated_at %s duration_s %s n_flashing %s indicators %d headline %s" % (
                    d.get("generated_at"), d.get("duration_s"), d.get("n_flashing"), len(d.get("indicators") or {}), str(d.get("headline"))[:160]))
            try:
                o = logs.filter_log_events(logGroupName="/aws/lambda/" + fn, startTime=start,
                                           filterPattern='?REPORT ?err ?ERROR ?flashing ?budget ?CaptureError ?throttle', limit=80)
                for e in o.get("events", [])[-40:]:
                    r.log(time.strftime("%m-%d %H:%M:%S", time.gmtime(e["timestamp"] / 1000)) + " " + e["message"][:220].strip())
            except Exception as exc:  # noqa: BLE001
                r.warn("logs: %s" % str(exc)[:150])


if __name__ == "__main__":
    main()
