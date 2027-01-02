"""ops 10715 (watchlist task): declare justhodl-nasdaq-datalink-agent-daily (made in ops 10713) in the bucket's
schedule manifest, so the reconciler keeps it. Backup of the manifest first."""
import json
import pathlib
import sys
import time

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
BUCKET = "justhodl-dashboard-live"
NAME = "justhodl-nasdaq-datalink-agent-daily"


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")
    sch = boto3.client("scheduler", region_name="us-east-1")
    with report("ops_10715_nasdaq_schedule_declare") as r:
        live = sch.get_schedule(Name=NAME)
        t = live["Target"]
        raw = s3.get_object(Bucket=BUCKET, Key="config/schedule-manifest.json")["Body"].read()
        stamp = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime())
        s3.put_object(Bucket="justhodl-ops-private-857687956942", Key="backups/nasdaq-agent-%s/schedule-manifest.json" % stamp, Body=raw)
        m = json.loads(raw)
        entry = {"expr": live["ScheduleExpression"], "group": "default", "kind": "scheduler", "name": NAME, "state": live["State"],
                 "timezone": live.get("ScheduleExpressionTimezone", "UTC"), "targets": [{"arn": t["Arn"], "input": t.get("Input", "{}"), "path": None}]}
        m["schedules"] = [x for x in m.get("schedules") or [] if x.get("name") != NAME] + [entry]
        s3.put_object(Bucket=BUCKET, Key="config/schedule-manifest.json", Body=json.dumps(m, indent=2).encode(), ContentType="application/json")
        r.ok("declared %s (%s, %s)" % (NAME, entry["expr"], entry["state"]))


if __name__ == "__main__":
    main()
