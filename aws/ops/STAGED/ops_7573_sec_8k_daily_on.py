#!/usr/bin/env python3
"""ops 7573 - turn the daily run of justhodl-sec-8k back on, then run it once and check data/8k-filings.json.

Khalid, 2026-12-12: "On my favorites: Improve what needs to be improved ...". ops 7571 found the 8-K engine's only
schedule, EventBridge rule justhodl-sec-8k-30min (already retimed to once a day, cron(10 6 * * ? *)), switched off,
so data/8k-filings.json is refreshed only by hand (last by ops 7437 on Dec 11) and justhodl-sec-8k-enrich re-reads a
stale file every day. Enabling it keeps the rule at once a day (his at-most-once-a-day rule). config/
schedule-manifest.json is changed to ENABLED in the same commit so the reconciler agrees.
Undo: events.disable_rule(Name="justhodl-sec-8k-30min").
"""
from pathlib import Path
from datetime import datetime, timezone
import json
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7573_sec_8k_daily_on"
RULE = "justhodl-sec-8k-30min"


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    ev = boto3.client("events", region_name="us-east-1")
    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=330, retries={"max_attempts": 0}))
    s3 = boto3.client("s3", region_name="us-east-1")
    with report(NAME) as r:
        r.heading("ops 7573 - 8-K engine daily run back on")
        d = ev.describe_rule(Name=RULE)
        r.log("before: %s %s" % (d.get("ScheduleExpression"), d.get("State")))
        tg = ev.list_targets_by_rule(Rule=RULE)["Targets"]
        r.log("targets: %s" % [t["Arn"].split(":")[-1] for t in tg])
        if d.get("ScheduleExpression") != "cron(10 6 * * ? *)" or not any(t["Arn"].endswith(":justhodl-sec-8k") for t in tg):
            r.fail("rule is not the once-a-day 8-K rule; nothing changed")
            return
        if d.get("State") != "ENABLED":
            ev.enable_rule(Name=RULE)
        r.ok("after: %s" % ev.describe_rule(Name=RULE).get("State"))
        res = lam.invoke(FunctionName="justhodl-sec-8k", InvocationType="RequestResponse", Payload=b"{}")
        body = res["Payload"].read().decode()[:600]
        r.log("run: status %s error %s body %s" % (res["StatusCode"], res.get("FunctionError"), body))
        doc = json.loads(s3.get_object(Bucket="justhodl-dashboard-live", Key="data/8k-filings.json")["Body"].read())
        head = s3.head_object(Bucket="justhodl-dashboard-live", Key="data/8k-filings.json")
        n = len(doc.get("filings") or doc.get("items") or [])
        r.kv(filings=n, written=head["LastModified"].isoformat(), generated=str(doc.get("generated_at") or doc.get("updated_at")))
        age_h = (datetime.now(timezone.utc) - head["LastModified"]).total_seconds() / 3600
        (r.ok if age_h < 1 and n else r.fail)("8-K file %.2f h old, %d filings" % (age_h, n))


if __name__ == "__main__":
    main()
