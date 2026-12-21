"""ops 14505 - moves the live scorecard's own daily start from 13:10 to 13:20 UTC, so it reads the best trades list (13:05) of the same day.

The deploy's existing_schedule_guard asks for a schedule change to be its own operation. Touches one schedule, made today by the
same engine's first deploy (justhodl-live-scorecard-daily), and only its time: target, role, state and window are written back as read.
"""
from pathlib import Path
import json
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

NAME, FN = "justhodl-live-scorecard-daily", "justhodl-live-scorecard"
WANT = json.loads((ROOT / "aws/lambdas/justhodl-live-scorecard/config.json").read_text())["eventbridge_scheduler"]

with report("ops_14505_live_scorecard_schedule_time") as r:
    import boto3
    sc = boto3.client("scheduler", region_name="us-east-1")
    b = sc.get_schedule(Name=NAME)
    r.log("before: %s %s %s target %s" % (b["ScheduleExpression"], b.get("ScheduleExpressionTimezone"), b["State"], b["Target"]["Arn"].split(":")[-1]))
    if b["Target"]["Arn"].split(":function:")[-1].split(":")[0] != FN:
        r.fail("the schedule does not start this engine, nothing changed")
        sys.exit(1)
    if b["ScheduleExpression"] != WANT["cron"]:
        keep = {k: b[k] for k in ("GroupName", "ScheduleExpressionTimezone", "State", "Target", "FlexibleTimeWindow", "StartDate", "EndDate", "KmsKeyArn", "ActionAfterCompletion") if b.get(k)}
        sc.update_schedule(Name=NAME, ScheduleExpression=WANT["cron"], Description=WANT["description"], **keep)
    a = sc.get_schedule(Name=NAME)
    r.log("after: %s %s %s target %s" % (a["ScheduleExpression"], a.get("ScheduleExpressionTimezone"), a["State"], a["Target"]["Arn"].split(":")[-1]))
    if a["ScheduleExpression"] != WANT["cron"] or a["State"] != "ENABLED" or a["Target"] != b["Target"]:
        r.fail("the schedule is not as wanted")
        sys.exit(1)
    r.ok("daily at 13:20 UTC, enabled, same target")
