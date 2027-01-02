"""ops 18626 - the FMP bulk copy's schedule in AWS becomes the one in its config.json (Monday, Wednesday, Friday 23:13 UTC instead of every day). Everything else of the schedule
stays as it is; the engine's source isn't touched."""
from pathlib import Path
import json
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws/ops"))


def main():
    import boto3
    from ops_report import report
    sch = boto3.client("scheduler", region_name="us-east-1")
    want = json.loads((ROOT / "aws/lambdas/justhodl-fmp-bank/config.json").read_text())["eventbridge_scheduler"]
    with report("ops_18626_fmp_bank_days") as r:
        r.heading("ops 18626 - FMP bulk copy's days")
        g = sch.get_schedule(Name=want["schedule_name"])
        r.log("before %s %s" % (g["ScheduleExpression"], g["State"]))
        keep = {k: g[k] for k in ("Name", "GroupName", "ScheduleExpressionTimezone", "StartDate", "EndDate", "Description", "State", "KmsKeyArn", "Target", "FlexibleTimeWindow", "ActionAfterCompletion") if g.get(k) is not None}
        sch.update_schedule(ScheduleExpression=want["cron"], **keep)
        n = sch.get_schedule(Name=want["schedule_name"])
        same = all(n.get(k) == g.get(k) for k in keep)
        r.log("after %s %s, the rest unchanged: %s" % (n["ScheduleExpression"], n["State"], same))
        ok = n["ScheduleExpression"] == want["cron"] and same
        (r.ok if ok else r.fail)("set" if ok else "not set")
        return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
