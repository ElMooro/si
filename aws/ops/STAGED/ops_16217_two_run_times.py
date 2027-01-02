"""Two run times moved, no extra run and no new cost (page audit, Khalid, 2026-12-23 17:39 UTC).

1. credit-stress-sched: 20:00 -> 22:10 UTC on weekdays. The credit packet counts as current until the next collection time
   (20:00 or 22:10); with the single run at 20:00 it was current for 2 hours 15 a day, so the engines that run overnight and in
   the morning always read it as expired. After a 22:10 run it stays current until 20:05 the next weekday.
2. justhodl-tape-reader: fan-out tick daily-eve (22:00) -> daily-06utc. The whole-market file of a session arrives about 02:30
   UTC the next morning, so the 22:00 run was always one session behind.
Undo: the schedule and the bucket's fan-out list as they were are saved under backups/run-times-<stamp>/ in the private bucket."""
from pathlib import Path
import json
import sys
from datetime import datetime, timezone

import boto3

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

BUCKET, PRIV = "justhodl-dashboard-live", "justhodl-ops-private-857687956942"
NAME, OLD, NEW = "credit-stress-sched", "cron(0 20 ? * MON-FRI *)", "cron(10 22 ? * MON-FRI *)"
FN, FROM, TO, FAN = "justhodl-tape-reader", "daily-eve", "daily-06utc", "config/fanout-manifest.json"
KEEP = ("ScheduleExpressionTimezone", "FlexibleTimeWindow", "Target", "State", "Description", "StartDate", "EndDate", "KmsKeyArn", "ActionAfterCompletion")

with report("ops_16217_two_run_times") as r:
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    s3, sch = boto3.client("s3", region_name="us-east-1"), boto3.client("scheduler", region_name="us-east-1")
    cur = sch.get_schedule(Name=NAME, GroupName="default")
    cur.pop("ResponseMetadata", None)
    if cur["ScheduleExpression"] == NEW:
        r.ok("%s already runs at 22:10" % NAME)
    elif cur["ScheduleExpression"] != OLD:
        r.fail("%s is %s, not the expected 20:00: left alone" % (NAME, cur["ScheduleExpression"]))
    else:
        s3.put_object(Bucket=PRIV, Key="backups/run-times-%s/%s.json" % (stamp, NAME), Body=json.dumps(cur, default=str).encode())
        sch.update_schedule(Name=NAME, GroupName="default", ScheduleExpression=NEW, **{k: cur[k] for k in KEEP if cur.get(k) is not None})
        back = sch.get_schedule(Name=NAME, GroupName="default")
        same = all(back.get(k) == cur.get(k) for k in KEEP)
        (r.ok if back["ScheduleExpression"] == NEW and same else r.fail)("%s: %s -> %s, target and state unchanged: %s, %s" % (
            NAME, OLD, back["ScheduleExpression"], same, back.get("State")))
    raw = s3.get_object(Bucket=BUCKET, Key=FAN)["Body"].read()
    m = json.loads(raw)
    t = m["ticks"]
    if FN in t[TO] and FN not in t[FROM]:
        r.ok("%s is already on %s" % (FN, TO))
    elif FN not in t[FROM]:
        r.fail("%s is not on %s in the bucket's list: left alone" % (FN, FROM))
    else:
        s3.put_object(Bucket=PRIV, Key="backups/run-times-%s/fanout-manifest.json" % stamp, Body=raw)
        t[FROM] = [x for x in t[FROM] if x != FN]
        t[TO] = sorted(set(t[TO] + [FN]))
        m["assignment"][FN] = {"fired_hours": [6], "per_day": 1.0, "ticks": [TO]}
        s3.put_object(Bucket=BUCKET, Key=FAN, Body=json.dumps(m, indent=1).encode(), ContentType="application/json")
        b = json.loads(s3.get_object(Bucket=BUCKET, Key=FAN)["Body"].read())["ticks"]
        (r.ok if FN in b[TO] and FN not in b[FROM] else r.fail)("%s: %s -> %s; the two lists now hold %d and %d engines" % (FN, FROM, TO, len(b[FROM]), len(b[TO])))
    key = "config/schedule-manifest.json"
    raw = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
    m = json.loads(raw)
    rows = [x for x in m.get("schedules", []) if x.get("name") == NAME]
    if len(rows) == 1 and rows[0].get("expr") == OLD:
        s3.put_object(Bucket=PRIV, Key="backups/run-times-%s/schedule-manifest.json" % stamp, Body=raw)
        rows[0]["expr"] = NEW
        s3.put_object(Bucket=BUCKET, Key=key, Body=json.dumps(m, indent=2).encode(), ContentType="application/json")
        r.ok("the bucket's list of schedules says 22:10 too")
    else:
        r.log("the bucket's list of schedules was left as it is: %s" % [x.get("expr") for x in rows])
