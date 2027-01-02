"""ops 10362 - keep the today-only watchlist rows (ops 10361, free_lanes 2.7 "accum") topped up once a day.  Yahoo
gives only today's value for these index codes, so each row's line grows only on days the row is read.  This creates
EventBridge Scheduler schedules justhodl-symdir-accum-warm-<n> (daily, 22:40 UTC onward, once a day each: cadence rule)
that call justhodl-symdir in its existing fmp-warm mode with the row ids, and lists them in the repo and bucket schedule
manifests.  Role and group copied from an existing daily schedule.  Undo: delete the schedules."""
import json
import pathlib
import sys
import time

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
FN_ARN = "arn:aws:lambda:us-east-1:857687956942:function:justhodl-symdir"


def main():
    import boto3
    import importlib.util as iu
    from ops_report import report
    s = iu.spec_from_file_location("p", ROOT / "aws/ops/STAGED/ops_7987_alias_map_build_warm.py")
    P = iu.module_from_spec(s)
    s.loader.exec_module(P)
    w = P.unpack(ROOT / "aws/ops/reports/latest/ops_10361_wire_real_name_matches.md", "w61")
    ids = sorted(t for t, e in w["new"].items() if e.get("accum") and (w["res"].get(t) or {}).get("chart"))
    sch = boto3.client("scheduler", region_name="us-east-1")
    s3 = boto3.client("s3")
    with report("ops_10362_accum_daily_warm") as r:
        ref = sch.get_schedule(Name="justhodl-beta-leaders-daily")
        role = ref["Target"]["RoleArn"]
        chunks, cur = [], []
        for i in ids:
            trial = cur + [i]
            if len(json.dumps({"mode": "fmp-warm", "ids": trial, "nocache": True, "budget_s": 600})) > 7000 or len(trial) > 300:
                chunks.append(cur)
                cur = [i]
            else:
                cur = trial
        if cur:
            chunks.append(cur)
        r.kv(accum_rows=len(ids), schedules=len(chunks))
        made = []
        for n, ch in enumerate(chunks, 1):
            name = "justhodl-symdir-accum-warm-%d" % n
            expr = "cron(%d 22 * * ? *)" % (40 + 4 * (n - 1))
            inp = json.dumps({"mode": "fmp-warm", "ids": ch, "nocache": True, "budget_s": 600})
            args = dict(Name=name, GroupName="default", ScheduleExpression=expr, ScheduleExpressionTimezone="UTC", State="ENABLED",
                        FlexibleTimeWindow={"Mode": "OFF"}, Description="Daily top-up of today-only watchlist rows (ops 10362)",
                        Target={"Arn": FN_ARN, "RoleArn": role, "Input": inp, "RetryPolicy": {"MaximumRetryAttempts": 0}})
            try:
                sch.create_schedule(**args)
                r.log("created %s %s (%d ids)" % (name, expr, len(ch)))
            except sch.exceptions.ConflictException:
                sch.update_schedule(**args)
                r.log("updated %s %s (%d ids)" % (name, expr, len(ch)))
            made.append({"expr": expr, "group": "default", "kind": "scheduler", "name": name, "state": "ENABLED", "timezone": "UTC",
                         "targets": [{"arn": FN_ARN, "input": inp, "path": None}]})
        raw = s3.get_object(Bucket=P.BUCKET, Key="config/schedule-manifest.json")["Body"].read()
        m = json.loads(raw)
        stamp = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime())
        s3.put_object(Bucket="justhodl-ops-private-857687956942", Key="backups/accum-warm-%s/schedule-manifest.json" % stamp, Body=raw)
        key = "schedules" if "schedules" in m else "rules"
        have = {x.get("name") for x in m.get(key) or []}
        m.setdefault(key, []).extend(x for x in made if x["name"] not in have)
        s3.put_object(Bucket=P.BUCKET, Key="config/schedule-manifest.json", Body=json.dumps(m, indent=2).encode(), ContentType="application/json")
        r.kv(bucket_manifest_key=key, added=len([x for x in made if x["name"] not in have]))
        r.log("repo manifest entries (commit by hand): %s" % json.dumps([{k: v for k, v in x.items() if k != "targets"} for x in made]))
        r.ok("%d schedules keep %d today-only rows topped up daily" % (len(made), len(ids)))


if __name__ == "__main__":
    main()
