"""ops 18431 - failing-engines task, Jan 1: port cargo moves off the IMF PortWatch map service's busy half hour.
Dec 27-30 every run at 12:40, 12:50 and 13:00 UTC met the service's shared minute quota full (someone else's load, from
the first request), while the same service answered without a single quota refusal at 14:04 UTC all four days (ops 18429).
  justhodl-port-cargo-daily  cron(40 12 * * ? *) -> cron(20 14 * * ? *)
  justhodl-trade-map-daily   cron(10 13 * * ? *) -> cron(40 14 * * ? *)   (it reads port cargo's file, so it follows it;
                                                                          cargo's 780 s limit ends 14:33)
Only the expression changes; every other setting of each schedule is kept and checked after. The schedule manifest in the
bucket (what the reconciler converges on) gets the same two expressions, after a private backup. UNDO: run again with the
two old expressions. Nothing is invoked."""
from pathlib import Path
import json
import sys
from datetime import datetime, timezone

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws/ops"))
BUCKET, MKEY = "justhodl-dashboard-live", "config/schedule-manifest.json"
MOVES = {"justhodl-port-cargo-daily": ("cron(40 12 * * ? *)", "cron(20 14 * * ? *)"),
         "justhodl-trade-map-daily": ("cron(10 13 * * ? *)", "cron(40 14 * * ? *)")}


def main():
    import boto3
    from ops_report import report
    sch = boto3.client("scheduler", region_name="us-east-1")
    s3 = boto3.client("s3", region_name="us-east-1")
    with report("ops_18431_port_cargo_quiet_hour") as r:
        r.heading("ops 18431 - port cargo and trade map to a quieter hour")
        raw = s3.get_object(Bucket=BUCKET, Key=MKEY)["Body"].read()
        man = json.loads(raw)
        s3.put_object(Bucket=BUCKET, Key="backups/schedule-manifest-%s.json" % datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ"),
                      Body=raw, ContentType="application/json")
        r.log("manifest backup kept privately under backups/ (%d bytes)" % len(raw))
        bad = []
        for name, (old, new) in MOVES.items():
            g = sch.get_schedule(Name=name)
            r.log("%s before %s %s" % (name, g["ScheduleExpression"], g["State"]))
            if g["ScheduleExpression"] not in (old, new):
                r.fail("%s: unexpected expression, left alone" % name)
                bad.append(name)
                continue
            keep = {k: g[k] for k in ("Name", "GroupName", "ScheduleExpressionTimezone", "StartDate", "EndDate", "Description", "State",
                                      "KmsKeyArn", "Target", "FlexibleTimeWindow", "ActionAfterCompletion") if g.get(k) is not None}
            if g["ScheduleExpression"] != new:
                sch.update_schedule(ScheduleExpression=new, **keep)
            n = sch.get_schedule(Name=name)
            same = all(n.get(k) == g.get(k) for k in keep)
            r.log("%s after %s %s, the rest unchanged: %s" % (name, n["ScheduleExpression"], n["State"], same))
            if n["ScheduleExpression"] != new or not same:
                bad.append(name)
        hit = 0
        for e in man.get("schedules", []):
            if e.get("kind") == "scheduler" and e.get("name") in MOVES:
                e["expr"] = MOVES[e["name"]][1]
                hit += 1
        s3.put_object(Bucket=BUCKET, Key=MKEY, Body=json.dumps(man, indent=1).encode(), ContentType="application/json", CacheControl="no-store")
        back = json.loads(s3.get_object(Bucket=BUCKET, Key=MKEY)["Body"].read())
        seen = {e["name"]: e["expr"] for e in back.get("schedules", []) if e.get("kind") == "scheduler" and e.get("name") in MOVES}
        r.kv(manifest_entries=hit, manifest_after=json.dumps(seen))
        if bad or hit != 2 or any(seen.get(k) != v[1] for k, v in MOVES.items()):
            r.fail("not all in place: %s" % bad)
            sys.exit(1)
        r.ok("both schedules and the manifest moved")


if __name__ == "__main__":
    main()
