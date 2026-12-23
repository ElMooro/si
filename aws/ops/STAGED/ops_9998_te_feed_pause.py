"""ops 9998 - pause the Trading Economics feed (justhodl-te-feed), on Khalid's Dec 23 19:29 UTC "Yes, pause it".
Its key has been refused since July, so no run adds anything. This op:
  * finds every trigger of the function (EventBridge rules, EventBridge Scheduler schedules, the S3 fan-out list),
  * disables each one it owns alone (a rule whose only target is te-feed, a schedule aimed at it, or adds it to the
    fan-out list's "disabled"), never deleting a rule, schedule, function or file,
  * keeps data/te-feed.json as it stands (the backup that four engines read),
  * gives data/te-feed.json a one-year limit in the freshness monitor's manifest so the paused feed is not flagged,
  * prints how to switch each one back on.
Backups of the two manifests are kept privately under backups/. No keys are printed."""
from pathlib import Path
import json
import sys
from datetime import datetime, timezone

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "aws" / "ops"), str(ROOT / "aws" / "shared")]
FN = "justhodl-te-feed"
BUCKET = "justhodl-dashboard-live"
FRESH = "data/_freshness-manifest.json"
FANOUT = "config/fanout-manifest.json"
LIMIT_H = 8760.0


def main():
    import boto3
    from ops_report import report
    lam = boto3.client("lambda", region_name="us-east-1")
    ev = boto3.client("events", region_name="us-east-1")
    sch = boto3.client("scheduler", region_name="us-east-1")
    s3 = boto3.client("s3", region_name="us-east-1")
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    undo = []
    with report("ops_9998_te_feed_pause") as r:
        r.heading("ops 9998 - pause the Trading Economics feed")
        arn = lam.get_function_configuration(FunctionName=FN)["FunctionArn"]
        h0 = s3.head_object(Bucket=BUCKET, Key="data/te-feed.json")
        r.kv(te_file_written=h0["LastModified"].isoformat(), te_file_bytes=h0["ContentLength"])
        triggers = 0
        r.section("EventBridge rules")
        names = []
        token = None
        while True:
            kw = {"TargetArn": arn}
            if token:
                kw["NextToken"] = token
            out = ev.list_rule_names_by_target(**kw)
            names += out.get("RuleNames") or []
            token = out.get("NextToken")
            if not token:
                break
        for name in names:
            rule = ev.describe_rule(Name=name)
            targets = ev.list_targets_by_rule(Rule=name).get("Targets") or []
            triggers += 1
            r.kv(rule=name, state=rule.get("State"), expr=rule.get("ScheduleExpression"), targets=len(targets))
            if len(targets) == 1 and rule.get("State") == "ENABLED":
                ev.disable_rule(Name=name)
                undo.append("aws events enable-rule --name %s" % name)
                r.ok("rule %s disabled (kept, not deleted)" % name)
            elif len(targets) > 1:
                r.warn("rule %s also starts %d other targets; left as it is" % (name, len(targets) - 1))
        r.section("EventBridge Scheduler")
        token = None
        while True:
            kw = {"MaxResults": 100}
            if token:
                kw["NextToken"] = token
            out = sch.list_schedules(**kw)
            for s in out.get("Schedules") or []:
                if (s.get("Target") or {}).get("Arn", "").split(":")[-1] != FN and FN not in (s.get("Name") or ""):
                    continue
                full = sch.get_schedule(Name=s["Name"], GroupName=s.get("GroupName") or "default")
                if (full.get("Target") or {}).get("Arn", "").split(":")[-1] != FN:
                    continue
                triggers += 1
                r.kv(schedule=s["Name"], group=full.get("GroupName"), state=full.get("State"), expr=full.get("ScheduleExpression"))
                if full.get("State") == "ENABLED":
                    keep = {k: full[k] for k in ("Name", "GroupName", "ScheduleExpression", "Target", "FlexibleTimeWindow",
                                                 "ScheduleExpressionTimezone", "Description", "StartDate", "EndDate", "KmsKeyArn",
                                                 "ActionAfterCompletion") if full.get(k) is not None}
                    keep["State"] = "DISABLED"
                    sch.update_schedule(**keep)
                    undo.append("aws scheduler update-schedule ... --name %s --state ENABLED (same settings)" % s["Name"])
                    r.ok("schedule %s disabled (kept, not deleted)" % s["Name"])
            token = out.get("NextToken")
            if not token:
                break
        r.section("Fan-out list")
        try:
            raw = s3.get_object(Bucket=BUCKET, Key=FANOUT)["Body"].read()
            man = json.loads(raw)
            ticks = [t for t, fns in (man.get("ticks") or {}).items() if FN in (fns or [])]
            r.kv(fanout_ticks=json.dumps(ticks), already_disabled=FN in (man.get("disabled") or []))
            if ticks and FN not in (man.get("disabled") or []):
                triggers += 1
                s3.put_object(Bucket=BUCKET, Key="backups/fanout-manifest-%s.json" % stamp, Body=raw, ContentType="application/json")
                man.setdefault("disabled", []).append(FN)
                s3.put_object(Bucket=BUCKET, Key=FANOUT, Body=json.dumps(man, indent=1).encode(), ContentType="application/json", CacheControl="no-store")
                back = json.loads(s3.get_object(Bucket=BUCKET, Key=FANOUT)["Body"].read())
                if FN not in (back.get("disabled") or []):
                    r.fail("fan-out list did not keep the change")
                    sys.exit(1)
                undo.append("remove %s from the fan-out list's \"disabled\" (bucket %s and repo config/fanout-manifest.json)" % (FN, FANOUT))
                r.ok("added to the fan-out list's disabled names (backup kept)")
        except s3.exceptions.NoSuchKey:
            r.log("no fan-out list in the bucket")
        r.section("Freshness limit")
        raw = s3.get_object(Bucket=BUCKET, Key=FRESH)["Body"].read()
        man = json.loads(raw)
        s3.put_object(Bucket=BUCKET, Key="backups/freshness-manifest-%s.json" % stamp, Body=raw, ContentType="application/json")
        ov = man.setdefault("key_overrides", {})
        old = ov.get("data/te-feed.json")
        if isinstance(old, dict):
            old["max_age_h"] = LIMIT_H
        else:
            ov["data/te-feed.json"] = LIMIT_H
        s3.put_object(Bucket=BUCKET, Key=FRESH, Body=json.dumps(man, indent=1).encode(), ContentType="application/json", CacheControl="no-store")
        back = (json.loads(s3.get_object(Bucket=BUCKET, Key=FRESH)["Body"].read()).get("key_overrides") or {}).get("data/te-feed.json")
        r.kv(freshness_limit_before=json.dumps(old), freshness_limit_now=json.dumps(back))
        undo.append("set key_overrides[\"data/te-feed.json\"] back to %s in %s" % (json.dumps(old), FRESH))
        r.section("Check")
        h1 = s3.head_object(Bucket=BUCKET, Key="data/te-feed.json")
        r.kv(triggers_found=triggers, te_file_unchanged=h1["ETag"] == h0["ETag"])
        r.section("How to switch it back on")
        for u in undo:
            r.log(u)
        if triggers == 0:
            r.warn("no trigger found for %s; nothing paused" % FN)


if __name__ == "__main__":
    main()
