#!/usr/bin/env python3
"""ops 7942 - SEC consolidation batch 2 (Khalid 2026-12-14: consolidate overlapping engines).

1. justhodl-activist-13d 2.0.0 (reads the stakes-harvest 13D/13G bank): wait for the deploy, create its daily
   schedule (11:20 UTC, after stakes-harvest 10:41), run it once and read data/activist-13d.json.
2. justhodl-fast-filings (duplicate, no reader): back up its rule and targets, disable fast-filings-daily.
3. Bucket copy of config/schedule-manifest.json: back up, then apply the same three edits as the repo copy.
4. Diagnose justhodl-fund-owners (runs take 0 s) and justhodl-fundamental-census (0 invocations): config, triggers, last logs.
"""
from pathlib import Path
import datetime as dt
import io
import json
import sys
import time
import urllib.request
import zipfile

import boto3

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7942_activist_schedule_fastfilings_off"
B = "justhodl-dashboard-live"
PRIV = "justhodl-ops-private-857687956942"
BK = "backups/retire-2026-12-14/"
ROLE = "arn:aws:iam::857687956942:role/justhodl-scheduler-role"


def main():
    from ops_report import report
    lam = boto3.client("lambda", region_name="us-east-1")
    s3 = boto3.client("s3", region_name="us-east-1")
    sch = boto3.client("scheduler", region_name="us-east-1")
    ev = boto3.client("events", region_name="us-east-1")
    logs = boto3.client("logs", region_name="us-east-1")
    with report(NAME) as r:
        r.heading("ops 7942 - activist-13d schedule + run, fast-filings off, manifest, fund-owners/fundamental-census")

        # 1. activist-13d
        FN = "justhodl-activist-13d"
        for _ in range(40):
            try:
                loc = lam.get_function(FunctionName=FN)["Code"]["Location"]
                src = zipfile.ZipFile(io.BytesIO(urllib.request.urlopen(loc, timeout=60).read())).read("lambda_function.py").decode()
                if "STAKES_MONTH" in src:
                    break
            except Exception as e:  # noqa: BLE001
                r.log("get_function: %s" % e)
            r.log("waiting for the activist-13d 2.0.0 deploy")
            time.sleep(30)
        else:
            r.fail("activist-13d 2.0.0 not deployed after 20 minutes")
        arn = lam.get_function(FunctionName=FN)["Configuration"]["FunctionArn"]
        SN, CRON = "justhodl-activist-13d-daily", "cron(20 11 * * ? *)"
        try:
            s = sch.get_schedule(Name=SN, GroupName="default")
            r.log("schedule already there")
        except sch.exceptions.ResourceNotFoundException:
            sch.create_schedule(Name=SN, GroupName="default", ScheduleExpression=CRON, ScheduleExpressionTimezone="UTC",
                                State="ENABLED", FlexibleTimeWindow={"Mode": "OFF"},
                                Description="Activist 13D 2.0 daily 11:20 UTC, after stakes-harvest (ops 7942)",
                                Target={"Arn": arn, "RoleArn": ROLE, "Input": "{}",
                                        "RetryPolicy": {"MaximumRetryAttempts": 0, "MaximumEventAgeInSeconds": 3600}})
            s = sch.get_schedule(Name=SN, GroupName="default")
            r.log("schedule created")
        okk = s["ScheduleExpression"] == CRON and s["State"] == "ENABLED" and s["Target"]["Arn"] == arn
        (r.ok if okk else r.fail)("schedule %s %s %s -> %s" % (SN, s["State"], s["ScheduleExpression"], s["Target"]["Arn"].split(":")[-1]))
        t0 = time.time()
        res = lam.invoke(FunctionName=FN, InvocationType="RequestResponse", Payload=b"{}")
        r.log("invoked in %.0f s, error %s: %s" % (time.time() - t0, res.get("FunctionError"), res["Payload"].read().decode()[:500]))
        try:
            o = s3.get_object(Bucket=B, Key="data/activist-13d.json")
            d = json.loads(o["Body"].read())
            setups = d.get("setups") or d.get("all_setups") or []
            others = d.get("new_13d_all_filers") or []
            r.kv(written=o["LastModified"].isoformat(), version=d.get("version"), state=d.get("state"),
                 setups=len(setups), other_new_13d=len(others), source_rows_read=d.get("source_rows_read"))
            for x in setups[:10]:
                r.log("  setup: %s -> %s (%s) %s%% filed %s" % (x.get("activist"), x.get("target_name"), x.get("ticker"),
                                                                 x.get("pct_owned"), x.get("filing_date") or x.get("filed")))
            for x in others[:8]:
                r.log("  other 13D: %s" % json.dumps(x)[:220])
            (r.ok if d.get("version") == "2.0.0" else r.fail)("activist-13d.json is version %s" % d.get("version"))
        except Exception as e:  # noqa: BLE001
            r.fail("activist-13d.json unreadable: %s" % e)

        # 2. fast-filings off
        try:
            rule = ev.describe_rule(Name="fast-filings-daily")
            tg = ev.list_targets_by_rule(Rule="fast-filings-daily").get("Targets", [])
            s3.put_object(Bucket=PRIV, Key=BK + "fast-filings-daily.json",
                          Body=json.dumps({"rule": rule, "targets": tg}, default=str, indent=1).encode())
            r.log("backed up rule (%s, %s) and %d targets to s3://%s/%s" % (rule.get("State"), rule.get("ScheduleExpression"), len(tg), PRIV, BK))
            ev.disable_rule(Name="fast-filings-daily")
            st = ev.describe_rule(Name="fast-filings-daily")["State"]
            (r.ok if st == "DISABLED" else r.fail)("fast-filings-daily now %s" % st)
        except Exception as e:  # noqa: BLE001
            r.fail("fast-filings rule: %s" % e)
        try:
            o = s3.get_object(Bucket=B, Key="data/fast-filings.json")
            s3.put_object(Bucket=PRIV, Key=BK + "fast-filings.json", Body=o["Body"].read())
            r.log("data/fast-filings.json kept in place, copy backed up")
        except Exception as e:  # noqa: BLE001
            r.log("fast-filings.json: %s" % e)

        # 3. bucket manifest
        try:
            raw = s3.get_object(Bucket=B, Key="config/schedule-manifest.json")["Body"].read()
            s3.put_object(Bucket=PRIV, Key=BK + "schedule-manifest.json", Body=raw)
            m = json.loads(raw)
            repo = json.loads((ROOT / "config/schedule-manifest.json").read_text())
            changed = []
            for e in m.get("rules", []):
                if e.get("name") == "fast-filings-daily" and e.get("state") != "DISABLED":
                    e["state"] = "DISABLED"
                    changed.append("fast-filings-daily DISABLED")
            have = {e.get("name") for e in m.get("schedules", [])}
            for e in repo.get("schedules", []):
                if e.get("name") in ("justhodl-insider-history-daily", "justhodl-activist-13d-daily") and e["name"] not in have:
                    m["schedules"].append(e)
                    changed.append("added " + e["name"])
            if changed:
                s3.put_object(Bucket=B, Key="config/schedule-manifest.json", Body=json.dumps(m, indent=2).encode(),
                              ContentType="application/json", CacheControl="no-cache")
            r.ok("bucket manifest: %s (backup in private bucket)" % (", ".join(changed) or "already up to date"))
            r.kv(doctrine=str(m.get("doctrine"))[:300])
        except Exception as e:  # noqa: BLE001
            r.fail("manifest: %s" % e)

        # 4. diagnose
        for fn in ("justhodl-fund-owners", "justhodl-fundamental-census"):
            r.heading(fn)
            try:
                c = lam.get_function_configuration(FunctionName=fn)
                r.kv(state=c.get("State"), last_update=c.get("LastUpdateStatus"), modified=c.get("LastModified"),
                     timeout=c.get("Timeout"), memory=c.get("MemorySize"),
                     reserved=lam.get_function_concurrency(FunctionName=fn).get("ReservedConcurrentExecutions"))
            except Exception as e:  # noqa: BLE001
                r.fail("config: %s" % e)
                continue
            try:
                for rn in ev.list_rule_names_by_target(TargetArn=c["FunctionArn"]).get("RuleNames", []):
                    rr = ev.describe_rule(Name=rn)
                    r.log("rule %s %s %s" % (rn, rr.get("State"), rr.get("ScheduleExpression")))
            except Exception as e:  # noqa: BLE001
                r.log("rules: %s" % e)
            try:
                for page in sch.get_paginator("list_schedules").paginate(NamePrefix=fn.replace("justhodl-", "justhodl-")[:40]):
                    for x in page.get("Schedules", []):
                        r.log("schedule %s %s" % (x["Name"], x.get("State")))
            except Exception as e:  # noqa: BLE001
                r.log("schedules: %s" % e)
            try:
                lg = "/aws/lambda/" + fn
                streams = logs.describe_log_streams(logGroupName=lg, orderBy="LastEventTime", descending=True, limit=3)["logStreams"]
                for st in streams[:2]:
                    evs = logs.get_log_events(logGroupName=lg, logStreamName=st["logStreamName"], limit=40, startFromHead=False)["events"]
                    r.log("stream %s last %s" % (st["logStreamName"], dt.datetime.utcfromtimestamp(st.get("lastEventTimestamp", 0) / 1000)))
                    for e in evs[-25:]:
                        r.log("   " + e["message"].strip()[:300])
            except Exception as e:  # noqa: BLE001
                r.log("logs: %s" % e)
    sys.exit(0)


if __name__ == "__main__":
    main()
