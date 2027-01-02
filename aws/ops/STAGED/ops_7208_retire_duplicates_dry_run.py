#!/usr/bin/env python3
"""ops 7208 - DRY RUN: switch off seven engines that duplicate a live engine (or that nothing reads).

Khalid, 2026-12-03: "Only repair the ones we need with data and use that arent duplicate to other engines in my
system. The ones that are duplicate retire, the ones that have unique data and use that arent available anywhere in
my system fix and improve and give me direct link to access them".

The seven and what covers each are in config/retired-engines.json ("switched_off_2026_12_03") and
docs/audit/2026-12-03/engine-triage.md. Switching off is the method of 2026-10-20 (ops 6563 / 6566): every ENABLED
schedule of the function is set DISABLED (its full definition backed up to the private bucket first; every other
field passed back unchanged), and the schedule manifest the daily reconciler enforces - in the bucket - gets the
same state, or the reconciler would switch the engines back on. Nothing is deleted: the functions, their code and
every document they wrote stay. To bring one back: set its schedule ENABLED again and take it off the ledger.

This file holds the whole procedure; run(dry_run=True) changes nothing. ops 7209 calls run(dry_run=False).
"""
from pathlib import Path
import json
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "scripts"))
REGION, ACCOUNT = "us-east-1", "857687956942"
PRIVATE, LIVE = "justhodl-ops-private-%s" % ACCOUNT, "justhodl-dashboard-live"
KEY = "config/schedule-manifest.json"
PLAN = json.loads((ROOT / "config/retire-plan-2026-10-20.json").read_text(encoding="utf-8"))
ENGINES = sorted(PLAN["added_2026_12_03"]["switch_off"])


def actions_of(plan):
    out = []
    for fn in ENGINES:
        for t in plan["switch_off"][fn]["triggers"]:
            if t["state"] == "ENABLED":
                out.append({"kind": t["kind"], "name": t["name"], "bus": t.get("bus"), "group": t.get("group"), "functions": [fn], "op": "disable",
                            "before": {"expr": t["expr"], "state": "ENABLED"}, "after": {"expr": t["expr"], "state": "DISABLED"}})
    return out


def run(name, dry_run):
    import boto3
    from botocore.config import Config
    from ops_report import report
    import cadence_apply as ca
    import cadence_plan as cp
    cfg = Config(retries={"max_attempts": 10, "mode": "standard"}, connect_timeout=10, read_timeout=120, max_pool_connections=20)
    s3 = boto3.client("s3", region_name=REGION, config=cfg)
    events = boto3.client("events", region_name=REGION, config=cfg)
    scheduler = boto3.client("scheduler", region_name=REGION, config=cfg)
    ssm = boto3.client("ssm", region_name=REGION, config=cfg)
    fails = []
    with report(name) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(str(text)[:1500])
            if not ok:
                fails.append(text)
            return ok

        r.heading("%s - switch off seven duplicate engines (%s)" % (name.split("_")[1], "DRY RUN: nothing is changed" if dry_run else "APPLY"))
        for fn in ENGINES:
            r.log("%s: %s" % (fn, PLAN["added_2026_12_03"]["switch_off"][fn]))
        actions = actions_of(PLAN)
        planned = {(a["kind"], a["name"]) for a in actions}

        r.section("1. every live trigger of the seven")
        snap = ca.snapshot_triggers(events, scheduler, workers=6, log=r.log)
        mine = [t for t in snap if t.get("fn") in ENGINES]
        unknown = []
        for t in sorted(mine, key=lambda t: (t["fn"], t["kind"], t["name"])):
            mark = "to be switched off" if (t["kind"], t["name"]) in planned else ("already off" if t.get("state") != "ENABLED" else "NOT IN THE PLAN")
            r.log("  %s <- %s %s [%s] %s : %s" % (t["fn"], t["kind"], t["name"], t.get("state"), t.get("expr"), mark))
            if t.get("state") == "ENABLED" and (t["kind"], t["name"]) not in planned:
                unknown.append(t["name"])
        check(not unknown, "every ENABLED trigger of the seven is in the plan%s" % ("" if not unknown else ": missing %s" % unknown))
        seen = {(t["kind"], t["name"]) for t in mine}
        check(planned <= seen or not dry_run, "every planned trigger exists live (%d planned)" % len(planned))
        shared = [t["name"] for t in snap if (t["kind"], t["name"]) in planned and t.get("fn") not in ENGINES and t.get("fn")]
        check(not shared, "no planned trigger also starts another engine%s" % ("" if not shared else ": %s" % shared))
        try:
            fan = json.loads(s3.get_object(Bucket=LIVE, Key="config/fanout-manifest.json")["Body"].read())
            ticks = {fn: [t for t, fs in fan.get("ticks", {}).items() if fn in fs] for fn in ENGINES}
            check(not any(ticks.values()), "none of the seven is started by a fan-out tick %s" % {k: v for k, v in ticks.items() if v})
        except Exception as e:  # noqa: BLE001
            r.log("fan-out manifest unread: %s" % type(e).__name__)
        if fails:
            r.fail("nothing was changed")
            return 1

        r.section("2. the triggers")
        stamp = ca.stamp()
        store = ca.Store(s3, PRIVATE, "backups/retire-2026-12-03/%s" % stamp)
        results = ca.apply_actions(actions, events, scheduler, store, dry_run=dry_run, workers=4, canary=True, log=r.log)
        for res in results:
            r.log("  %s %s: %s %s" % (res["kind"], res["name"], res["status"], res.get("live") or res.get("error") or ""))
        good = ("would_apply", "already") if dry_run else ("applied", "already")
        check(all(res["status"] in good for res in results) and len(results) == len(actions), "triggers: %s" % json.dumps(ca.summarise(results)))

        r.section("3. the schedule manifest the reconciler enforces (in the bucket)")
        live_text = s3.get_object(Bucket=LIVE, Key=KEY)["Body"].read().decode("utf-8")
        repo_text = (ROOT / KEY).read_text(encoding="utf-8")
        new_text, changed = cp.apply_schedule_manifest(live_text, actions)
        after = {(k, e["name"]): e.get("state") for k, sec in (("rule", "rules"), ("sched", "schedules")) for e in json.loads(new_text).get(sec, [])}
        r.log("entries that change state in the bucket's copy: %d of %d planned | the bucket's copy %s the repository's" % (
            changed, len(actions), "equals" if new_text == repo_text else "differs elsewhere from"))
        check(all(after.get(k) == "DISABLED" for k in planned), "after the edit every planned trigger reads DISABLED in the manifest")
        try:
            mode = ssm.get_parameter(Name="/justhodl/schedules/mode")["Parameter"]["Value"]
        except Exception as e:  # noqa: BLE001
            mode = "unreadable (%s)" % type(e).__name__
        r.log("reconciler mode: %s" % mode)
        if not dry_run and not fails and new_text != live_text:
            s3.put_object(Bucket=PRIVATE, Key="backups/retire-2026-12-03/%s/manifest/schedule-manifest.before.json" % stamp,
                          Body=live_text.encode("utf-8"), ServerSideEncryption="AES256")
            s3.put_object(Bucket=LIVE, Key=KEY, Body=new_text.encode("utf-8"), ContentType="application/json", CacheControl="no-cache")
            back = s3.get_object(Bucket=LIVE, Key=KEY)["Body"].read().decode("utf-8")
            check(back == new_text, "the bucket's manifest carries the seven as DISABLED (previous copy backed up under backups/retire-2026-12-03/%s/)" % stamp)

        if not dry_run and not fails:
            r.section("4. read back")
            snap2 = ca.snapshot_triggers(events, scheduler, workers=6, log=lambda *_: None)
            still = [(t["fn"], t["name"]) for t in snap2 if t.get("fn") in ENGINES and t.get("state") == "ENABLED"]
            check(not still, "no trigger of the seven is ENABLED%s" % ("" if not still else ": %s" % still))
            r.log("way back for one engine: set its trigger ENABLED again (definitions backed up under s3://%s/backups/retire-2026-12-03/%s/)" % (PRIVATE, stamp))
        r.kv(engines=len(ENGINES), triggers=len(actions), dry_run=dry_run)
        (r.ok if not fails else r.fail)(("dry run clean: %d triggers would be switched off" % len(actions)) if dry_run and not fails else
                                        ("the seven are switched off" if not fails else "%d check(s) failed" % len(fails)))
    return 1 if fails else 0


if __name__ == "__main__":
    sys.exit(run("ops_7208_retire_duplicates_dry_run", True))
