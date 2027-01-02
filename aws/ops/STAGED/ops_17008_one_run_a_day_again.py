#!/usr/bin/env python3
"""ops 17008 - six engines run twice a day for the same figures (Khalid 2026-12-24 01:36 UTC: "I think you should fold all the
weak pages with little data and we should consolidate the system"). Each has two triggers on. config/schedule-manifest.json, the
record of what should run, already has the second one off; it came back on in AWS. This turns that second one off again, only
while the first one is on. Nothing is deleted. WAY BACK: aws events enable-rule --name <rule> for the names it prints."""
from pathlib import Path
import json
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "aws" / "ops"), str(ROOT / "aws" / "shared")]
NAME = "ops_17008_one_run_a_day_again"
# engine: (the rule that goes off, the trigger that stays, its kind)
TWICE = {
    "justhodl-dealer-gex": ("justhodl-dealer-gex-hourly", "justhodl-dealer-gex-sched", "rule"),
    "justhodl-options-flow": ("justhodl-options-flow-30m", "justhodl-options-flow-30m", "schedule"),
    "justhodl-short-interest": ("justhodl-short-interest-6h", "justhodl-short-interest-schedule", "schedule"),
    "justhodl-vix-backwardation-trigger": ("justhodl-vix-backwardation-trigger-daily", "justhodl-vix-backwardation-daily", "rule"),
    "justhodl-vol-surface": ("justhodl-vol-surface-sched", "justhodl-vol-surface-daily", "rule"),
    "justhodl-opex-calendar": ("justhodl-opex-calendar-sched", "justhodl-opex-calendar-daily", "rule"),
}


def main():
    import boto3
    from ops_report import report
    ev, sch = boto3.client("events", region_name="us-east-1"), boto3.client("scheduler", region_name="us-east-1")
    book = {x["name"]: x["state"] for x in json.loads((ROOT / "config/schedule-manifest.json").read_text(encoding="utf-8"))["rules"]}
    bad = 0
    with report(NAME) as r:
        r.heading("ops 17008 - one run a day again")
        for fn, (off, stays, kind) in TWICE.items():
            t = ev.list_targets_by_rule(Rule=off)["Targets"]
            d = ev.describe_rule(Name=off)
            k = ev.describe_rule(Name=stays) if kind == "rule" else sch.get_schedule(Name=stays)
            aim = [x["Arn"] for x in ev.list_targets_by_rule(Rule=stays)["Targets"]] if kind == "rule" else [k["Target"]["Arn"]]
            same = len(t) == 1 and t[0]["Arn"].endswith(":function:" + fn) and any(a.split(":function:")[-1].split(":")[0] == fn for a in aim)
            if not (same and k["State"] == "ENABLED" and book.get(off) == "DISABLED" and not t[0].get("Input")):
                bad += 1
                r.fail("%s left as it is: %s" % (fn, json.dumps({"targets": len(t), "same": same, "stays": k["State"], "record": book.get(off), "input": bool(t and t[0].get("Input"))})))
                continue
            if d["State"] == "ENABLED":
                ev.disable_rule(Name=off)
            now = ev.describe_rule(Name=off)["State"]
            r.ok("%s: %s %s -> %s, keeps %s (%s)" % (fn, off, d["State"], now, stays, k.get("ScheduleExpression")))
            bad += now != "DISABLED"
        r.kv(engines=len(TWICE), problems=bad)
    if bad:
        sys.exit(1)


if __name__ == "__main__":
    main()
