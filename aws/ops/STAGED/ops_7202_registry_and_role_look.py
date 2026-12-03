#!/usr/bin/env python3
"""ops 7202 - READ-ONLY: can the freshness monitor take each engine's real schedule from the engine directory?

  A. data/engine-registry.json (written daily 05:40 UTC by justhodl-engine-registry): its age, how many engines carry
     a schedule, how many of those carry the schedule's expression (classic rules do; Scheduler entries are listed
     without one);
  B. whether the role those two engines run under may read one Scheduler entry's expression (a policy simulation;
     nothing is called on the role's behalf), and what the directory engine's last run looked like;
  C. the monitor's own last run: seconds and memory.

Nothing is written; no function is invoked.
"""
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
import json
import re
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7202_registry_and_role_look"
BUCKET = "justhodl-dashboard-live"
ROLE = "arn:aws:iam::857687956942:role/lambda-execution-role"
ACTIONS = ["scheduler:GetSchedule", "scheduler:ListSchedules", "scheduler:ListScheduleGroups", "events:ListRules", "events:ListTargetsByRule"]


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")
    iam = boto3.client("iam")
    logs = boto3.client("logs", region_name="us-east-1")
    now = datetime.now(timezone.utc)
    with report(NAME) as r:
        r.heading("ops 7202 - the engine directory as the monitor's source of schedules (read-only)")
        r.section("A. the engine directory")
        h = s3.head_object(Bucket=BUCKET, Key="data/engine-registry.json")
        doc = json.loads(s3.get_object(Bucket=BUCKET, Key="data/engine-registry.json")["Body"].read())
        eng = doc.get("engines") or {}
        age = (now - h["LastModified"]).total_seconds() / 3600
        r.log(f"written {h['LastModified'].isoformat()[:19]} ({age:.1f} h ago), {h['ContentLength']:,} B, encoding {h.get('ContentEncoding')}, "
              f"version {doc.get('version')}, generated_at {str(doc.get('generated_at'))[:19]}, engines {len(eng)}, scheduled {doc.get('n_scheduled')}")
        kinds = Counter()
        with_expr = without = both = 0
        for name, e in eng.items():
            on = [x for x in e.get("schedules") or [] if x.get("state") == "ENABLED"]
            if not on:
                kinds["no enabled schedule"] += 1
                continue
            has = [x for x in on if x.get("expr")]
            if has and len(has) == len(on):
                with_expr += 1
            elif has:
                both += 1
            else:
                without += 1
            for x in on:
                kinds[f"{x.get('kind')} {'with' if x.get('expr') else 'without'} expression"] += 1
        r.log(f"engines with an enabled schedule: every expression known {with_expr}, some known {both}, none known {without}")
        r.log("entries: " + json.dumps(dict(kinds)))
        outs = sum(1 for e in eng.values() if e.get("outs"))
        r.log(f"engines with a list of documents they write (outs): {outs}; documents named in all: {sum(len(e.get('outs') or []) for e in eng.values())}")
        r.log("fields of one record: " + json.dumps(sorted(next(iter(eng.values())).keys())))
        r.kv(directory_age_h=round(age, 1), every_expression_known=with_expr, none_known=without)

        r.section("B. may the common role read a Scheduler entry's expression")
        try:
            res = iam.simulate_principal_policy(PolicySourceArn=ROLE, ActionNames=ACTIONS).get("EvaluationResults", [])
            for x in res:
                r.log(f"  {x.get('EvalActionName')}: {x.get('EvalDecision')}")
            r.kv(**{re.sub(r"[^a-z]+", "_", x.get("EvalActionName", "").lower()): x.get("EvalDecision") for x in res})
        except Exception as e:
            r.log(f"simulation not available to the ops runner: {type(e).__name__}")
        for fn in ("justhodl-engine-registry", "justhodl-fleet-integrity", "justhodl-feed-heartbeat"):
            try:
                st = logs.describe_log_streams(logGroupName=f"/aws/lambda/{fn}", orderBy="LastEventTime", descending=True, limit=1).get("logStreams", [])
                if not st:
                    r.log(f"  {fn}: no run on record")
                    continue
                evs = logs.get_log_events(logGroupName=f"/aws/lambda/{fn}", logStreamName=st[0]["logStreamName"], limit=300, startFromHead=False).get("events", [])
                text = "\n".join(e.get("message", "") for e in evs)
                rep = re.search(r"REPORT RequestId.*?Duration: ([\d.]+) ms.*?Max Memory Used: (\d+) MB", text)
                when = datetime.fromtimestamp(evs[-1]["timestamp"] / 1000, tz=timezone.utc).strftime("%m-%d %H:%M") if evs else None
                r.log(f"  {fn}: last log {when}; run {round(float(rep.group(1)) / 1000, 1) if rep else '?'} s, {rep.group(2) if rep else '?'} MB; "
                      f"'AccessDenied' {text.count('AccessDenied')}x, 'not authorized' {text.count('not authorized')}x, 'get_schedule'/'GetSchedule' {text.count('GetSchedule') + text.count('get_schedule')}x")
            except Exception as e:
                r.log(f"  {fn}: log unread {type(e).__name__}")

        r.section("C. the monitor's own last run")
        try:
            fn = "justhodl-fleet-freshness-monitor"
            st = logs.describe_log_streams(logGroupName=f"/aws/lambda/{fn}", orderBy="LastEventTime", descending=True, limit=1).get("logStreams", [])
            evs = logs.get_log_events(logGroupName=f"/aws/lambda/{fn}", logStreamName=st[0]["logStreamName"], limit=200, startFromHead=False).get("events", [])
            text = "\n".join(e.get("message", "") for e in evs)
            for m in re.finditer(r"REPORT RequestId.*?Duration: ([\d.]+) ms.*?Memory Size: (\d+) MB.*?Max Memory Used: (\d+) MB", text):
                r.log(f"  run {float(m.group(1)) / 1000:.1f} s of 300 s, {m.group(3)} MB of {m.group(2)} MB")
            for line in text.splitlines():
                if line.startswith("[freshness-monitor]") or line.startswith("[telegram]") or line.startswith("[sns]") or line.startswith("[escalation]"):
                    r.log("  " + line[:200])
        except Exception as e:
            r.log(f"monitor log unread {type(e).__name__}")
        r.ok("read complete")


if __name__ == "__main__":
    main()
