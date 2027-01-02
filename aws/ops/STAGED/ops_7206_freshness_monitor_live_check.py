#!/usr/bin/env python3
"""ops 7206 - READ-ONLY, re-runnable: the freshness monitor 3.1.0 and the engine directory 1.1.0 as they run live.

  A. both functions: code deployed, time limit, the alias the monitor's schedule starts;
  B. the monitor's last runs from its own log: only the fixed lines the monitor prints about itself
     ("[freshness-monitor] ..."), its seconds and memory, and whether a delivery failed;
  C. the report in the bucket: when written, quiet or with a notice, states, how many findings, what limit each
     document is held to, anything still called not valid, and the newest findings;
  D. the engine directory: version, age, Scheduler entries with and without their expression;
  E. the bucket's engine list and the monitor's memory of notices (count, weekly reminder stamp).

After the monitor's own run of 07:57 UTC 2026-12-04 this op also expects: a report written by that run with a notice
decision, the directory at 1.1.0 with every Scheduler expression, and no document called not valid for being packed.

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
NAME = "ops_7206_freshness_monitor_live_check"
BUCKET = "justhodl-dashboard-live"
PUSHED = datetime(2026, 12, 3, 14, 32, tzinfo=timezone.utc)
FIRST_OWN_RUN = datetime(2026, 12, 4, 7, 57, tzinfo=timezone.utc)
MONITOR, REGISTRY = "justhodl-fleet-freshness-monitor", "justhodl-engine-registry"
RATIO = 1.5
PROBLEM = ("STALE", "SOURCE_STALE", "MISSING", "INVALID", "EMPTY")


def overdue(row):
    if row.get("status") in PROBLEM:
        return True
    age, limit = row.get("artifact_age_h"), row.get("max_age_h")
    return isinstance(age, (int, float)) and isinstance(limit, (int, float)) and limit > 0 and age > limit * RATIO


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")
    lam = boto3.client("lambda", region_name="us-east-1")
    logs = boto3.client("logs", region_name="us-east-1")
    now = datetime.now(timezone.utc)
    fails = []
    with report(NAME) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(str(text)[:1200])
            if not ok:
                fails.append(text)
            return ok

        after_own_run = now > FIRST_OWN_RUN.replace(hour=8, minute=5)
        r.heading("ops 7206 - freshness monitor 3.1.0 and engine directory 1.1.0, live (read-only), %s" % now.isoformat(timespec="minutes"))
        r.log("the monitor's first own run with the new code is 07:57 UTC 2026-12-04: %s" % ("it should be behind us" if after_own_run else "not yet"))

        r.section("A. the two functions")
        for fn in (MONITOR, REGISTRY):
            try:
                cfg = lam.get_function_configuration(FunctionName=fn)
                at = datetime.strptime(cfg["LastModified"][:19], "%Y-%m-%dT%H:%M:%S").replace(tzinfo=timezone.utc)
                line = "%s: code of %s UTC, state %s / %s, limit %s s, %s MB" % (fn, at.strftime("%m-%d %H:%M"), cfg.get("State"), cfg.get("LastUpdateStatus"), cfg.get("Timeout"), cfg.get("MemorySize"))
                if fn == MONITOR:
                    try:
                        alias = lam.get_alias(FunctionName=fn, Name="live")
                        v = lam.get_function_configuration(FunctionName=fn, Qualifier=alias["FunctionVersion"])
                        vat = datetime.strptime(v["LastModified"][:19], "%Y-%m-%dT%H:%M:%S").replace(tzinfo=timezone.utc)
                        line += " | alias live -> version %s (code of %s UTC, limit %s s)" % (alias["FunctionVersion"], vat.strftime("%m-%d %H:%M"), v.get("Timeout"))
                        check(vat >= PUSHED and v.get("Timeout") == 600, line)
                        continue
                    except Exception as e:  # noqa: BLE001
                        line += " | alias live unread (%s)" % type(e).__name__
                check(at >= PUSHED and cfg.get("LastUpdateStatus") == "Successful", line)
            except Exception as e:  # noqa: BLE001
                check(False, "%s unread: %s" % (fn, type(e).__name__))

        r.section("B. the monitor's last runs, from its own log")
        try:
            streams = logs.describe_log_streams(logGroupName="/aws/lambda/" + MONITOR, orderBy="LastEventTime", descending=True, limit=3).get("logStreams", [])
            events = []
            for st in streams:
                events += logs.get_log_events(logGroupName="/aws/lambda/" + MONITOR, logStreamName=st["logStreamName"], limit=120, startFromHead=False).get("events", [])
            events.sort(key=lambda e: e["timestamp"])
            seen_version = set()
            for e in events[-90:]:
                m = e.get("message", "").strip()
                when = datetime.fromtimestamp(e["timestamp"] / 1000, tz=timezone.utc)
                if when < PUSHED:
                    continue
                stamp = when.strftime("%m-%d %H:%M:%S")
                if m.startswith("[freshness-monitor]") or m.startswith("[telegram]") or m.startswith("[sns]") or m.startswith("[escalation]") or m.startswith("[manifest-stamp]"):
                    r.log("  %s %s" % (stamp, m[:230]))
                    v = re.search(r"\[freshness-monitor\] v([\d.]+) ", m)
                    if v:
                        seen_version.add(v.group(1))
                rep = re.search(r"REPORT RequestId.*?Duration: ([\d.]+) ms.*?Memory Size: (\d+) MB.*?Max Memory Used: (\d+) MB", m)
                if rep:
                    r.log("  %s run took %.0f s, %s MB of %s MB" % (stamp, float(rep.group(1)) / 1000, rep.group(3), rep.group(2)))
                if "Task timed out" in m or "Traceback" in m or "Runtime.ImportModuleError" in m:
                    check(False, "%s the monitor's log names a failure: %s" % (stamp, m.split("\n")[0][:60]))
            if seen_version:
                check(seen_version == {"3.1.0"}, "runs since the deploy say version %s" % sorted(seen_version))
            else:
                r.log("  no run since the deploy yet")
        except Exception as e:  # noqa: BLE001
            r.log("log unread: %s" % type(e).__name__)

        r.section("C. the report in the bucket")
        head = s3.head_object(Bucket=BUCKET, Key="data/_freshness-monitor.json")
        doc = json.loads(s3.get_object(Bucket=BUCKET, Key="data/_freshness-monitor.json")["Body"].read())
        rows = doc.get("results") or []
        by = Counter(x.get("status") for x in rows)
        findings = [x for x in rows if overdue(x)]
        r.log("written %s | generated_at %s | status %s | quiet %s | notice raised %s, e-mail sent %s, telegram sent %s | run %s s" % (
            head["LastModified"].isoformat()[:19], str(doc.get("generated_at"))[:19], doc.get("status"), doc.get("notifications_suppressed"),
            doc.get("n_alerts_raised"), doc.get("sns_sent"), doc.get("telegram_sent"), doc.get("elapsed_s")))
        r.log("states: %s | tracked %d | findings %d | not fresh but only unverified %d" % (json.dumps(dict(by.most_common())), len(rows), len(findings), sum(1 for x in rows if x.get("status") != "FRESH") - len(findings)))
        lim = Counter()
        for x in rows:
            m = x.get("max_age_h")
            if isinstance(m, (int, float)):
                h = m * RATIO
                lim["39 h (flat)" if abs(h - 39) < 0.1 else "under 39 h" if h < 39 else "40-120 h" if h <= 120 else "121-260 h" if h <= 260 else "over 260 h"] += 1
        r.log("limit each document is held to: %s | rows naming their engine: %d" % (json.dumps(dict(lim.most_common())), sum(1 for x in rows if x.get("engine"))))
        new_code = head["LastModified"] >= PUSHED
        if new_code:
            invalid = [x["key"] for x in rows if x.get("status") in ("INVALID", "EMPTY")]
            check(not any(k in invalid for k in ("data/global-flow-map.json", "data/global-flow-map-funds.json", "data/global-flow-map-history.json", "data/warm/worldbank-full/_state/state.json")),
                  "the packed documents are read: not valid / empty now %d %s" % (len(invalid), invalid[:6]))
            check(lim.get("40-120 h", 0) + lim.get("121-260 h", 0) + lim.get("over 260 h", 0) >= 40, "documents of slower engines are held to their own schedule (%d of them)" % (lim.get("40-120 h", 0) + lim.get("121-260 h", 0) + lim.get("over 260 h", 0)))
            check(len(rows) >= 1500 and by.get("FRESH", 0) >= 900, "the report is whole: %d rows, %d fresh" % (len(rows), by.get("FRESH", 0)))
        else:
            r.log("the report in the bucket is still the one written before the deploy")
        newest = sorted(findings, key=lambda x: (x.get("source_age_h") if x.get("status") == "SOURCE_STALE" else x.get("artifact_age_h")) or 1e12)[:15]
        for x in newest:
            r.log("    newest finding: %s [%s] written %s h, own date %s h, limit %s h <- %s" % (x["key"], x.get("status"), x.get("artifact_age_h"), x.get("source_age_h"), round((x.get("max_age_h") or 0) * RATIO), x.get("engine")))
        if after_own_run:
            check(head["LastModified"] >= FIRST_OWN_RUN and doc.get("notifications_suppressed") is False, "the report was written by the monitor's own run of 12-04 (not a quiet one)")
            r.log("that run's notice: raised %s, e-mail sent %s" % (doc.get("n_alerts_raised"), doc.get("sns_sent")))
            check(isinstance(doc.get("n_alerts_raised"), int) and doc["n_alerts_raised"] <= 60, "the notice named %s document(s) - not the hundreds of before" % doc.get("n_alerts_raised"))
        r.kv(tracked=len(rows), fresh=by.get("FRESH", 0), findings=len(findings), notice=doc.get("n_alerts_raised"))

        r.section("D. the engine directory")
        dh = s3.head_object(Bucket=BUCKET, Key="data/engine-registry.json")
        d = json.loads(s3.get_object(Bucket=BUCKET, Key="data/engine-registry.json")["Body"].read())
        ent = Counter()
        for e in (d.get("engines") or {}).values():
            for x in e.get("schedules") or []:
                if x.get("state") == "ENABLED":
                    ent["%s %s" % (x.get("kind"), "with" if x.get("expr") else "WITHOUT")] += 1
        r.log("written %s (%.1f h ago), version %s, %d engines | enabled entries %s" % (dh["LastModified"].isoformat()[:19], (now - dh["LastModified"]).total_seconds() / 3600, d.get("version"), len(d.get("engines") or {}), json.dumps(dict(ent))))
        if after_own_run or d.get("version") == "1.1.0":
            check(d.get("version") == "1.1.0" and ent.get("scheduler WITHOUT", 0) <= 5, "the directory is 1.1.0 and carries the Scheduler expressions (%d without)" % ent.get("scheduler WITHOUT", 0))
        else:
            r.log("the directory's own run is 05:40 UTC: 1.1.0 writes it then")

        r.section("E. the bucket's engine list and the monitor's memory of notices")
        mh = s3.head_object(Bucket=BUCKET, Key="data/engine-manifest.json")
        check(mh["LastModified"] >= PUSHED, "the bucket's engine list was written %s" % mh["LastModified"].isoformat()[:19])
        try:
            hist = json.loads(s3.get_object(Bucket=BUCKET, Key="data/_freshness-alert-history.json")["Body"].read())
            st = hist.get("_standing")
            r.log("notices remembered for %d documents | weekly reminder last sent: %s" % (
                sum(1 for k in hist if not k.startswith("_")), datetime.fromtimestamp(st, tz=timezone.utc).isoformat()[:19] if isinstance(st, (int, float)) else "never"))
        except Exception as e:  # noqa: BLE001
            r.log("memory of notices unread: %s" % type(e).__name__)
        (r.ok if not fails else r.fail)("clean" if not fails else "%d check(s) failed" % len(fails))
    return 1 if fails else 0


if __name__ == "__main__":
    sys.exit(main())
