"""ops 7023 - read-only: did the CFTC bank and the COT desk run on their own schedules, and did the next report arrive?
Nothing is written, nothing is invoked.  Re-runnable.

After ops 7021 (go-live 2026-11-28 22:33-22:37 UTC, two disclosed one-off runs) both engines run once a day:
justhodl-cftc-full-datasets at 21:40 UTC and justhodl-cot-extremes-scanner at 22:10 UTC.  The report for Tuesday
2026-11-24 was held back by the Thanksgiving week; the CFTC publishes at 3:30 pm New York (20:30 UTC in winter).

Reads: the two rules as they stand; each function's runs since go-live (duration, memory, errors); the bank's
manifest; the desk's document and the v2 publication; and whether a report newer than 2026-11-17 has been read, and
when it was first read.
"""
from datetime import datetime, timezone
from pathlib import Path
import json
import re
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7023_cot_own_runs_check"
REGION, LIVE = "us-east-1", "justhodl-dashboard-live"
BANK, SCANNER = "justhodl-cftc-full-datasets", "justhodl-cot-extremes-scanner"
WANT = {"justhodl-cftc-full-daily": ("cron(40 21 * * ? *)", BANK), "justhodl-cot-extremes-scanner-weekly": ("cron(10 22 * * ? *)", SCANNER)}
GO_LIVE = datetime(2026, 11, 28, 22, 30, tzinfo=timezone.utc)
HAND = (datetime(2026, 11, 29, 1, 20, tzinfo=timezone.utc), datetime(2026, 11, 29, 1, 30, tzinfo=timezone.utc))      # ops 7026: the bank 01:22 UTC, the desk 01:26 UTC
_MASK = [(re.compile(r"(api_?key=)[^&\s\"']*", re.I), r"\1***"), (re.compile(r"[\w.+-]+\x40[\w-]+\.[\w.-]+"), "***")]


def clean(text):
    text = str(text)
    for pat, rep in _MASK:
        text = pat.sub(rep, text)
    return text


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", region_name=REGION)
    events = boto3.client("events", region_name=REGION)
    logs = boto3.client("logs", region_name=REGION)
    now = datetime.now(timezone.utc)
    fails = []
    with report(NAME) as r:
        def say(text):
            r.log(clean(text))

        def check(ok, text):
            (r.ok if ok else r.fail)(clean(text))
            if not ok:
                fails.append(text)
            return ok

        def get(key):
            return json.loads(s3.get_object(Bucket=LIVE, Key=key)["Body"].read())
        r.heading("7023 - the CFTC bank and the COT desk on their own schedules, %s" % now.isoformat(timespec="minutes"))

        r.section("1. The schedules as they stand")
        for name, (expr, fn) in WANT.items():
            rule = events.describe_rule(Name=name)
            targets = [t["Arn"].rsplit(":", 1)[-1] for t in events.list_targets_by_rule(Rule=name).get("Targets") or []]
            check(rule.get("ScheduleExpression") == expr and rule.get("State") == "ENABLED" and targets == [fn], "%s: %s | %s | %s" % (name, rule.get("ScheduleExpression"), rule.get("State"), targets))

        r.section("2. Runs since go-live")
        runs = {}
        for fn in (BANK, SCANNER):
            ev, token = [], None
            while True:
                kw = {"logGroupName": "/aws/lambda/" + fn, "filterPattern": "REPORT", "startTime": int(GO_LIVE.timestamp() * 1000), "limit": 200}
                if token:
                    kw["nextToken"] = token
                page = logs.filter_log_events(**kw)
                ev += page.get("events") or []
                token = page.get("nextToken")
                if not token or len(ev) > 400:
                    break
            err = logs.filter_log_events(logGroupName="/aws/lambda/" + fn, filterPattern="?\"Task timed out\" ?Traceback ?\"[ERROR]\" ?\"Runtime.\"", startTime=int(GO_LIVE.timestamp() * 1000), limit=20).get("events") or []
            runs[fn] = ev
            say("%s: %d runs, %d error lines" % (fn, len(ev), len(err)))
            for e in ev[-8:]:
                msg = re.sub(r"\s+", " ", e["message"])
                say("  %s %s" % (datetime.fromtimestamp(e["timestamp"] / 1000, timezone.utc).strftime("%m-%d %H:%M"), msg[msg.find("Duration"):][:150]))
            for e in err[:4]:
                say("  ERROR %s %s" % (datetime.fromtimestamp(e["timestamp"] / 1000, timezone.utc).strftime("%m-%d %H:%M"), re.sub(r"\s+", " ", e["message"])[:200]))
            check(not err, "%s: no error since go-live" % fn)
            days = sorted({datetime.fromtimestamp(e["timestamp"] / 1000, timezone.utc).strftime("%Y-%m-%d") for e in ev})
            per_day = {d: sum(1 for e in ev if datetime.fromtimestamp(e["timestamp"] / 1000, timezone.utc).strftime("%Y-%m-%d") == d) for d in days}
            say("  runs by day: %s" % json.dumps(per_day))
            # the second pass went live on 2026-11-29 01:22-01:27 UTC with one disclosed run by hand of each engine (ops 7026): those are not runs of their own
            by_hand = sum(1 for e in ev if HAND[0] <= datetime.fromtimestamp(e["timestamp"] / 1000, timezone.utc) <= HAND[1])
            if by_hand:
                say("  of these, %d on 2026-11-29 between 01:20 and 01:30 UTC was the disclosed run by hand of ops 7026" % by_hand)
                per_day["2026-11-29"] = per_day.get("2026-11-29", 0) - by_hand
            late_days = {d: n for d, n in per_day.items() if d > "2026-11-28" and n > 1}
            check(not late_days, "%s: at most one run of its own a day after the go-live day%s" % (fn, "" if not late_days else ": %s" % late_days))
        due = int((now - GO_LIVE).total_seconds() // 86400)
        say("whole days since go-live: %d (so about that many own runs of each are due)" % due)

        r.section("3. The bank")
        manifest = get("data/warm/cftc/history/manifest.json")
        run = manifest.get("run") or {}
        say("manifest: %s" % json.dumps({k: manifest.get(k) for k in ("version", "phase", "generated_at", "newest_report", "years_missing", "reports_agree_on_newest")}))
        say("its last run: %s" % json.dumps({k: run.get(k) for k in ("at", "seconds", "planned", "pulled", "unchanged", "failed", "retried", "not_reached")})[:700])
        age_h = (now - datetime.fromisoformat(manifest["generated_at"])).total_seconds() / 3600
        check(manifest.get("phase") == "STEADY" and not run.get("failed") and manifest.get("reports_agree_on_newest"), "the bank is whole and its last run failed on nothing (manifest %.1f h old)" % age_h)
        if due >= 1:
            check(age_h <= 26, "the bank ran within the last day on its own")

        r.section("4. The desk")
        desk, v2 = get("data/cot-desk.json"), get("cot/extremes/current.json")
        age_h = (now - datetime.fromisoformat(desk["generated_at"])).total_seconds() / 3600
        say("desk: version %s, report %s (%s days old), built %s (%.1f h ago), first read %s, prices to %s; %d markets" % (
            desk.get("version"), desk.get("report_date"), desk.get("report_age_days"), desk["generated_at"][:19], age_h, (desk.get("first_read_at") or "")[:19], desk.get("prices_as_of"), len(desk.get("markets") or [])))
        check(desk.get("report_date") == manifest.get("newest_report"), "the desk is on the bank's newest report (%s)" % manifest.get("newest_report"))
        if due >= 1:
            check(age_h <= 26, "the desk was built within the last day on its own")
        statuses = {}
        for row in v2.get("contracts") or []:
            statuses[row.get("status")] = statuses.get(row.get("status"), 0) + 1
        say("v2: built %s, statuses %s, extremes %s, clusters %s, notification %s" % ((v2.get("generated_at") or "")[:19], statuses, v2.get("summary", {}).get("n_extreme"), len(v2.get("cluster_alerts") or []), v2.get("notification_status")))
        say("summary: %s" % json.dumps(desk.get("summary")))
        bet = (desk.get("dollar") or {}).get("spec_now") or {}
        say("the dollar bet: %s" % json.dumps({k: bet.get(k) for k in ("date", "usd", "d1", "p")}))

        r.section("5. Has the next report arrived")
        newer = desk.get("report_date", "") > "2026-11-17"
        say("the report for 2026-11-24 %s" % ("is read: first read %s UTC; v2 ranks are %s" % ((desk.get("first_read_at") or "")[:19], "current again" if statuses.get("ok") else "still withheld: %s" % statuses)
                                              if newer else "has not been published or read yet (the desk still shows 2026-11-17, %s days old)" % desk.get("report_age_days")))
        if newer:
            check(statuses.get("ok", 0) >= 30, "with a report inside its 10 days the v2 publication ranks again (%s)" % statuses)
        r.kv(failed_checks=len(fails), report_date=desk.get("report_date"), next_report_read=newer)
        if fails:
            r.fail("%d checks failed" % len(fails))
            raise SystemExit(1)
        r.ok("read-only: nothing written, nothing invoked")


if __name__ == "__main__":
    main()
