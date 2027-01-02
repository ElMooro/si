"""ops 7028 - read-only: did the engines that now read the CFTC bank run on their own schedules, and what did they write?
Nothing is written, nothing is invoked.  Re-runnable.

After ops 7026 (2026-11-29 01:22-01:27 UTC) the day's order is: the bank 21:40 UTC, the positioning agent 21:57,
crypto COT 21:59, the COT feed 22:04, the COT tracker 22:06, the COT desk 22:10, the deep view 22:12 - each once a
day.  The tracker, the feed and the crypto engine were NOT run by hand at go-live: their first runs on the bank are
their own.  A check about a run is made only once that run's minute has passed.
"""
from datetime import datetime, timedelta, timezone
from pathlib import Path
import json
import re
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7028_cot_readers_own_runs_check"
REGION, LIVE = "us-east-1", "justhodl-dashboard-live"
GO_LIVE = datetime(2026, 11, 29, 1, 35, tzinfo=timezone.utc)
# function -> (trigger kind, trigger name, expression, hour, minute of its own run)
ORDER = [
    ("justhodl-cftc-full-datasets", "rule", "justhodl-cftc-full-daily", "cron(40 21 * * ? *)", 21, 40),
    ("cftc-futures-positioning-agent", "rule", "cftc-cot-weekly-update", "cron(57 21 * * ? *)", 21, 57),
    ("justhodl-crypto-cot", "sched", "crypto-cot-sched", "cron(59 21 * * ? *)", 21, 59),
    ("justhodl-cot-feed", "sched", "cot-feed-daily", "cron(4 22 * * ? *)", 22, 4),
    ("justhodl-cot-tracker", "rule", "justhodl-cot-tracker-weekly", "cron(6 22 * * ? *)", 22, 6),
    ("justhodl-cot-extremes-scanner", "rule", "justhodl-cot-extremes-scanner-weekly", "cron(10 22 * * ? *)", 22, 10),
    ("justhodl-cftc-deep-view", "rule", "justhodl-cftc-deep-view-sched", "cron(12 22 * * ? *)", 22, 12),
]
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
    scheduler = boto3.client("scheduler", region_name=REGION)
    logs = boto3.client("logs", region_name=REGION)
    now = datetime.now(timezone.utc)
    fails = []
    with report(NAME) as r:
        def say(text):
            r.log(clean(text)[:1500])

        def check(ok, text):
            (r.ok if ok else r.fail)(clean(text)[:1500])
            if not ok:
                fails.append(text)
            return ok

        def get(key):
            return json.loads(s3.get_object(Bucket=LIVE, Key=key)["Body"].read())

        def last_due(hour, minute):
            """The most recent moment that engine's own run was due (ten minutes' grace), or None before the first."""
            due = now.replace(hour=hour, minute=minute, second=0, microsecond=0)
            if now < due + timedelta(minutes=10):
                due -= timedelta(days=1)
            return due if due > GO_LIVE else None
        r.heading("7028 - the CFTC bank's readers on their own schedules, %s" % now.isoformat(timespec="minutes"))

        r.section("1. The schedules as they stand")
        for fn, kind, name, expr, _, _ in ORDER:
            if kind == "rule":
                live = events.describe_rule(Name=name)
                got, state = live.get("ScheduleExpression"), live.get("State")
                targets = [t["Arn"].rsplit(":", 1)[-1] for t in events.list_targets_by_rule(Rule=name).get("Targets") or []]
            else:
                live = scheduler.get_schedule(Name=name, GroupName="default")
                got, state, targets = live.get("ScheduleExpression"), live.get("State"), [(live.get("Target") or {}).get("Arn", "").rsplit(":", 1)[-1]]
            check(got == expr and state == "ENABLED" and targets == [fn], "%s: %s | %s | %s" % (name, got, state, targets))

        r.section("2. Runs since go-live")
        ran = {}
        for fn, _, _, _, hour, minute in ORDER:
            ev, token = [], None
            while True:
                kw = {"logGroupName": "/aws/lambda/" + fn, "filterPattern": "REPORT", "startTime": int(GO_LIVE.timestamp() * 1000), "limit": 200}
                if token:
                    kw["nextToken"] = token
                page = logs.filter_log_events(**kw)
                ev += page.get("events") or []
                token = page.get("nextToken")
                if not token or len(ev) > 600:
                    break
            err = logs.filter_log_events(logGroupName="/aws/lambda/" + fn, filterPattern="?\"Task timed out\" ?Traceback ?\"Runtime.\" ?\"bank unavailable\" ?\"[BANK] unavailable\"",
                                         startTime=int(GO_LIVE.timestamp() * 1000), limit=20).get("events") or []
            times = [datetime.fromtimestamp(e["timestamp"] / 1000, timezone.utc) for e in ev]
            ran[fn] = times
            per_day = {}
            for t in times:
                per_day[t.strftime("%m-%d")] = per_day.get(t.strftime("%m-%d"), 0) + 1
            say("%s: %d runs (by day %s), %d trouble lines" % (fn, len(ev), per_day, len(err)))
            for e in ev[-3:]:
                msg = re.sub(r"\s+", " ", e["message"])
                say("   %s %s" % (datetime.fromtimestamp(e["timestamp"] / 1000, timezone.utc).strftime("%m-%d %H:%M:%S"), msg[msg.find("Duration"):][:140]))
            for e in err[:3]:
                say("   TROUBLE %s %s" % (datetime.fromtimestamp(e["timestamp"] / 1000, timezone.utc).strftime("%m-%d %H:%M"), re.sub(r"\s+", " ", e["message"])[:220]))
            check(not err, "%s: no timeout, error or unreadable bank since go-live" % fn)
            due = last_due(hour, minute)
            if due:
                own = [t for t in times if abs((t - due).total_seconds()) <= 600 + 900]
                check(bool(own), "%s ran at its own time %s (%s)" % (fn, due.strftime("%m-%d %H:%M"), [t.strftime("%H:%M:%S") for t in own][:3]))
            else:
                say("   its first own run (%02d:%02d UTC) has not come yet" % (hour, minute))
            if fn != "cftc-futures-positioning-agent":        # the agent also answers its public address whenever it is asked
                many = {d: n for d, n in per_day.items() if n > 1}
                check(not many, "%s: at most one run a day%s" % (fn, "" if not many else ": %s" % many))

        r.section("3. What they wrote")
        manifest = get("data/warm/cftc/history/manifest.json")
        run = manifest.get("run") or {}
        say("bank: %s" % json.dumps({k: manifest.get(k) for k in ("version", "phase", "generated_at", "newest_report", "years_missing", "reports_agree_on_newest", "markets_index")})[:700])
        say("   its last run: %s" % json.dumps({k: run.get(k) for k in ("at", "seconds", "planned", "pulled", "unchanged", "failed", "retried", "not_reached")})[:500])
        check(manifest.get("version") == "2.1.0" and manifest.get("phase") == "STEADY" and len(manifest.get("reports") or {}) == 6 and not run.get("failed")
              and (manifest.get("markets_index") or {}).get("years_pending") == 0, "the bank is whole: six reports, the index complete, its last run failed on nothing")
        newest = manifest.get("newest_report")

        def fresh(stamp, hour, minute, what):
            due = last_due(hour, minute)
            if not due:
                say("   %s: written %s (before its first own run)" % (what, stamp))
                return
            try:
                at = datetime.fromisoformat(str(stamp).replace("Z", "+00:00"))
                if at.tzinfo is None:
                    at = at.replace(tzinfo=timezone.utc)
            except ValueError:
                at = None
            check(bool(at) and at >= due - timedelta(minutes=2), "%s was written by its own run of %s (%s)" % (what, due.strftime("%m-%d %H:%M"), stamp))
        cache = get("data/cftc-all-cache.json")
        dates = sorted({(v.get("current") or {}).get("report_date") for v in (cache.get("data") or {}).values()})
        check(bool(cache.get("read_from")) and cache.get("contracts") == 29 and dates == [newest], "the agent's cache: 29 contracts from the bank, all on %s (%s)" % (dates, cache.get("read_from")))
        fresh(cache.get("cached_at"), 21, 57, "the agent's cache")
        crypto = get("data/crypto-cot.json")
        btc = crypto.get("btc") or {}
        check(crypto.get("version") == "1.1" and btc.get("report_date") == newest and "_err" not in btc and "_err" not in (crypto.get("eth") or {}),
              "crypto COT: version %s, Bitcoin report %s, asset managers %s (%s percentile), leveraged funds %s" % (
                  crypto.get("version"), btc.get("report_date"), (btc.get("asset_mgr") or {}).get("net"), (btc.get("asset_mgr") or {}).get("net_pctile_3y"), (btc.get("lev_funds") or {}).get("net"))
              ) if last_due(21, 59) else say("   crypto COT: version %s, written %s - its first own run on the bank has not come yet" % (crypto.get("version"), crypto.get("generated_at")))
        fresh(crypto.get("generated_at"), 21, 59, "the crypto COT document")
        feed = get("data/cot-feed.json")
        by_date, by_set = {}, {}
        for v in (feed.get("prices") or {}).values():
            by_date[v.get("asof")] = by_date.get(v.get("asof"), 0) + 1
            by_set[v.get("ds")] = by_set.get(v.get("ds"), 0) + 1
        if last_due(22, 4):
            check(feed.get("marker") == "cot-feed v2.0 bank" and feed.get("resolved", 0) >= 250 and by_date.get(newest, 0) >= 190,
                  "the COT feed: %s, %s of %s series resolved in %s s; by report date %s; by data set %s" % (feed.get("marker"), feed.get("resolved"), feed.get("wanted"), feed.get("elapsed_s"), by_date, by_set))
        else:
            say("   COT feed: %s, written %s - its first own run on the bank has not come yet" % (feed.get("marker"), feed.get("generated_at")))
        fresh(feed.get("generated_at"), 22, 4, "the COT feed's document")
        tracker = get("screener/cot-latest.json")
        if last_due(22, 6):
            check("bank" in (tracker.get("source") or "") and tracker.get("n_contracts") == 61 and tracker.get("latest_report_date") == newest,
                  "the COT tracker: %s contracts, newest report %s, %s; extremes long %s, short %s" % (tracker.get("n_contracts"), tracker.get("latest_report_date"), tracker.get("source"),
                                                                                                 (tracker.get("summary") or {}).get("extreme_long_count"), (tracker.get("summary") or {}).get("extreme_short_count")))
        else:
            say("   COT tracker: written %s%s - its first own run on the bank has not come yet" % (tracker.get("generated_at"), ", from the bank" if tracker.get("source") else ", from the vendor's copy"))
        fresh(tracker.get("generated_at"), 22, 6, "the COT tracker's document")
        desk, v2 = get("data/cot-desk.json"), get("cot/extremes/current.json")
        statuses = {}
        for row in v2.get("contracts") or []:
            statuses[row.get("status")] = statuses.get(row.get("status"), 0) + 1
        nxt = desk.get("next_report") or {}
        check(desk.get("version") == "3.1.0" and desk.get("report_date") == newest, "the COT desk: %s on the report of %s (%s days old, current for %s); next due %s; the first publication %s, notification %s; the engine's record of a sent report: %s" % (
            desk.get("version"), desk.get("report_date"), desk.get("report_age_days"), nxt.get("current_for_days"), nxt.get("due"), statuses, v2.get("notification_status"),
            (get("data/cot-desk/state.json") or {}).get("alerted_report")))
        fresh(desk.get("generated_at"), 22, 10, "the COT desk's document")
        deep = get("data/cftc-deep-view.json")
        say("   deep view: written %s, state %s, %s contracts with z-scores (it has levels only: the agent's cache holds eight weeks, its z-scores need twelve)" % (
            deep.get("generated_at"), deep.get("state"), deep.get("n_contracts_analyzed")))
        fresh(deep.get("generated_at"), 22, 12, "the deep view's document")

        r.section("4. Has the next report arrived")
        say("the bank's newest report: %s; the desk says the next is due %s%s" % (newest, nxt.get("due"), " (moved by %s)" % ", ".join(nxt["moved_by"]) if nxt.get("moved_by") else ""))
        r.kv(failed_checks=len(fails), newest_report=newest)
        if fails:
            r.fail("%d checks failed" % len(fails))
            raise SystemExit(1)
        r.ok("read-only: nothing written, nothing invoked")


if __name__ == "__main__":
    main()
