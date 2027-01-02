#!/usr/bin/env python3
"""ops 7196 - READ-ONLY: the buy desk ran at 05:04 UTC on 2026-12-03, minutes after its deploy and an hour after its
own 04:10 UTC run.  Who started it?  Its first log lines, the schedules that target it, and its recent starts.
Nothing is written; no function is invoked."""
from datetime import datetime, timedelta, timezone
from pathlib import Path
import json
import re
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7196_buy_desk_run_after_deploy_look"
FN = "justhodl-katlin"
_MASK = [(re.compile(r"(api_?key=|apikey=|token=|Bearer\s+)[^&\s\"']*", re.I), r"\1***"), (re.compile(r"[\w.+-]+\x40[\w-]+\.[\w.-]+"), "***")]


def clean(text):
    text = str(text)
    for pat, rep in _MASK:
        text = pat.sub(rep, text)
    return text


def main():
    import boto3
    from ops_report import report
    logs = boto3.client("logs", region_name="us-east-1")
    sch = boto3.client("scheduler", region_name="us-east-1")
    ct = boto3.client("cloudtrail", region_name="us-east-1")
    with report(NAME) as r:
        say = lambda t: r.log(clean(t)[:900])       # noqa: E731
        now = datetime.now(timezone.utc)
        r.heading("7196 - who started the buy desk at 05:04 UTC (read-only), %s" % now.isoformat(timespec="minutes"))
        group = "/aws/lambda/" + FN
        r.section("1. starts in the last three days")
        since = int((now - timedelta(days=3)).timestamp() * 1000)
        token, starts = None, []
        for _ in range(6):
            kw = dict(logGroupName=group, filterPattern="REPORT", startTime=since, limit=200)
            if token:
                kw["nextToken"] = token
            page = logs.filter_log_events(**kw)
            for e in page.get("events", []):
                m = re.search(r"Duration: ([\d.]+) ms", e["message"])
                starts.append((e["timestamp"], float(m.group(1)) / 1000.0 if m else 0))
            token = page.get("nextToken")
            if not token:
                break
        for ts, dur in sorted(starts):
            say("   ended %s UTC after %.0f s" % (datetime.fromtimestamp(ts / 1000.0, tz=timezone.utc).strftime("%m-%d %H:%M:%S"), dur))
        r.section("2. the first lines of the run that ended 05:07 UTC")
        a = int(datetime(2026, 12, 3, 5, 3, tzinfo=timezone.utc).timestamp() * 1000)
        ev = logs.filter_log_events(logGroupName=group, startTime=a, endTime=a + 5 * 60 * 1000, limit=40).get("events", [])
        for e in ev[:22]:
            say("   %s %s" % (datetime.fromtimestamp(e["timestamp"] / 1000.0, tz=timezone.utc).strftime("%H:%M:%S"), e["message"].strip()[:240]))
        r.section("3. the schedules that target it")
        try:
            token, hits = None, []
            while True:
                kw = dict(MaxResults=100)
                if token:
                    kw["NextToken"] = token
                page = sch.list_schedules(**kw)
                for s in page.get("Schedules", []):
                    if FN in str((s.get("Target") or {}).get("Arn")) or "katlin" in s.get("Name", ""):
                        hits.append(s["Name"])
                token = page.get("NextToken")
                if not token:
                    break
            for name in hits:
                d = sch.get_schedule(Name=name)
                say("   %s: %s %s, state %s, retries %s, window %s, input %s" % (name, d.get("ScheduleExpression"), d.get("ScheduleExpressionTimezone"), d.get("State"),
                                                                               ((d.get("Target") or {}).get("RetryPolicy") or {}), d.get("FlexibleTimeWindow"), str((d.get("Target") or {}).get("Input"))[:160]))
            if not hits:
                say("   no schedule names it directly")
        except Exception as e:                      # noqa: BLE001
            say("   schedules could not be read: %s" % type(e).__name__)
        r.section("4. who called Invoke (the trail keeps management events; data events only if they are recorded)")
        try:
            got = ct.lookup_events(LookupAttributes=[{"AttributeKey": "ResourceName", "AttributeValue": FN}], StartTime=now - timedelta(hours=3), MaxResults=30).get("Events", [])
            for e in got[:14]:
                detail = json.loads(e.get("CloudTrailEvent") or "{}")
                who = (detail.get("userIdentity") or {})
                say("   %s %s by %s (%s) via %s" % (e["EventTime"].strftime("%H:%M:%S"), e.get("EventName"), str(who.get("arn", "")).rsplit("/", 1)[-1][:60], who.get("type"), str(detail.get("userAgent"))[:50]))
            if not got:
                say("   nothing in the trail for it in three hours")
        except Exception as e:                      # noqa: BLE001
            say("   the trail could not be read: %s" % type(e).__name__)
        r.ok("read")
    return 0


if __name__ == "__main__":
    sys.exit(main())
