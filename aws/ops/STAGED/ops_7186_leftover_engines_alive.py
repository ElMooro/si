#!/usr/bin/env python3
"""ops 7186 - READ-ONLY: the engines whose Massive requests the warehouse does not answer yet - is each alive, when
did it last run, and does Massive already refuse it today?  (An engine that has not run in eight days, or that Massive
already refuses, loses nothing the day the account ends.)  Log lines are counted and their newest one shown with
keys and addresses masked.  Nothing is written; no function is invoked.
"""
from datetime import datetime, timedelta, timezone
from pathlib import Path
import re
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7186_leftover_engines_alive"
GROUPS = {
    "options (set aside by Khalid)": ["implied-prob", "liquidity-profile", "opex-calendar", "options-analytics", "options-flow", "options-flow-scanner", "options-gamma",
                                      "polygon-options-flow", "tail-risk", "vol-regime", "vol-surface", "options-bank"],
    "ETF Global": ["crypto-etf-flows", "etf-constituents", "etf-fund-flows", "etf-global-desk", "flow-lookthrough", "etf-universe"],
    "Benzinga and financials": ["benzinga-earnings", "estimate-revisions", "earnings-tracker"],
    "intraday bars": ["katlin", "tape-truth"],
    "no stand-in in the engine": ["narrative-density-tracker", "symdir", "signal-logger", "liquidity-inflection", "polygon-daily-snapshot", "fleet-monitor"],
    "the banks": ["polygon-full", "polygon-bank", "polygon-today", "tv-bars", "us-eod", "exchange-bars", "reference-shelf"],
}
_MASK = [(re.compile(r"(api_?key=|apikey=|token=|Bearer\s+)[^&\s\"']*", re.I), r"\1***"), (re.compile(r"[\w.+-]+\x40[\w-]+\.[\w.-]+"), "***")]
REFUSED = '?"HTTP Error 401" ?"HTTP Error 402" ?"HTTP Error 403" ?NOT_AUTHORIZED ?"HTTP_403" ?"status 403" ?"403 Forbidden"'


def clean(text):
    text = str(text)
    for pat, rep in _MASK:
        text = pat.sub(rep, text)
    return text


def main():
    import boto3
    from ops_report import report
    logs = boto3.client("logs", region_name="us-east-1")
    lam = boto3.client("lambda", region_name="us-east-1")
    with report(NAME) as r:
        say = lambda t: r.log(clean(t)[:1500])      # noqa: E731
        now = datetime.now(timezone.utc)
        since = int((now - timedelta(days=8)).timestamp() * 1000)
        r.heading("7186 - the leftover engines: alive, last run, refused already? (read-only), %s" % now.isoformat(timespec="minutes"))
        dead, refused_now = [], []
        for title, names in GROUPS.items():
            r.section(title)
            for short in names:
                fn = "justhodl-" + short
                try:
                    lam.get_function_configuration(FunctionName=fn)
                except Exception as e:              # noqa: BLE001
                    say("   %-28s no such function (%s)" % (short, type(e).__name__))
                    dead.append(short)
                    continue
                group = "/aws/lambda/" + fn
                try:
                    streams = logs.describe_log_streams(logGroupName=group, orderBy="LastEventTime", descending=True, limit=3).get("logStreams", [])
                except Exception as e:              # noqa: BLE001
                    say("   %-28s its log could not be read (%s)" % (short, type(e).__name__))
                    continue
                stamp = max([st.get("lastEventTimestamp") or st.get("lastIngestionTime") or 0 for st in streams] or [0])
                if stamp < since:
                    dead.append(short)
                    say("   %-28s no run in eight days (newest log line %s)" % (short, datetime.fromtimestamp(stamp / 1000.0, tz=timezone.utc).strftime("%Y-%m-%d") if stamp else "none"))
                    continue
                last = datetime.fromtimestamp(stamp / 1000.0, tz=timezone.utc)
                bad = []
                try:
                    for st in streams[:2]:
                        bad += logs.filter_log_events(logGroupName=group, logStreamNames=[st["logStreamName"]], filterPattern=REFUSED, limit=20).get("events", [])
                except Exception:                   # noqa: BLE001
                    pass
                line = "   %-28s newest log line %s" % (short, last.strftime("%m-%d %H:%M"))
                if bad:
                    refused_now.append(short)
                    line += "; %d refusal line(s) in its newest runs, newest: %s" % (len(bad), bad[-1]["message"].strip()[:170])
                say(line)
        say("no run in eight days or no such function: %s" % sorted(dead))
        say("already carrying refusal lines: %s" % sorted(refused_now))
        r.ok("read")
    return 0


if __name__ == "__main__":
    sys.exit(main())
