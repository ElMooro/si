#!/usr/bin/env python3
"""ops 7549 - read only: why the earnings desk (justhodl-earnings, data/earnings.json) stopped on 2026-08-18.

Checks the function, every EventBridge rule that targets it, its last log lines, and whether the FMP endpoints it uses still answer
with the function's own key (the key is never printed).  Nothing is invoked or written.
"""
from pathlib import Path
import json
import sys
import time
import urllib.error
import urllib.request

import boto3

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7549_earnings_desk_diagnosis"
FN = "justhodl-earnings"
S = "https://financialmodelingprep.com/stable"


def main():
    from ops_report import report
    lam = boto3.client("lambda", region_name="us-east-1")
    ev = boto3.client("events", region_name="us-east-1")
    logs = boto3.client("logs", region_name="us-east-1")
    with report(NAME) as r:
        r.heading("ops 7549 - earnings desk diagnosis (read only)")
        cfg = lam.get_function_configuration(FunctionName=FN)
        env = (cfg.get("Environment") or {}).get("Variables") or {}
        r.log("state %s, modified %s, env keys %s" % (cfg.get("State"), cfg.get("LastModified"), sorted(env)))
        arn = cfg["FunctionArn"]
        names = ev.list_rule_names_by_target(TargetArn=arn).get("RuleNames", [])
        for n in names:
            d = ev.describe_rule(Name=n)
            r.log("rule %s: %s %s" % (n, d.get("State"), d.get("ScheduleExpression")))
        if not names:
            r.log("no EventBridge rule targets the function")
        try:
            pol = json.loads(lam.get_policy(FunctionName=FN)["Policy"])
            r.log("invoke permissions: %s" % [s.get("Sid") for s in pol.get("Statement", [])])
        except Exception as e:  # noqa: BLE001
            r.log("no resource policy (%s)" % str(e)[:80])
        r.section("last log lines")
        try:
            st = logs.describe_log_streams(logGroupName="/aws/lambda/" + FN, orderBy="LastEventTime", descending=True, limit=2)
            for s in st.get("logStreams", []):
                r.log("stream %s last %s" % (s["logStreamName"], time.strftime("%Y-%m-%d %H:%M", time.gmtime(s.get("lastEventTimestamp", 0) / 1000))))
                evs = logs.get_log_events(logGroupName="/aws/lambda/" + FN, logStreamName=s["logStreamName"], limit=25, startFromHead=False)
                for e in evs.get("events", [])[-25:]:
                    r.log("  " + e["message"].strip()[:300])
        except Exception as e:  # noqa: BLE001
            r.log("logs: %s" % str(e)[:200])
        r.section("FMP endpoints with the function's key")
        key = env.get("FMP_KEY", "")
        if not key:
            r.fail("FMP_KEY is not set on the function")
        for label, path in (("calendar 7 days", "/earnings-calendar?from=2026-12-01&to=2026-12-07"),
                            ("calendar 35 days", "/earnings-calendar?from=2026-11-06&to=2026-12-11"),
                            ("transcript latest", "/earning-call-transcript-latest"),
                            ("transcript dates AAPL", "/earning-call-transcript-dates?symbol=AAPL")):
            url = S + path + ("&" if "?" in path else "?") + "apikey=" + key
            try:
                with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": "justhodl-earnings"}), timeout=50) as resp:
                    body = resp.read()
                d = json.loads(body)
                n = len(d) if isinstance(d, list) else None
                sample = d[0] if isinstance(d, list) and d else d
                withact = sum(1 for x in d if isinstance(x, dict) and x.get("epsActual") is not None) if isinstance(d, list) else None
                dates = sorted({str(x.get("date")) for x in d if isinstance(x, dict) and x.get("date")}) if isinstance(d, list) else []
                r.log("%s: %s rows, with EPS actual %s, dates %s..%s, sample %s" % (label, n, withact, dates[:1], dates[-1:], json.dumps(sample)[:300].replace(key, "<key>")))
            except urllib.error.HTTPError as e:
                r.log("%s: HTTP %s %s" % (label, e.code, e.read()[:200].decode("utf-8", "replace").replace(key, "<key>")))
            except Exception as e:  # noqa: BLE001
                r.log("%s: %s" % (label, str(e)[:200].replace(key, "<key>")))
            time.sleep(1)


if __name__ == "__main__":
    main()
