"""ops 18424 (read only) - failing-engines task, Dec 29 brief: (1) justhodl-port-cargo's runs since Dec 28 12:00 UTC;
(2) the deploy lane's schedule guard (scripts/check_existing_schedule.py) run against the opportunity calibrator's corrected
config.json, so the next deploy passes; (3) errors since Dec 26 of the engines behind the Dec 29 freshness notice. Nothing is
invoked or changed."""
from pathlib import Path
import json
import re
import sys
import time
from datetime import datetime, timezone

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "aws" / "ops"), str(ROOT / "aws" / "shared"), str(ROOT / "scripts")]
CUT = re.compile(r"(https?://[^\s?'\"]+)\?[^\s'\"]*")


def ms(*a):
    return int(datetime(*a, tzinfo=timezone.utc).timestamp() * 1000)


def ev(logs, fn, start, pattern):
    try:
        return logs.filter_log_events(logGroupName="/aws/lambda/" + fn, startTime=start, limit=300, filterPattern=pattern).get("events") or []
    except Exception as e:  # noqa: BLE001
        return [{"timestamp": start, "message": "log read: " + type(e).__name__}]


def t(e):
    return time.strftime("%m-%d %H:%M", time.gmtime(e["timestamp"] / 1000))


def main():
    import boto3
    from ops_report import report
    import check_existing_schedule as G
    logs = boto3.client("logs", region_name="us-east-1")
    lam = boto3.client("lambda", region_name="us-east-1")
    with report("ops_18424_dec29_checks") as r:
        r.heading("ops 18424 - port cargo, calibrator schedule guard, freshness engines")
        r.section("port cargo since Dec 28 12:00 UTC")
        for e in ev(logs, "justhodl-port-cargo", ms(2026, 12, 28, 12), '?REPORT ?"[ERROR]" ?"provider error" ?"quota throttle" ?published ?Published'):
            m = CUT.sub(r"\1?...", e["message"].strip()).replace("\n", " | ")
            if m.startswith("REPORT"):
                d = re.search(r"Duration: ([\d.]+) ms", m)
                m = "REPORT %ss%s" % (round(float(d.group(1)) / 1000) if d else "?", " ERROR" if "Status: error" in m else "")
            r.log("%s %s" % (t(e), m[:300]))
        r.section("calibrator schedule guard")
        cfg = json.loads((ROOT / "aws/lambdas/justhodl-opportunity-calibrator/config.json").read_text())
        cfg["schedule"] = {"rule_name": "opportunity-calibrator-daily-resurrected", "cron": "cron(20 14 * * ? *)"}   # the correction to be committed
        arn = lam.get_function_configuration(FunctionName="justhodl-opportunity-calibrator")["FunctionArn"]
        try:
            out = G.check(cfg, arn, boto3.client("events", region_name="us-east-1"), boto3.client("scheduler", region_name="us-east-1"))
            r.ok("guard passes: %s" % str(out)[:200])
        except Exception as e:  # noqa: BLE001
            r.warn("guard: %s %s" % (type(e).__name__, str(e)[:200]))
        r.section("freshness notice engines, errors since Dec 26")
        for fn in ("justhodl-ici-flows", "justhodl-repo", "justhodl-data-library", "justhodl-katlin", "justhodl-usgov-direct", "justhodl-theme-classifier"):
            bad = ev(logs, fn, ms(2026, 12, 26), '?"[ERROR]" ?"Task timed out" ?Traceback')
            runs = [e for e in ev(logs, fn, ms(2026, 12, 26), "REPORT")]
            r.log("%s errors=%d runs=%d last_run=%s%s" % (fn, len(bad), len(runs), t(runs[-1]) if runs else "-",
                                                          (" first error " + t(bad[0]) + ": " + CUT.sub(r"\1?...", bad[0]["message"].strip()).replace("\n", " | ")[:300]) if bad else ""))


if __name__ == "__main__":
    main()
