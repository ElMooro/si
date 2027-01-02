"""ops 7981 - READ-ONLY: why the weekday option-chain research chain stopped writing (daily health run, 2026-12-15).

ops 7980 (this morning's health status) found data/option-population-research.json and data/dealer-gex.json 7.6 d old
(justhodl-dealer-gex, cron 20:35 UTC MON-FRI: five weekday slots without a publish since Dec 7) and the polygon-options-flow
outputs 112 h old (justhodl-polygon-options-flow, cron 19:15 UTC MON-FRI: Dec 11 and Dec 14 did not write), plus
data/congress-party-map.json 7.9 d old (justhodl-political-stocks, daily 14 UTC). Earlier health runs filed dealer-gex
under "the weekly set"; its config says weekday-daily. The stand-in's note (massive_standin 1.8.0): when the switch says
Massive is off, an option chain is answered HTTP 403.

This op reads, and changes nothing: the live switch data/warm/polygon-full/_switch.json, each schedule rule's state, and
the last eight days of REPORT / ERROR / Traceback / 403 lines of the three functions' log groups (bounded). Held engines
are not invoked; nothing is invoked at all.
"""
from datetime import datetime, timedelta, timezone
from pathlib import Path
import json
import re
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
REGION = "us-east-1"
LIVE = "justhodl-dashboard-live"
SWITCH = "data/warm/polygon-full/_switch.json"
FUNCS = {
    "justhodl-polygon-options-flow": ("justhodl-polygon-options-flow-hourly", ["data/polygon-options-flow.json", "data/option-flow-research.json"]),
    "justhodl-dealer-gex": ("justhodl-dealer-gex-sched", ["data/dealer-gex.json", "data/option-population-research.json"]),
    "justhodl-political-stocks": ("political-stocks-daily", ["data/congress-party-map.json", "data/political-stocks.json"]),
}
SINCE_DAYS = 8
MAX_LINES = 60
SECRET_KV = re.compile(r"(?i)\b(api[_-]?key|apikey|access[_-]?key|token|secret|password|passwd|authorization|signature|key)(\s*[=:]\s*|%3D)[^\s&\"',}]+")
LONG_TOKEN = re.compile(r"[A-Za-z0-9_\-+/=]{28,}")


def redact(line):
    line = SECRET_KV.sub(lambda m: m.group(1) + m.group(2) + "***", str(line))
    return LONG_TOKEN.sub(lambda m: m.group(0) if ("-" in m.group(0) or "_" in m.group(0)) and not any(c.isdigit() for c in m.group(0)) else "***", line)


def selftest():
    assert "***" in redact("apiKey=ABCDEFGH12345678")
    assert "justhodl-dealer-gex-sched" in redact("rule justhodl-dealer-gex-sched ENABLED")


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report

    selftest()
    cfg = Config(retries={"max_attempts": 6, "mode": "standard"}, connect_timeout=10, read_timeout=60)
    s3 = boto3.client("s3", region_name=REGION, config=cfg)
    logs = boto3.client("logs", region_name=REGION, config=cfg)
    events = boto3.client("events", region_name=REGION, config=cfg)
    now = datetime.now(timezone.utc)
    since = now - timedelta(days=SINCE_DAYS)
    facts = {}

    with report("ops_7981_options_chain_silence_read") as r:
        r.heading("ops 7981 - option-chain research chain silence (polygon-options-flow / dealer-gex) + congress-party-map; read-only")

        r.section("A. the stand-in switch")
        try:
            o = s3.get_object(Bucket=LIVE, Key=SWITCH)
            sw = json.loads(o["Body"].read() or b"{}")
            r.log("%s (%s): %s" % (SWITCH, o["LastModified"].strftime("%Y-%m-%d %H:%M UTC"), redact(json.dumps(sw, sort_keys=True))[:600]))
            facts["massive"] = sw.get("massive")
            facts["modes"] = json.dumps(sw.get("modes") or {})[:200]
        except Exception as exc:  # noqa: BLE001
            r.warn("switch unreadable: %s: %s" % (type(exc).__name__, redact(str(exc))[:160]))

        for fn, (rule, keys) in FUNCS.items():
            r.section("B. %s" % fn)
            for k in keys:
                try:
                    h = s3.head_object(Bucket=LIVE, Key=k)
                    r.log("output %s: %s (%.1f d old, %d B)" % (k, h["LastModified"].strftime("%Y-%m-%d %H:%M UTC"), (now - h["LastModified"]).total_seconds() / 86400, h["ContentLength"]))
                except Exception:  # noqa: BLE001
                    r.log("output %s: missing" % k)
            try:
                d = events.describe_rule(Name=rule)
                r.log("rule %s: %s | %s" % (rule, d.get("State"), d.get("ScheduleExpression")))
                facts[fn.replace("justhodl-", "") + "_rule"] = "%s %s" % (d.get("State"), d.get("ScheduleExpression"))
                if d.get("State") != "ENABLED":
                    r.warn("rule %s is %s" % (rule, d.get("State")))
            except Exception as exc:  # noqa: BLE001
                r.warn("rule %s: %s: %s" % (rule, type(exc).__name__, redact(str(exc))[:160]))
            grp = "/aws/lambda/" + fn
            kw = dict(logGroupName=grp, startTime=int(since.timestamp() * 1000),
                      filterPattern='?REPORT ?Traceback ?ERROR ?"403" ?"timed out" ?Error ?"Task timed out"')
            n_report, n_err, lines, last_report = 0, 0, [], None
            try:
                while True:
                    o = logs.filter_log_events(**kw)
                    for e in o.get("events", []):
                        m = e["message"].strip()
                        t = time.strftime("%m-%d %H:%M:%S", time.gmtime(e["timestamp"] / 1000))
                        if m.startswith("REPORT"):
                            n_report += 1
                            parts = [p.strip() for p in m.split("\t") if p.strip().startswith(("Duration", "Max Memory", "Status", "Error"))]
                            last_report = "%s %s" % (t, " | ".join(parts))
                            if len(lines) < MAX_LINES:
                                lines.append(last_report)
                        else:
                            n_err += 1
                            if len(lines) < MAX_LINES:
                                lines.append("%s %s" % (t, redact(m)[:360]))
                    if not o.get("nextToken"):
                        break
                    kw["nextToken"] = o["nextToken"]
                r.log("log group %s since %s: %d REPORT lines, %d error-ish lines" % (grp, since.strftime("%m-%d"), n_report, n_err))
                for ln in lines:
                    (r.warn if ("Traceback" in ln or "403" in ln or "Error" in ln or "timed out" in ln) else r.log)("  " + ln)
                if n_report == 0:
                    r.warn("%s: no invocation in %d days although its rule is scheduled" % (fn, SINCE_DAYS))
                facts[fn.replace("justhodl-", "") + "_reports_8d"] = n_report
                facts[fn.replace("justhodl-", "") + "_errorish_8d"] = n_err
                facts[fn.replace("justhodl-", "") + "_last_report"] = (last_report or "-")[:120]
            except Exception as exc:  # noqa: BLE001
                r.warn("log read %s: %s: %s" % (grp, type(exc).__name__, redact(str(exc))[:200]))

        r.section("C. summary")
        for k in sorted(facts):
            r.log("%s: %s" % (k, facts[k]))
        r.kv(**{k: str(v) for k, v in facts.items()})
        r.ok("read-only; nothing invoked or changed")
    sys.exit(0)


if __name__ == "__main__":
    if "--selftest" in sys.argv:
        selftest()
        print("selftest ok")
    else:
        main()
