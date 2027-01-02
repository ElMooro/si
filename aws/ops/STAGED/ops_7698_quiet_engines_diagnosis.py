"""ops 7698 - READ-ONLY: why 13 engines' outputs crossed the 7-day line since the Dec 7 health run (ops 7697 section D).

ops 7697 (2026-12-13 11:19 UTC) found 34 declared outputs 7-13 days old that were under 7 days at the Dec 7 run. Their
owners (engine-manifest.json): justhodl-fund-owners (daily 23:52 UTC by config.json, output 12.5 d), fundamental-census
(12.2 d), warroom-weights (12.2 d), brain-sync (12.1 d), world-data (daily 04:40 UTC, 11.3 d; it prints UNCHANGED when
nothing moved), etf-census / fi-census (11.2 d), credit-before-equity history/evidence (daily 22:35 UTC, 10.5 d),
damodaran equity-risk-premium (12.5 d), equity-ftd (12.8 d), cryptoquant btc/eth history (10.6 d; HTTP 402 since Nov 25),
13f-book security master (7.8 d), factor-decomposition cache (7.2 d). On Dec 7 the health run listed fund-owners,
warroom-weights, brain-sync, world-data and the censuses as "the weekly set" at ~166 h - so either they write weekly and
skipped a week, or they run daily and have been failing / skipping since ~Dec 1.

The cadence sentinel reads 891 triggers checked, 0 violators (so the schedules fire). This op tells running-and-failing
from running-and-not-writing from not-running, per engine, from CloudWatch alone:
  A. per engine, 14 days of daily Invocations / Errors / Throttles / Duration (CloudWatch Lambda metrics);
  B. reserved concurrency and last-modified of the function (get_function_concurrency / get_function_configuration);
  C. the EventBridge schedule(s) named for the engine (list_schedules by name prefix: state, expression);
  D. the newest log stream's last events, filtered to DONE / UNCHANGED / ERROR / Traceback / Task timed out lines,
     redacted, 200 chars each, at most 6 per engine.
Nothing is invoked, released, retimed or written. Held engines are not in this set.
"""
from datetime import datetime, timedelta, timezone
from pathlib import Path
import json
import re
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))

REGION = "us-east-1"
ENGINES = [
    "justhodl-fund-owners", "justhodl-fundamental-census", "justhodl-warroom-weights", "justhodl-brain-sync", "justhodl-world-data",
    "justhodl-etf-census", "justhodl-fi-census", "justhodl-credit-before-equity", "justhodl-damodaran", "justhodl-equity-ftd",
    "justhodl-cryptoquant", "justhodl-13f-book", "justhodl-factor-decomposition",
]
KEEP = re.compile(r"(?i)\bDONE\b|UNCHANGED|ERROR|Traceback|Task timed out|SKIP|skipp|nothing to|no change|wrote|written|Runtime exited|MemoryError|402|429|403")
SECRET_KV = re.compile(r"(?i)\b(api[_-]?key|apikey|access[_-]?key|token|secret|password|passwd|authorization|signature|key)(\s*[=:]\s*|%3D)[^\s&\"',}]+")
LONG_TOKEN = re.compile(r"[A-Za-z0-9_\-+/=]{28,}")


def redact(line):
    line = SECRET_KV.sub(lambda m: m.group(1) + m.group(2) + "***", str(line))
    return LONG_TOKEN.sub(lambda m: m.group(0) if ("-" in m.group(0) or "_" in m.group(0)) and not any(c.isdigit() for c in m.group(0)) else "***", line)


def selftest():
    assert "***" in redact("api_key=ABCDEFGH12345")
    assert KEEP.search("DONE {}") and KEEP.search("UNCHANGED x") and not KEEP.search("START RequestId")


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report

    selftest()
    cfg = Config(retries={"max_attempts": 6, "mode": "standard"}, connect_timeout=10, read_timeout=60)
    cw = boto3.client("cloudwatch", region_name=REGION, config=cfg)
    lam = boto3.client("lambda", region_name=REGION, config=cfg)
    logs = boto3.client("logs", region_name=REGION, config=cfg)
    sch = boto3.client("scheduler", region_name=REGION, config=cfg)
    now = datetime.now(timezone.utc)
    start = (now - timedelta(days=14)).replace(hour=0, minute=0, second=0, microsecond=0)
    facts = {}

    def daily(fn, metric, stat):
        resp = cw.get_metric_statistics(Namespace="AWS/Lambda", MetricName=metric, Dimensions=[{"Name": "FunctionName", "Value": fn}],
                                        StartTime=start, EndTime=now, Period=86400, Statistics=[stat])
        return {d["Timestamp"].strftime("%m-%d"): d[stat] for d in resp.get("Datapoints") or []}

    with report("ops_7698_quiet_engines_diagnosis") as r:
        r.heading("ops 7698 - why 13 engines' outputs crossed the 7-day line since Dec 7 (CloudWatch metrics, schedules, log tails; read-only)")
        verdicts = {}
        for fn in ENGINES:
            r.section(fn)
            try:
                inv, err, thr, dur = daily(fn, "Invocations", "Sum"), daily(fn, "Errors", "Sum"), daily(fn, "Throttles", "Sum"), daily(fn, "Duration", "Maximum")
            except Exception as exc:  # noqa: BLE001
                r.warn("metrics: %s: %s" % (type(exc).__name__, redact(str(exc))[:160]))
                continue
            days = sorted(set(inv) | set(err) | set(thr))
            r.log("daily inv/err/thr (max duration s): " + ", ".join(
                "%s %d/%d/%d (%.0fs)" % (d, inv.get(d, 0), err.get(d, 0), thr.get(d, 0), (dur.get(d, 0) or 0) / 1000) for d in days) or "no datapoints in 14 days")
            t_inv, t_err, t_thr = sum(inv.values()), sum(err.values()), sum(thr.values())
            last_day = max(days) if days else None
            try:
                conf = lam.get_function_configuration(FunctionName=fn)
                rc = lam.get_function_concurrency(FunctionName=fn).get("ReservedConcurrentExecutions")
                r.log("config: last modified %s | timeout %ss | memory %s MB | reserved concurrency %s | state %s" % (
                    conf.get("LastModified"), conf.get("Timeout"), conf.get("MemorySize"), rc, conf.get("State")))
            except Exception as exc:  # noqa: BLE001
                rc = None
                r.warn("configuration: %s: %s" % (type(exc).__name__, redact(str(exc))[:160]))
            try:
                scheds = []
                for s in sch.list_schedules(NamePrefix=fn).get("Schedules") or []:
                    full = sch.get_schedule(Name=s["Name"], GroupName=s.get("GroupName", "default"))
                    scheds.append("%s %s %s" % (s["Name"], full.get("State"), full.get("ScheduleExpression")))
                r.log("eventbridge schedules (%d): %s" % (len(scheds), "; ".join(scheds) or "none by this name prefix"))
            except Exception as exc:  # noqa: BLE001
                scheds = []
                r.warn("schedules: %s: %s" % (type(exc).__name__, redact(str(exc))[:160]))
            try:
                streams = logs.describe_log_streams(logGroupName="/aws/lambda/" + fn, orderBy="LastEventTime", descending=True, limit=1).get("logStreams") or []
                if streams:
                    st = streams[0]
                    last_evt = datetime.fromtimestamp((st.get("lastEventTimestamp") or 0) / 1000, tz=timezone.utc)
                    r.log("newest log stream: last event %s (%.1f h ago)" % (last_evt.isoformat(timespec="minutes"), (now - last_evt).total_seconds() / 3600))
                    evs = logs.get_log_events(logGroupName="/aws/lambda/" + fn, logStreamName=st["logStreamName"], limit=200, startFromHead=False).get("events") or []
                    kept = [redact(e["message"].strip())[:200] for e in evs if KEEP.search(e.get("message") or "")]
                    for line in kept[-6:]:
                        r.log("  | " + line)
                    if not kept:
                        r.log("  (no DONE / UNCHANGED / ERROR line among the last %d events)" % len(evs))
                else:
                    r.log("no log streams")
            except Exception as exc:  # noqa: BLE001
                r.warn("logs: %s: %s" % (type(exc).__name__, redact(str(exc))[:160]))
            if t_inv == 0:
                v = "NOT RUNNING (0 invocations in 14 days)"
            elif t_err and t_err >= 0.5 * t_inv:
                v = "RUNNING AND FAILING (%d errors of %d invocations)" % (t_err, t_inv)
            elif t_thr and t_thr >= t_inv:
                v = "THROTTLED (%d throttles vs %d invocations; reserved concurrency %s)" % (t_thr, t_inv, rc)
            else:
                v = "RUNNING, NOT REWRITING (%d invocations, %d errors; last ran %s) - a by-design skip or an unchanged-source path" % (t_inv, t_err, last_day)
            verdicts[fn] = v
            (r.warn if "FAILING" in v or "NOT RUNNING" in v or "THROTTLED" in v else r.log)("verdict: " + v)
            facts[fn.replace("justhodl-", "")] = v.split(" (")[0]

        r.section("summary")
        for fn, v in verdicts.items():
            r.log("%s: %s" % (fn.replace("justhodl-", ""), v))
        r.kv(**facts)
        bad = [fn for fn, v in verdicts.items() if "FAILING" in v or "NOT RUNNING" in v or "THROTTLED" in v]
        if bad:
            r.warn("%d engine(s) need a build session or Khalid: %s" % (len(bad), ", ".join(bad)))
        r.ok("read-only; nothing invoked, nothing changed")
    sys.exit(0)


if __name__ == "__main__":
    if "--selftest" in sys.argv:
        selftest()
        print("selftest ok")
    else:
        main()
