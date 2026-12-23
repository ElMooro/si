"""ops 15810 - READ-ONLY: owners behind today's freshness findings (daily health run 2026-12-23, Wednesday).

ops 15809 (11:17 UTC) found 28 silent engines (all outputs 54 h - 7 d; Tue Dec 22: 21). Of the seven newcomers that carry a
DAILY schedule in config/schedule-manifest.json, four have not written for 57-72 h: justhodl-portwatch (cron 11:20 daily, 72 h),
justhodl-trade-map (13:10 daily, 70 h), nasdaq-datalink-agent (12:30 daily, 58 h), justhodl-te-feed (rate 24 h, 57 h); plus
justhodl-equity-ftd (MON,THU 15:10; 140 h - its Monday slot did not write) and justhodl-capital-inflows-countries (daily 23:41,
"writes only when that file changed"; data/capital-inflows-countries.json crossed 7 d today). The Sunday weeklies (xbrl-fundamentals,
spx-history, the calibrators, gsi-horizons, signal-orthogonality, provider-window-sentinel, ma-target-predictor) and the Saturday
set are on their own cadence. etf-census / fi-census crossed 7 d by design (cron 2nd / 16th, next Jan 2); the early-warning
china-fx / machinery-orders series are write-on-change under a daily owner (ops 13207's reading).

For each owner (ops 15408 pattern): 14 days of invocations / errors / throttles, configuration (env var NAMES only - never
values), EventBridge Scheduler schedules AND classic EventBridge rules by name prefix, the newest log stream's kept lines
(redacted); plus the ages of the owners' declared keys. Nothing is invoked, released, retimed, written or deleted.
"""
from datetime import datetime, timedelta, timezone
from pathlib import Path
import json
import re
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))

REGION = "us-east-1"
LIVE = "justhodl-dashboard-live"
ENGINES = ["justhodl-portwatch", "justhodl-trade-map", "nasdaq-datalink-agent", "justhodl-te-feed", "justhodl-equity-ftd", "justhodl-capital-inflows-countries"]
OTHER_KEYS = ["data/capital-inflows-countries.json", "data/equity-ftd.json", "data/portwatch.json", "data/warm/portwatch/history/daily-rows.json.gz", "data/te-feed.json", "data/trade-map.json", "data/nasdaq-datalink.json"]
KEEP = re.compile(r"(?i)\bDONE\b|UNCHANGED|ERROR|ERR |EXC |Traceback|Task timed out|SKIP|skipp|nothing to|no change|wrote|written|Runtime exited|MemoryError|40[0-9]|429|5[0-9][0-9] |\[interpreter\]|not_found|deprecat|model")
SECRET_KV = re.compile(r"(?i)\b(api[_-]?key|apikey|access[_-]?key|token|secret|password|passwd|authorization|signature|key)(\s*[=:]\s*|%3D)[^\s&\"',}]+")
LONG_TOKEN = re.compile(r"[A-Za-z0-9_\-+/=]{28,}")


def redact(line):
    line = SECRET_KV.sub(lambda m: m.group(1) + m.group(2) + "***", str(line))
    return LONG_TOKEN.sub(lambda m: m.group(0) if ("-" in m.group(0) or "_" in m.group(0)) and not any(c.isdigit() for c in m.group(0)) else "***", line)


def selftest():
    assert "***" in redact("api_key=ABCDEFGH12345") and "justhodl-portwatch" in redact("fn justhodl-portwatch ok")
    assert KEEP.search("bank-funding: ERR HTTP Error 503") and not KEEP.search("START RequestId")
    assert redact("x=" + "A1" * 20).endswith("***")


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
    s3 = boto3.client("s3", region_name=REGION, config=cfg)
    now = datetime.now(timezone.utc)
    start = (now - timedelta(days=14)).replace(hour=0, minute=0, second=0, microsecond=0)
    facts = {}

    def daily(fn, metric, stat):
        resp = cw.get_metric_statistics(Namespace="AWS/Lambda", MetricName=metric, Dimensions=[{"Name": "FunctionName", "Value": fn}],
                                        StartTime=start, EndTime=now, Period=86400, Statistics=[stat])
        return {d["Timestamp"].strftime("%m-%d"): d[stat] for d in resp.get("Datapoints") or []}

    def age_h(key):
        try:
            h = s3.head_object(Bucket=LIVE, Key=key)
            return (now - h["LastModified"]).total_seconds() / 3600
        except Exception:  # noqa: BLE001 - a missing object is a finding
            return None

    with report("ops_15810_freshness_owners_diagnosis") as r:
        r.heading("ops 15810 - owners behind the Dec 23 freshness findings: portwatch (72 h), trade-map (70 h), nasdaq-datalink-agent (58 h), te-feed (57 h), "
                  "equity-ftd (140 h), capital-inflows-countries (7.5 d); metrics, schedules, rules, log tails; read-only)")

        r.section("B. the owners' declared keys: ages")
        for key in OTHER_KEYS:
            a = age_h(key)
            r.log("%s: %s" % (key, "MISSING" if a is None else "%.1f h (%.1f d)" % (a, a / 24)))

        r.section("C. owners: 14-day metrics, configuration, schedule, newest log stream")
        verdicts = {}
        for fn in ENGINES:
            r.log("---- %s" % fn)
            try:
                inv, err, thr, dur = daily(fn, "Invocations", "Sum"), daily(fn, "Errors", "Sum"), daily(fn, "Throttles", "Sum"), daily(fn, "Duration", "Maximum")
            except Exception as exc:  # noqa: BLE001
                r.warn("%s metrics: %s: %s" % (fn, type(exc).__name__, redact(str(exc))[:160]))
                continue
            days = sorted(set(inv) | set(err) | set(thr))
            r.log("daily inv/err/thr (max duration s): " + (", ".join(
                "%s %d/%d/%d (%.0fs)" % (d, inv.get(d, 0), err.get(d, 0), thr.get(d, 0), (dur.get(d, 0) or 0) / 1000) for d in days) or "no datapoints in 14 days"))
            t_inv, t_err, t_thr = sum(inv.values()), sum(err.values()), sum(thr.values())
            last_day = max(days) if days else None
            rc = None
            try:
                conf = lam.get_function_configuration(FunctionName=fn)
                rc = lam.get_function_concurrency(FunctionName=fn).get("ReservedConcurrentExecutions")
                layers = [l.get("Arn", "").rsplit(":", 2)[-2:] for l in conf.get("Layers") or []]
                env_names = sorted((conf.get("Environment") or {}).get("Variables") or {})
                r.log("config: last modified %s | runtime %s | timeout %ss | memory %s MB | reserved concurrency %s | state %s | layers %s | env var names %s" % (
                    conf.get("LastModified"), conf.get("Runtime"), conf.get("Timeout"), conf.get("MemorySize"), rc, conf.get("State"), layers, env_names))
            except Exception as exc:  # noqa: BLE001
                r.warn("%s configuration: %s: %s" % (fn, type(exc).__name__, redact(str(exc))[:160]))
            try:
                scheds = []
                for s in sch.list_schedules(NamePrefix=fn).get("Schedules") or []:
                    full = sch.get_schedule(Name=s["Name"], GroupName=s.get("GroupName", "default"))
                    scheds.append("%s %s %s" % (s["Name"], full.get("State"), full.get("ScheduleExpression")))
                r.log("eventbridge schedules (%d): %s" % (len(scheds), "; ".join(scheds) or "none by this name prefix"))
            except Exception as exc:  # noqa: BLE001
                r.warn("%s schedules: %s: %s" % (fn, type(exc).__name__, redact(str(exc))[:160]))
            try:
                ev = boto3.client("events", region_name=REGION, config=cfg)
                rules = []
                for pfx in (fn, fn.replace("justhodl-", "")):
                    for rule in ev.list_rules(NamePrefix=pfx).get("Rules") or []:
                        rules.append("%s %s %s" % (rule["Name"], rule.get("State"), rule.get("ScheduleExpression") or "(event pattern)"))
                r.log("eventbridge rules (%d): %s" % (len(rules), "; ".join(sorted(set(rules))) or "none by these name prefixes"))
            except Exception as exc:  # noqa: BLE001
                r.warn("%s rules: %s: %s" % (fn, type(exc).__name__, redact(str(exc))[:160]))
            try:
                streams = logs.describe_log_streams(logGroupName="/aws/lambda/" + fn, orderBy="LastEventTime", descending=True, limit=1).get("logStreams") or []
                if streams:
                    st = streams[0]
                    last_evt = datetime.fromtimestamp((st.get("lastEventTimestamp") or 0) / 1000, tz=timezone.utc)
                    r.log("newest log stream: last event %s (%.1f h ago)" % (last_evt.isoformat(timespec="minutes"), (now - last_evt).total_seconds() / 3600))
                    evs = logs.get_log_events(logGroupName="/aws/lambda/" + fn, logStreamName=st["logStreamName"], limit=300, startFromHead=False).get("events") or []
                    kept = [redact(e["message"].strip())[:240] for e in evs if KEEP.search(e.get("message") or "")]
                    for line in kept[-10:]:
                        r.log("  | " + line)
                    if not kept:
                        r.log("  (no DONE / UNCHANGED / ERROR line among the last %d events)" % len(evs))
                else:
                    r.log("no log streams")
            except Exception as exc:  # noqa: BLE001
                r.warn("%s logs: %s: %s" % (fn, type(exc).__name__, redact(str(exc))[:160]))
            if t_inv == 0 and fn == "justhodl-ici-flows":
                v = "SWITCHED OFF (0 invocations; config/retired-engines.json) - so data/ici-flows.json is written by another engine; expected"
            elif t_inv == 0:
                v = "NOT RUNNING (0 invocations in 14 days)"
            elif t_err and t_err >= 0.5 * t_inv:
                v = "RUNNING AND FAILING (%d errors of %d invocations)" % (t_err, t_inv)
            elif t_thr and t_thr >= t_inv:
                v = "THROTTLED (%d throttles vs %d invocations; reserved concurrency %s)" % (t_thr, t_inv, rc)
            else:
                v = "RUNNING, NOT REWRITING (%d invocations, %d errors; last ran %s) - a by-design skip, an unchanged source, or a silent in-handler error" % (t_inv, t_err, last_day)
            verdicts[fn] = v
            (r.warn if "FAILING" in v or "NOT RUNNING" in v or "THROTTLED" in v else r.log)("verdict: " + v)
            facts[fn.replace("justhodl-", "")] = v.split(" (")[0]

        r.section("D. summary")
        for k in sorted(facts):
            r.log("%s: %s" % (k, facts[k]))
        r.kv(**{k: str(v) for k, v in facts.items()})
        r.ok("owners behind the Dec 23 freshness findings read; nothing changed: %s" % "; ".join("%s %s" % (k.replace("justhodl-", ""), v.split(" (")[0]) for k, v in verdicts.items()))
    sys.exit(0)


if __name__ == "__main__":
    if "--selftest" in sys.argv:
        selftest()
        print("selftest ok")
    else:
        main()
