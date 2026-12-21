"""ops 13207 - READ-ONLY: why 10 outputs crossed the 7-day line since the Dec 20 health run (daily health run 2026-12-21).

ops 13206 (11:18 UTC) found 10 newly DEAD declared outputs: data/fast-filings.json 8.0 d (justhodl-fast-filings - switched OFF
on Dec 14 by ops 7942, Khalid's SEC consolidation: duplicate of stakes-harvest + insider-cluster-scanner, no reader; listed in
config/retired-engines.json, so this is expected, not a fault - but its key is still declared in engine-manifest.json),
data/13f-security-master.json 7.8 d (justhodl-13f-book, daily 16:37), five data/early-warning/<section>.json at 7.3-7.5 d
(bank-funding, global-liquidity, business-formation, private-raises, oil-flows; justhodl-early-warning, daily 04:30, "a file is
written only when it changed" - weekly / monthly sources), data/warm/korea-trade/releases.json.gz 7.3 d (justhodl-korea-trade,
daily 03:20, monthly ministry release), data/_state/ishares-product-map.json 7.3 d (justhodl-etf-issuer-holdings, daily 04:00,
a state file) and data/warm/china-money/panel.json.gz 7.0 d (justhodl-china-money, daily 11:10, PBoC publishes once a month).

For each owner (ops 7698 / 13205 pattern): 14 days of invocations / errors / throttles, configuration (env var NAMES only -
never values), EventBridge Scheduler schedule, the newest log stream's kept lines (redacted); plus the ages of every
early-warning key and its _state.json marks, and of the owners' sibling keys. Nothing is invoked, released, retimed, written
or deleted.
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
ENGINES = ["justhodl-fast-filings", "justhodl-13f-book", "justhodl-early-warning", "justhodl-korea-trade", "justhodl-etf-issuer-holdings", "justhodl-china-money"]
EW_KEYS = ["data/early-warning.json", "data/early-warning/bank-funding.json", "data/early-warning/bankruptcies.json",
           "data/early-warning/business-formation.json", "data/early-warning/china-fx.json", "data/early-warning/cyber.json",
           "data/early-warning/disasters.json", "data/early-warning/earthquakes.json", "data/early-warning/global-liquidity.json",
           "data/early-warning/internet-outages.json", "data/early-warning/machinery-orders.json", "data/early-warning/oil-flows.json",
           "data/early-warning/private-raises.json", "data/early-warning/reserves.json", "data/warm/early-warning/_state.json"]
OTHER_KEYS = ["data/fast-filings.json", "data/13f-security-master.json", "data/13f-book.json", "data/warm/korea-trade/releases.json.gz",
              "data/korea-trade.json", "data/_state/ishares-product-map.json", "data/warm/china-money/panel.json.gz", "data/china-money.json"]
KEEP = re.compile(r"(?i)\bDONE\b|UNCHANGED|ERROR|ERR |EXC |Traceback|Task timed out|SKIP|skipp|nothing to|no change|wrote|written|Runtime exited|MemoryError|40[0-9]|429|5[0-9][0-9] |\[interpreter\]|not_found|deprecat|model")
SECRET_KV = re.compile(r"(?i)\b(api[_-]?key|apikey|access[_-]?key|token|secret|password|passwd|authorization|signature|key)(\s*[=:]\s*|%3D)[^\s&\"',}]+")
LONG_TOKEN = re.compile(r"[A-Za-z0-9_\-+/=]{28,}")


def redact(line):
    line = SECRET_KV.sub(lambda m: m.group(1) + m.group(2) + "***", str(line))
    return LONG_TOKEN.sub(lambda m: m.group(0) if ("-" in m.group(0) or "_" in m.group(0)) and not any(c.isdigit() for c in m.group(0)) else "***", line)


def selftest():
    assert "***" in redact("api_key=ABCDEFGH12345") and "justhodl-early-warning" in redact("fn justhodl-early-warning ok")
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

    with report("ops_13207_newly_dead_owners_diagnosis") as r:
        r.heading("ops 13207 - why 10 outputs crossed the 7-day line since the Dec 20 health run (owners' metrics, schedules, "
                  "log tails, early-warning's own state; read-only)")

        r.section("A. early-warning: every declared key's age and the engine's own _state marks")
        for key in EW_KEYS:
            a = age_h(key)
            r.log("%s: %s" % (key, "MISSING" if a is None else "%.1f h (%.1f d)" % (a, a / 24)))
        facts["early_warning_overview_age_h"] = round(age_h("data/early-warning.json") or -1, 1)
        try:
            body = s3.get_object(Bucket=LIVE, Key="data/warm/early-warning/_state.json")["Body"].read()
            if body[:2] == b"\x1f\x8b":
                import gzip
                body = gzip.decompress(body)
            stt = json.loads(body or b"{}")
            r.log("_state: at %s | version %s | requests %s" % (stt.get("at"), stt.get("version"), stt.get("requests")))
            marks = stt.get("marks") or {}
            for sec_, mk in sorted(marks.items()):
                r.log("  mark %s: %s" % (sec_, redact(json.dumps(mk, default=str))[:260]))
            facts["early_warning_state_at"] = stt.get("at")
        except Exception as exc:  # noqa: BLE001
            r.warn("early-warning _state unreadable: %s: %s" % (type(exc).__name__, redact(str(exc))[:200]))
        try:
            body = s3.get_object(Bucket=LIVE, Key="data/early-warning.json")["Body"].read()
            ov = json.loads(body or b"{}")
            secs = ov.get("sections") or {}
            if isinstance(secs, list):
                secs = {x.get("id") or x.get("section") or str(i): x for i, x in enumerate(secs)}
            r.log("overview generated_at %s | %d sections" % (ov.get("generated_at") or ov.get("at"), len(secs)))
            for sid, sec_ in sorted(secs.items()):
                if isinstance(sec_, dict):
                    r.log("  %s: status %s | as_of %s | %s" % (sid, sec_.get("status") or sec_.get("ok"), sec_.get("as_of") or sec_.get("latest") or sec_.get("period"),
                                                                redact(str(sec_.get("error") or sec_.get("note") or sec_.get("headline") or ""))[:160]))
            facts["early_warning_sections"] = len(secs)
        except Exception as exc:  # noqa: BLE001
            r.warn("early-warning overview unreadable: %s: %s" % (type(exc).__name__, redact(str(exc))[:200]))

        r.section("B. the other newly-dead documents")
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
            if t_inv == 0 and fn == "justhodl-fast-filings":
                v = "SWITCHED OFF as planned (0 invocations; trigger fast-filings-daily DISABLED by ops 7942 on Dec 14, config/retired-engines.json) - expected"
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
        r.ok("owners of the 10 newly-dead outputs read; nothing changed: %s" % "; ".join("%s %s" % (k.replace("justhodl-", ""), v.split(" (")[0]) for k, v in verdicts.items()))
    sys.exit(0)


if __name__ == "__main__":
    if "--selftest" in sys.argv:
        selftest()
        print("selftest ok")
    else:
        main()
