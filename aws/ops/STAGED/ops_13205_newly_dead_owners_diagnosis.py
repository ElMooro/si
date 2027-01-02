"""ops 13205 - READ-ONLY: why 11 outputs crossed the 7-day line since the Dec 19 health run (daily health run 2026-12-20).

ops 13204 (11:17 UTC) found 11 newly DEAD declared outputs: seven data/interpretations/<context>.json at 7.8 d (owner
justhodl-market-interpreter; its eighth key, _summary.json, is NOT dead - the engine writes the summary every run and a
context file only when the model answers with valid JSON, so the engine runs and every context has erred since ~Dec 12),
data/sec-midas-agg.json + data/sec-midas-agg/series.json.gz at 7.3 d (justhodl-sec-midas-agg), data/library/_reviewed.json.gz
at 7.3 d (justhodl-data-library), data/warm/early-warning/oil-flows.json.gz at 7.3 d (justhodl-early-warning, a weekly
write-on-change warm file beside private-raises.json.gz which crossed yesterday; its other outputs are fresh).

For each owner (ops 7698 pattern): 14 days of invocations / errors / throttles, configuration (last modified, reserved
concurrency, layers; env var NAMES only - never values), EventBridge schedule, the newest log stream's kept lines (redacted),
and for the interpreter the summary document itself (per-context status + err text) and the age of its input
data/episode-reference.json. Nothing is invoked, released, retimed, written or deleted.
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
ENGINES = ["justhodl-market-interpreter", "justhodl-sec-midas-agg", "justhodl-data-library", "justhodl-early-warning"]
INTERP_KEYS = ["data/interpretations/_summary.json", "data/interpretations/yield-curve.json", "data/interpretations/vix-curve.json",
               "data/interpretations/credit-spreads.json", "data/interpretations/dollar.json", "data/interpretations/eurodollar.json",
               "data/interpretations/systemic-stress.json", "data/interpretations/real-rates.json", "data/episode-reference.json"]
OTHER_KEYS = ["data/sec-midas-agg.json", "data/sec-midas-agg/series.json.gz", "data/warm/sec-midas-agg/_state.json",
              "data/library/_reviewed.json.gz", "data/warm/early-warning/oil-flows.json.gz", "data/warm/early-warning/private-raises.json.gz"]
KEEP = re.compile(r"(?i)\bDONE\b|UNCHANGED|ERROR|ERR |EXC |Traceback|Task timed out|SKIP|skipp|nothing to|no change|wrote|written|Runtime exited|MemoryError|40[0-9]|429|5[0-9][0-9] |\[interpreter\]|not_found|deprecat|model")
SECRET_KV = re.compile(r"(?i)\b(api[_-]?key|apikey|access[_-]?key|token|secret|password|passwd|authorization|signature|key)(\s*[=:]\s*|%3D)[^\s&\"',}]+")
LONG_TOKEN = re.compile(r"[A-Za-z0-9_\-+/=]{28,}")


def redact(line):
    line = SECRET_KV.sub(lambda m: m.group(1) + m.group(2) + "***", str(line))
    return LONG_TOKEN.sub(lambda m: m.group(0) if ("-" in m.group(0) or "_" in m.group(0)) and not any(c.isdigit() for c in m.group(0)) else "***", line)


def selftest():
    assert "***" in redact("api_key=ABCDEFGH12345") and "justhodl-market-interpreter" in redact("fn justhodl-market-interpreter ok")
    assert KEEP.search("[interpreter] yield-curve: ERR claude returned no parseable JSON") and not KEEP.search("START RequestId")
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

    with report("ops_13205_newly_dead_owners_diagnosis") as r:
        r.heading("ops 13205 - why 11 outputs crossed the 7-day line since the Dec 19 health run (owners' metrics, schedules, "
                  "log tails, the interpreter's own summary; read-only)")

        r.section("A. the interpreter's documents and its summary record")
        for key in INTERP_KEYS:
            a = age_h(key)
            r.log("%s: %s" % (key, "MISSING" if a is None else "%.1f h (%.1f d)" % (a, a / 24)))
        facts["episode_reference_age_h"] = round(age_h("data/episode-reference.json") or -1, 1)
        try:
            body = s3.get_object(Bucket=LIVE, Key="data/interpretations/_summary.json")["Body"].read()
            if body[:2] == b"\x1f\x8b":
                import gzip
                body = gzip.decompress(body)
            summ = json.loads(body or b"{}")
            r.log("summary generated_at %s | n_ok %s | n_err %s | duration_s %s" % (summ.get("generated_at"), summ.get("n_ok"), summ.get("n_err"), summ.get("duration_s")))
            errs = {}
            for c in summ.get("contexts") or []:
                r.log("  %s: %s %s" % (c.get("id"), c.get("status"), redact(c.get("err") or "")[:240]))
                if c.get("status") != "ok":
                    errs[redact(c.get("err") or "")[:120]] = errs.get(redact(c.get("err") or "")[:120], 0) + 1
            facts["interp_n_ok"] = summ.get("n_ok")
            facts["interp_n_err"] = summ.get("n_err")
            facts["interp_err_kinds"] = json.dumps(errs)[:400]
            if summ.get("n_err"):
                r.warn("market-interpreter: %s of %s contexts err at the last run (%s): %s" % (
                    summ.get("n_err"), (summ.get("n_ok") or 0) + (summ.get("n_err") or 0), summ.get("generated_at"), json.dumps(errs)[:400]))
        except Exception as exc:  # noqa: BLE001
            r.warn("summary unreadable: %s: %s" % (type(exc).__name__, redact(str(exc))[:200]))
        try:
            body = s3.get_object(Bucket=LIVE, Key="data/episode-reference.json")["Body"].read()
            if body[:2] == b"\x1f\x8b":
                import gzip
                body = gzip.decompress(body)
            ref = json.loads(body or b"{}")
            inds = ref.get("indicators") or {}
            r.log("episode-reference: generated_at %s | %d indicators | sample ids %s" % (ref.get("generated_at") or ref.get("as_of"), len(inds), sorted(inds)[:12]))
            facts["episode_reference_indicators"] = len(inds)
        except Exception as exc:  # noqa: BLE001
            r.warn("episode-reference unreadable: %s: %s" % (type(exc).__name__, redact(str(exc))[:200]))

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
            if t_inv == 0:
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
        r.ok("owners of the 11 newly-dead outputs read; nothing changed: %s" % "; ".join("%s %s" % (k.replace("justhodl-", ""), v.split(" (")[0]) for k, v in verdicts.items()))
    sys.exit(0)


if __name__ == "__main__":
    if "--selftest" in sys.argv:
        selftest()
        print("selftest ok")
    else:
        main()
