"""ops 7151 - READ-ONLY: three engines whose declared outputs went quiet, and one burst (daily health run 2026-12-02).

Ops 7150 (today's status read) found seven declared outputs crossed the 7-day line since the Nov 30 run:
  - five of justhodl-cryptoquant (cryptoquant-onchain / -series, config/cryptoquant-spec, history/cryptoquant,
    history/alt-px-cm) at 182 h - the engine is scheduled daily at 21:05 UTC and the Dec 1 paid-keys audit (ops 7132)
    read its key answering HTTP 200, so the stop is in the engine, not the key;
  - sec-cik-ticker-map.json (justhodl-sec-8k-enrich) at 191 h;
  - warm/imf-full/manifest.json (justhodl-imf-full) at 216 h while its _state/state.json is 47 h - the weekly engine ran
    on Monday but did not rewrite its manifest.
And the governor held openbb-websocket-handler 6 h on Nov 30 (608 invocations in the 14-day-baseline window against a
200 limit, $0.00; issues #170 / #171) - did the burst recur after the release?

This reads, and changes nothing:
  A. for each of the three engines: configuration (state, last modified, timeout, memory, reserved concurrency), the
     EventBridge rule state, CloudWatch per day for 10 days (Invocations, Errors, Throttles, Duration max), and the last
     failure lines from its log group (Traceback / Task timed out / errorMessage), redacted.
  B. for openbb-websocket-handler: configuration, invocations per hour over the last 72 h, and whether the governor's
     meter still lists it among the anomaly suspects.
No invoke, no configuration change, no release. Exit 1 only if the Lambda configuration itself cannot be read.
"""
from datetime import datetime, timedelta, timezone
from pathlib import Path
import json
import re
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))

REGION = "us-east-1"
QUIET = (
    ("justhodl-cryptoquant", "justhodl-cryptoquant-daily", "data/cryptoquant-onchain.json"),
    ("justhodl-sec-8k-enrich", None, "data/sec-cik-ticker-map.json"),
    ("justhodl-imf-full", None, "data/warm/imf-full/manifest.json"),
)
BURST = "openbb-websocket-handler"
GOVERNOR = "justhodl-spend-governor"
LIVE = "justhodl-dashboard-live"
BAD = '?"Traceback" ?"Task timed out" ?"Runtime exited" ?"errorMessage" ?"Runtime.ImportModuleError" ?"[ERROR]"'
SECRET_KV = re.compile(r"(?i)\b(api[_-]?key|apikey|access[_-]?key|token|secret|password|passwd|authorization|signature|key)(\s*[=:]\s*|%3D)[^\s&\"',}]+")
LONG_TOKEN = re.compile(r"[A-Za-z0-9_\-+/=]{28,}")


def redact(line):
    line = SECRET_KV.sub(lambda m: m.group(1) + m.group(2) + "***", str(line))
    return LONG_TOKEN.sub(lambda m: m.group(0) if ("-" in m.group(0) or "_" in m.group(0)) and not any(c.isdigit() for c in m.group(0)) else "***", line)


def selftest():
    assert "***" in redact("api_key=ABCDEFGH12345") and "justhodl-cryptoquant" in redact("fn justhodl-cryptoquant ok")
    assert redact("x=" + "A1" * 20).endswith("***")


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report

    selftest()
    cfg = Config(retries={"max_attempts": 6, "mode": "standard"}, connect_timeout=10, read_timeout=60)
    lam = boto3.client("lambda", region_name=REGION, config=cfg)
    cw = boto3.client("cloudwatch", region_name=REGION, config=cfg)
    logs = boto3.client("logs", region_name=REGION, config=cfg)
    events = boto3.client("events", region_name=REGION, config=cfg)
    s3 = boto3.client("s3", region_name=REGION, config=cfg)
    now = datetime.now(timezone.utc)
    facts = {}

    def config_of(fn, r):
        try:
            c = lam.get_function_configuration(FunctionName=fn)
        except Exception as exc:  # noqa: BLE001
            r.warn("%s: get_function_configuration: %s: %s" % (fn, type(exc).__name__, redact(str(exc))[:200]))
            return None
        try:
            reserved = lam.get_function_concurrency(FunctionName=fn).get("ReservedConcurrentExecutions")
        except Exception:  # noqa: BLE001
            reserved = "?"
        r.log("%s: state %s | last update %s | modified %s | timeout %s s | memory %s MB | reserved concurrency %s | env keys %s" % (
            fn, c.get("State"), c.get("LastUpdateStatus"), c.get("LastModified"), c.get("Timeout"), c.get("MemorySize"), reserved,
            sorted((c.get("Environment") or {}).get("Variables", {}).keys())[:12]))
        facts[fn.replace("justhodl-", "") + "_modified"] = c.get("LastModified")
        facts[fn.replace("justhodl-", "") + "_reserved"] = reserved
        if reserved == 0:
            r.warn("  %s has reserved concurrency 0 - every invocation is throttled (a halt left in place)" % fn)
        return c

    def rules_of(fn, r):
        try:
            found = []
            for page in events.get_paginator("list_rule_names_by_target").paginate(TargetArn="arn:aws:lambda:%s:857687956942:function:%s" % (REGION, fn)):
                found.extend(page.get("RuleNames") or [])
            for name in found[:6]:
                rule = events.describe_rule(Name=name)
                r.log("  rule %s: %s | %s" % (name, rule.get("State"), rule.get("ScheduleExpression") or rule.get("EventPattern", "")[:120]))
                facts[fn.replace("justhodl-", "") + "_rule_" + name[-20:]] = rule.get("State")
                if rule.get("State") != "ENABLED":
                    r.warn("  %s: rule %s is %s" % (fn, name, rule.get("State")))
            if not found:
                r.log("  no EventBridge rule targets %s" % fn)
        except Exception as exc:  # noqa: BLE001
            r.warn("  rules for %s: %s: %s" % (fn, type(exc).__name__, redact(str(exc))[:160]))

    def metrics_of(fn, r, days=10, period=86400):
        start = now - timedelta(days=days)
        q = []
        for i, (metric, stat) in enumerate((("Invocations", "Sum"), ("Errors", "Sum"), ("Throttles", "Sum"), ("Duration", "Maximum"))):
            q.append({"Id": "m%d" % i, "MetricStat": {"Metric": {"Namespace": "AWS/Lambda", "MetricName": metric,
                      "Dimensions": [{"Name": "FunctionName", "Value": fn}]}, "Period": period, "Stat": stat}, "ReturnData": True})
        try:
            res = cw.get_metric_data(MetricDataQueries=q, StartTime=start, EndTime=now, ScanBy="TimestampAscending")
        except Exception as exc:  # noqa: BLE001
            r.warn("  get_metric_data %s: %s: %s" % (fn, type(exc).__name__, redact(str(exc))[:160]))
            return {}
        by = {}
        for res_item in res.get("MetricDataResults") or []:
            label = {"m0": "inv", "m1": "err", "m2": "thr", "m3": "dur_max_s"}[res_item["Id"]]
            for ts, v in zip(res_item.get("Timestamps") or [], res_item.get("Values") or []):
                key = ts.strftime("%m-%d") if period >= 86400 else ts.strftime("%m-%d %H")
                by.setdefault(key, {})[label] = round(v / 1000, 1) if label == "dur_max_s" else int(v)
        for key in sorted(by):
            r.log("  %s: %s" % (key, json.dumps(by[key], sort_keys=True)))
        return by

    def failures_of(fn, r, days=9):
        since = int((now - timedelta(days=days)).timestamp() * 1000)
        try:
            bad = logs.filter_log_events(logGroupName="/aws/lambda/" + fn, filterPattern=BAD, startTime=since, limit=40).get("events", [])
        except Exception as exc:  # noqa: BLE001
            r.warn("  log read %s: %s: %s" % (fn, type(exc).__name__, redact(str(exc))[:160]))
            return
        r.log("  failure lines in the last %d days: %d" % (days, len(bad)))
        seen = set()
        for ev in bad[-12:]:
            msg = " ".join(ev["message"].split())[:260]
            if msg[:80] in seen:
                continue
            seen.add(msg[:80])
            r.log("    %s %s" % (datetime.fromtimestamp(ev["timestamp"] / 1000, tz=timezone.utc).strftime("%m-%d %H:%M"), redact(msg)))
        facts[fn.replace("justhodl-", "") + "_failure_lines_9d"] = len(bad)
        return bad

    with report("ops_7151_quiet_engines_diagnosis") as r:
        r.heading("ops 7151 - three quiet engines (cryptoquant, sec-8k-enrich, imf-full) and the openbb-websocket-handler burst (read-only)")
        for fn, _rule, key in QUIET:
            r.section("%s - declared output %s went quiet" % (fn, key))
            try:
                h = s3.head_object(Bucket=LIVE, Key=key)
                r.log("%s: %.1f h old, %d B" % (key, (now - h["LastModified"]).total_seconds() / 3600, h["ContentLength"]))
            except Exception as exc:  # noqa: BLE001
                r.warn("%s: %s" % (key, type(exc).__name__))
            if config_of(fn, r) is None:
                r.fail("configuration unreadable for %s" % fn)
                sys.exit(1)
            rules_of(fn, r)
            r.log("CloudWatch per day, last 10 days:")
            by = metrics_of(fn, r)
            inv = sum(v.get("inv", 0) for v in by.values())
            err = sum(v.get("err", 0) for v in by.values())
            facts[fn.replace("justhodl-", "") + "_inv_10d"] = inv
            facts[fn.replace("justhodl-", "") + "_err_10d"] = err
            if inv == 0:
                r.warn("  %s has not been invoked in 10 days - its schedule is not firing (rule state above says why)" % fn)
            elif err:
                r.warn("  %s: %d error(s) in %d invocation(s) over 10 days - the failure lines below say what" % (fn, err, inv))
            else:
                r.log("  %s ran %d time(s) in 10 days with no error metric - it ran and chose not to rewrite %s (write-if-changed, or an early return)" % (fn, inv, key))
            failures_of(fn, r)

        r.section("%s - the Nov 30 burst (608 invocations against a 200 limit; held 16:07-23:07 UTC)" % BURST)
        config_of(BURST, r)
        rules_of(BURST, r)
        r.log("CloudWatch per hour, last 72 h (hours with invocations only):")
        by = metrics_of(BURST, r, days=3, period=3600)
        per_day = {}
        for k, v in by.items():
            per_day[k[:5]] = per_day.get(k[:5], 0) + v.get("inv", 0)
        r.log("  per day: %s" % json.dumps(per_day, sort_keys=True))
        facts["openbb_ws_inv_72h"] = sum(per_day.values())
        peak = max(by.values(), key=lambda v: v.get("inv", 0), default={})
        if peak.get("inv", 0) >= 100:
            r.warn("  a single hour carried %d invocations - the burst is recurring; a third anomaly hold this month becomes CAP" % peak["inv"])
        failures_of(BURST, r, days=3)
        try:
            resp = lam.invoke(FunctionName=GOVERNOR, InvocationType="RequestResponse", Payload=b'{"action":"status"}')
            st = json.loads(resp["Payload"].read() or b"{}")
            an = st.get("anomalies") or {}
            r.log("governor anomalies now: holds %s | suspects %s | month %s" % (an.get("holds"), an.get("suspects"), an.get("month")))
            meter_daily = (st.get("meter") or {}).get("daily") or {}
            trail = {d: meter_daily[d].get(BURST) for d in sorted(meter_daily)[-5:] if isinstance(meter_daily[d], dict) and meter_daily[d].get(BURST)}
            r.log("meter trail for %s (day -> [invocations, usd]): %s" % (BURST, json.dumps(trail)))
            facts["openbb_ws_meter_trail"] = json.dumps(trail)
        except Exception as exc:  # noqa: BLE001
            r.warn("governor status: %s: %s" % (type(exc).__name__, redact(str(exc))[:160]))

        r.kv(**{k: str(v) for k, v in facts.items()})
        r.ok("read-only; nothing invoked (except the governor's status read), nothing changed")
    sys.exit(0)


if __name__ == "__main__":
    if "--selftest" in sys.argv:
        selftest()
        print("selftest ok")
    else:
        main()
