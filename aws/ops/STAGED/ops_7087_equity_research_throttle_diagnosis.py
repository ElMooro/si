"""ops 7087 - READ-ONLY: why does justhodl-equity-research throttle (daily health run 2026-11-30).

The fleet-error-monitor raised THROTTLED on justhodl-equity-research two mornings running (Nov 29: 2 invocations,
1 throttle; Nov 30: 2 invocations, 3 throttles). The function has no schedule - it answers a public Function URL
(compare.html and the data-proxy worker call it) - so each throttle is a 429 handed to a visitor. This reads, and
changes nothing:
  A. the function's configuration: state, last modified, reserved concurrency (a 0 or 1 left by the Oct 20 fleet halt
     would throttle the second concurrent visitor), timeout, memory, URL config.
  B. the account's concurrency settings (limit, unreserved) - a saturated account throttles everything.
  C. CloudWatch per hour, last 72 h: Invocations, Throttles, Errors, ConcurrentExecutions max, Duration p90 - when the
     throttles happen and how many callers were in flight.
  D. the last 24 h of the same for the data-proxy's other hot functions? No - only this one; the monitor named only it.
No invoke, no configuration change. Exit 1 only if the configuration cannot be read.
"""
from datetime import datetime, timedelta, timezone
from pathlib import Path
import json
import re
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))

REGION = "us-east-1"
FN = "justhodl-equity-research"
SECRET_KV = re.compile(r"(?i)\b(api[_-]?key|apikey|access[_-]?key|token|secret|password|passwd|authorization|signature|key)(\s*[=:]\s*|%3D)[^\s&\"',}]+")


def redact(line):
    return SECRET_KV.sub(lambda m: m.group(1) + m.group(2) + "***", str(line))


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report

    cfg = Config(retries={"max_attempts": 6, "mode": "standard"}, connect_timeout=10, read_timeout=60)
    lam = boto3.client("lambda", region_name=REGION, config=cfg)
    cw = boto3.client("cloudwatch", region_name=REGION, config=cfg)
    now = datetime.now(timezone.utc)
    facts = {}
    with report("ops_7087_equity_research_throttle_diagnosis") as r:
        r.heading("ops 7087 - why justhodl-equity-research throttles (configuration, account concurrency, 72 h of CloudWatch; read-only)")

        r.section("A. function configuration")
        try:
            c = lam.get_function_configuration(FunctionName=FN)
        except Exception as exc:  # noqa: BLE001
            r.fail("get_function_configuration: %s: %s" % (type(exc).__name__, redact(str(exc))[:300]))
            sys.exit(1)
        r.log("state %s | last update %s | modified %s | runtime %s | timeout %s s | memory %s MB | code sha %s" % (
            c.get("State"), c.get("LastUpdateStatus"), c.get("LastModified"), c.get("Runtime"), c.get("Timeout"), c.get("MemorySize"), c.get("CodeSha256")))
        env_keys = sorted((c.get("Environment") or {}).get("Variables", {}).keys())
        r.log("environment keys (names only): %s" % env_keys)
        facts.update(state=c.get("State"), modified=c.get("LastModified"), timeout=c.get("Timeout"), memory=c.get("MemorySize"))
        try:
            conc = lam.get_function_concurrency(FunctionName=FN)
            reserved = conc.get("ReservedConcurrentExecutions")
        except Exception as exc:  # noqa: BLE001
            reserved = "unreadable: %s" % type(exc).__name__
        r.log("reserved concurrency: %s (None = shares the account's unreserved pool)" % reserved)
        facts["reserved_concurrency"] = reserved
        if reserved == 0:
            r.warn("reserved concurrency is 0: every invoke throttles - the function is switched off at the concurrency level (the Oct 20 halt's lever); "
                   "the site's Function URL answers 429 to every visitor. Khalid's call to restore it (the hard limits forbid this run from thawing).")
        elif isinstance(reserved, int) and reserved <= 2:
            r.warn("reserved concurrency is %d: the %dth concurrent visitor throttles; two throttles a morning fit a page that fires several requests at once" % (reserved, reserved + 1))
        try:
            u = lam.get_function_url_config(FunctionName=FN)
            r.log("function URL: auth %s | invoke mode %s | created %s" % (u.get("AuthType"), u.get("InvokeMode"), u.get("CreationTime")))
        except Exception as exc:  # noqa: BLE001
            r.log("function URL config: %s" % type(exc).__name__)
        try:
            pol = lam.list_event_source_mappings(FunctionName=FN)
            r.log("event source mappings: %d" % len(pol.get("EventSourceMappings") or []))
        except Exception as exc:  # noqa: BLE001
            r.log("event source mappings: %s" % type(exc).__name__)

        r.section("B. account concurrency")
        try:
            a = lam.get_account_settings()
            lim, use = a.get("AccountLimit") or {}, a.get("AccountUsage") or {}
            r.log("concurrent executions limit %s | unreserved %s | function count %s | total code size %.1f GB" % (
                lim.get("ConcurrentExecutions"), lim.get("UnreservedConcurrentExecutions"), use.get("FunctionCount"), (use.get("TotalCodeSize") or 0) / 1e9))
            facts.update(account_limit=lim.get("ConcurrentExecutions"), account_unreserved=lim.get("UnreservedConcurrentExecutions"))
        except Exception as exc:  # noqa: BLE001
            r.warn("get_account_settings: %s: %s" % (type(exc).__name__, redact(str(exc))[:200]))

        r.section("C. CloudWatch, last 72 h by hour (only hours with activity)")
        start = now - timedelta(hours=72)
        queries = []
        for i, (metric, stat) in enumerate((("Invocations", "Sum"), ("Throttles", "Sum"), ("Errors", "Sum"),
                                            ("ConcurrentExecutions", "Maximum"), ("Duration", "p90"))):
            queries.append({"Id": "m%d" % i, "MetricStat": {"Metric": {"Namespace": "AWS/Lambda", "MetricName": metric,
                            "Dimensions": [{"Name": "FunctionName", "Value": FN}]}, "Period": 3600, "Stat": stat}, "ReturnData": True})
        try:
            res = cw.get_metric_data(MetricDataQueries=queries, StartTime=start, EndTime=now, ScanBy="TimestampAscending")
            series = {q["Id"]: {} for q in queries}
            names = {"m0": "invocations", "m1": "throttles", "m2": "errors", "m3": "concurrent_max", "m4": "duration_p90_ms"}
            for mr in res.get("MetricDataResults") or []:
                for t, v in zip(mr.get("Timestamps") or [], mr.get("Values") or []):
                    series[mr["Id"]][t.strftime("%m-%d %H:00")] = v
            hours = sorted(set().union(*(set(s) for s in series.values())))
            tot_inv = sum(series["m0"].values())
            tot_thr = sum(series["m1"].values())
            r.log("72 h totals: invocations %.0f | throttles %.0f | errors %.0f | hours with activity %d" % (tot_inv, tot_thr, sum(series["m2"].values()), len(hours)))
            facts.update(inv_72h=int(tot_inv), throttles_72h=int(tot_thr))
            for h in hours:
                r.log("  %s: %s" % (h, " | ".join("%s %.0f" % (names[k], series[k][h]) for k in ("m0", "m1", "m2", "m3", "m4") if h in series[k])))
            if tot_thr and tot_inv and tot_thr >= tot_inv:
                r.warn("throttles (%.0f) >= invocations (%.0f) over 72 h: more requests are refused than served - a concurrency setting, not a traffic spike" % (tot_thr, tot_inv))
        except Exception as exc:  # noqa: BLE001
            r.warn("get_metric_data: %s: %s" % (type(exc).__name__, redact(str(exc))[:200]))

        r.kv(**{k: str(v) for k, v in facts.items()})
        r.ok("read-only; nothing invoked, nothing changed")
    sys.exit(0)


if __name__ == "__main__":
    main()
