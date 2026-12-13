"""ops 7699 - READ-ONLY: which Lambda engines fail every run or most runs right now (fleet-wide, CloudWatch).

Task (Khalid's Tasks page, 2026-12-13): fix the engines that fail every run or most runs so their documents stop going stale.
The freshness notices of Dec 11 and Dec 13 named stock-volatility / campaign-scan / estimate-revisions (every run),
data-census (6 of 7), sector-rotation (4 of 8), signal-genealogy (18 of 18), credit-before-equity (3 of 5),
port-cargo (2 of 5), proven-alpha (6 of 7), macro-nowcast (2 of 5), cycle-clock (2 of 5). Several were repaired Dec 11.
This op reads the whole fleet so nothing is missed:
  A. every function: Invocations / Errors daily for 7 days (GetMetricData, 500 queries a call);
  B. engines with errors in the last 3 days, sorted by failed share; schedule state, reserved concurrency;
  C. for each engine failing >= 40% of runs in 3 days: the last ERROR / Traceback / timeout lines (redacted, 220 chars).
Nothing is invoked, released or written outside the report.
"""
from datetime import datetime, timedelta, timezone
from pathlib import Path
import json
import re
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
REGION = "us-east-1"
KEEP = re.compile(r"(?i)\[ERROR\]|Traceback|Task timed out|Error:|Exception|errorMessage|errorType|Runtime exited|refus|failed")
SECRET_KV = re.compile(r"(?i)\b(api[_-]?key|apikey|access[_-]?key|token|secret|password|passwd|authorization|signature|key)(\s*[=:]\s*|%3D)[^\s&\"',}]+")
LONG_TOKEN = re.compile(r"[A-Za-z0-9+/=]{32,}")
EMAIL = re.compile(r"[\w.+-]+@[\w-]+\.[\w.]+")


def redact(line):
    line = SECRET_KV.sub(lambda m: m.group(1) + m.group(2) + "***", str(line))
    line = EMAIL.sub("<email>", line)
    return LONG_TOKEN.sub("***", line)


def selftest():
    assert "***" in redact("api_key=ABCDEFGH12345")
    assert "<email>" in redact("ua x@y.com")
    assert KEEP.search("[ERROR] ValueError: x") and not KEEP.search("START RequestId")


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report

    selftest()
    cfg = Config(retries={"max_attempts": 8, "mode": "adaptive"}, connect_timeout=10, read_timeout=60)
    lam = boto3.client("lambda", region_name=REGION, config=cfg)
    cw = boto3.client("cloudwatch", region_name=REGION, config=cfg)
    logs = boto3.client("logs", region_name=REGION, config=cfg)
    now = datetime.now(timezone.utc)
    start = (now - timedelta(days=7)).replace(hour=0, minute=0, second=0, microsecond=0)
    retired = set()
    try:
        rj = json.loads((ROOT / "config" / "retired-engines.json").read_text())
        for k, v in rj.items():
            if isinstance(v, list):
                retired.update(x if isinstance(x, str) else (x.get("function") or x.get("name") or "") for x in v)
    except Exception:  # noqa: BLE001
        pass

    with report("ops_7699_failing_engines_scan") as r:
        r.heading("ops 7699 - engines failing every run or most runs (fleet-wide CloudWatch, 7 days; read-only)")
        fns = []
        for page in lam.get_paginator("list_functions").paginate():
            fns += [f["FunctionName"] for f in page["Functions"]]
        r.log("functions listed: %d" % len(fns))
        series = {}
        qs = []
        for i, fn in enumerate(fns):
            for m in ("Invocations", "Errors"):
                qs.append({"Id": "%s%d" % (m[0].lower(), i), "MetricStat": {"Metric": {"Namespace": "AWS/Lambda", "MetricName": m,
                           "Dimensions": [{"Name": "FunctionName", "Value": fn}]}, "Period": 86400, "Stat": "Sum"}, "ReturnData": True})
        for j in range(0, len(qs), 500):
            token = None
            while True:
                kw = dict(MetricDataQueries=qs[j:j + 500], StartTime=start, EndTime=now)
                if token:
                    kw["NextToken"] = token
                resp = cw.get_metric_data(**kw)
                for res in resp["MetricDataResults"]:
                    series.setdefault(res["Id"], {})
                    for t, v in zip(res["Timestamps"], res["Values"]):
                        series[res["Id"]][t.strftime("%m-%d")] = series[res["Id"]].get(t.strftime("%m-%d"), 0) + v
                token = resp.get("NextToken")
                if not token:
                    break
        d3 = {(now - timedelta(days=k)).strftime("%m-%d") for k in range(0, 3)}
        rows = []
        for i, fn in enumerate(fns):
            inv, err = series.get("i%d" % i, {}), series.get("e%d" % i, {})
            e7, n7 = sum(err.values()), sum(inv.values())
            if not e7:
                continue
            e3 = sum(v for k, v in err.items() if k in d3)
            n3 = sum(v for k, v in inv.items() if k in d3)
            rows.append({"fn": fn, "n3": int(n3), "e3": int(e3), "n7": int(n7), "e7": int(e7),
                         "share3": (e3 / n3) if n3 else 0.0, "days": " ".join("%s %d/%d" % (k, inv.get(k, 0), err.get(k, 0)) for k in sorted(inv)),
                         "retired": fn in retired})
        rows.sort(key=lambda x: (-x["share3"], -x["e3"], -x["e7"]))
        r.section("B. engines with errors in 7 days (%d), most failed share in the last 3 days first" % len(rows))
        for x in rows:
            r.log("%s%s | 3d %d of %d failed (%.0f%%) | 7d %d of %d | daily inv/err %s" % (x["fn"], " [retired ledger]" if x["retired"] else "",
                  x["e3"], x["n3"], 100 * x["share3"], x["e7"], x["n7"], x["days"]))
        bad = [x for x in rows if x["share3"] >= 0.4 and x["e3"] > 0]
        r.kv(functions=len(fns), with_errors_7d=len(rows), failing_40pct_3d=len(bad))
        r.section("C. last error lines for the %d engines failing >= 40%% of runs in 3 days" % len(bad))
        t0 = int((now - timedelta(days=3)).timestamp() * 1000)
        for x in bad:
            fn = x["fn"]
            r.log("--- %s (%d of %d)" % (fn, x["e3"], x["n3"]))
            try:
                c = lam.get_function_configuration(FunctionName=fn)
                r.log("    config: timeout %ss memory %s MB modified %s runtime %s" % (c.get("Timeout"), c.get("MemorySize"), c.get("LastModified"), c.get("Runtime")))
                try:
                    rc = lam.get_function_concurrency(FunctionName=fn).get("ReservedConcurrentExecutions")
                    if rc is not None:
                        r.log("    reserved concurrency %s" % rc)
                except Exception:  # noqa: BLE001
                    pass
            except Exception as exc:  # noqa: BLE001
                r.warn("    config: %s" % type(exc).__name__)
            try:
                st = logs.describe_log_streams(logGroupName="/aws/lambda/" + fn, orderBy="LastEventTime", descending=True, limit=3)["logStreams"]
                seen, lines = set(), []
                for s in st:
                    ev = logs.get_log_events(logGroupName="/aws/lambda/" + fn, logStreamName=s["logStreamName"], startTime=t0, limit=400, startFromHead=False)["events"]
                    for e in ev:
                        msg = e["message"].strip().replace("\n", " | ")
                        if KEEP.search(msg):
                            k = msg[:120]
                            if k not in seen:
                                seen.add(k)
                                lines.append("%s %s" % (datetime.fromtimestamp(e["timestamp"] / 1000, timezone.utc).strftime("%m-%d %H:%M"), redact(msg)[:220]))
                for ln in lines[-8:]:
                    r.log("    | " + ln)
                if not lines:
                    r.log("    (no error line in the newest 3 streams)")
            except Exception as exc:  # noqa: BLE001
                r.warn("    logs: %s %s" % (type(exc).__name__, redact(str(exc))[:120]))


if __name__ == "__main__":
    main()
