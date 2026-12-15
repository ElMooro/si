#!/usr/bin/env python3
"""ops 8047 (copy of ops 7682, Dec 15 after the 8009 recount) - READ-ONLY: why the series service (justhodl-symdir, behind the data proxy's /series and /quote) answers 429.

Khalid 2026-12-12 21:23 UTC asked that every symbol in his imported watchlists show working data. ops 7681 found that
every /series request from https://justhodl.ai/chart.html came back 429 (FRED:WALCL, worldbank:..., bisfx:...), so the
watchlist rows and the chart's macro series draw nothing. This op reads: the function's state and reserved concurrency
(0 = held by the spend governor), the account's concurrency limits, Invocations / Throttles / ConcurrentExecutions /
Errors per hour over 24 h, the spend governor's ledger entries and recent log lines about symdir, and one direct call of
the function URL. Changes nothing.
"""
from datetime import datetime, timedelta, timezone
from pathlib import Path
import json
import sys
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
FN = "justhodl-symdir"
STATE_BUCKET = "justhodl-ops-private-857687956942"


def main():
    import boto3
    from ops_report import report
    with report("ops_8047_symdir_throttle_after_recount") as r:
        r.heading("ops 8047 - series service 429s (read-only)")
        lam = boto3.client("lambda", region_name="us-east-1")
        try:
            cfg = lam.get_function_configuration(FunctionName=FN)
            r.log("function: state=%s last_update=%s memory=%s timeout=%s modified=%s" % (cfg.get("State"), cfg.get("LastUpdateStatus"), cfg.get("MemorySize"), cfg.get("Timeout"), cfg.get("LastModified")))
        except Exception as e:
            r.log("get_function_configuration failed: %s" % e)
        try:
            rc = lam.get_function_concurrency(FunctionName=FN).get("ReservedConcurrentExecutions")
            r.log("reserved concurrency: %s (None = unreserved, 0 = held)" % rc)
        except Exception as e:
            rc = "?"
            r.log("get_function_concurrency failed: %s" % e)
        try:
            urls = lam.list_function_url_configs(FunctionName=FN).get("FunctionUrlConfigs", [])
            r.log("function urls: %s" % [(u.get("FunctionUrl"), u.get("AuthType"), u.get("InvokeMode")) for u in urls])
        except Exception as e:
            r.log("list_function_url_configs failed: %s" % e)
        try:
            acct = lam.get_account_settings()
            r.log("account: limit=%s unreserved=%s" % (acct["AccountLimit"].get("ConcurrentExecutions"), acct["AccountLimit"].get("UnreservedConcurrentExecutions")))
        except Exception as e:
            r.log("get_account_settings failed: %s" % e)
        cw = boto3.client("cloudwatch", region_name="us-east-1")
        end = datetime.now(timezone.utc)
        start = end - timedelta(hours=24)
        series = {}
        for metric, stat in (("Invocations", "Sum"), ("Throttles", "Sum"), ("Errors", "Sum"), ("ConcurrentExecutions", "Maximum"), ("Duration", "Average")):
            try:
                pts = cw.get_metric_statistics(Namespace="AWS/Lambda", MetricName=metric, Dimensions=[{"Name": "FunctionName", "Value": FN}],
                                               StartTime=start, EndTime=end, Period=3600, Statistics=[stat]).get("Datapoints", [])
                series[metric] = {p["Timestamp"].strftime("%m-%d %H"): round(p[stat], 1) for p in pts}
            except Exception as e:
                r.log("metric %s failed: %s" % (metric, e))
        hours = sorted(set(k for v in series.values() for k in v))
        r.log("hour (UTC)   invocations throttles errors max_concurrent avg_ms")
        for h in hours:
            r.log("%s  %s %s %s %s %s" % (h, series.get("Invocations", {}).get(h, 0), series.get("Throttles", {}).get(h, 0), series.get("Errors", {}).get(h, 0),
                                          series.get("ConcurrentExecutions", {}).get(h, "-"), series.get("Duration", {}).get(h, "-")))
        try:
            acc = cw.get_metric_statistics(Namespace="AWS/Lambda", MetricName="ConcurrentExecutions", StartTime=end - timedelta(hours=6), EndTime=end,
                                           Period=3600, Statistics=["Maximum"]).get("Datapoints", [])
            r.log("account max concurrent per hour (6 h): %s" % sorted((p["Timestamp"].strftime("%H"), p["Maximum"]) for p in acc))
        except Exception as e:
            r.log("account metric failed: %s" % e)
        s3 = boto3.client("s3", region_name="us-east-1")
        try:
            st = json.loads(s3.get_object(Bucket=STATE_BUCKET, Key="spend-governor/state.json")["Body"].read())
            led = st.get("ledger") or {}
            hits = {k: v for k, v in led.items() if "symdir" in k}
            r.log("governor stage=%s ledger entries=%d; symdir entries: %s" % (st.get("stage"), len(led), json.dumps(hits, default=str)[:900]))
            rel = [x for x in (st.get("released") or []) if "symdir" in json.dumps(x)]
            r.log("governor released entries for symdir: %s" % json.dumps(rel, default=str)[:600])
        except Exception as e:
            r.log("governor state read failed: %s" % e)
        try:
            ctl = json.loads(s3.get_object(Bucket=STATE_BUCKET, Key="spend-governor/control.json")["Body"].read())
            r.log("governor control: mode=%s exempt_functions=%s exempt_prefixes=%s" % (ctl.get("mode"), ctl.get("exempt_functions"), ctl.get("exempt_prefixes")))
        except Exception as e:
            r.log("governor control read failed: %s" % e)
        logs = boto3.client("logs", region_name="us-east-1")
        try:
            ev = logs.filter_log_events(logGroupName="/aws/lambda/justhodl-spend-governor", startTime=int((end - timedelta(hours=24)).timestamp() * 1000),
                                        filterPattern='"symdir"', limit=30).get("events", [])
            for e in ev[-15:]:
                r.log("governor log %s %s" % (datetime.fromtimestamp(e["timestamp"] / 1000, timezone.utc).strftime("%m-%d %H:%M"), e["message"].strip()[:300]))
            if not ev:
                r.log("governor log: no line mentions symdir in 24 h")
        except Exception as e:
            r.log("governor log read failed: %s" % e)
        try:
            ev = logs.filter_log_events(logGroupName="/aws/lambda/" + FN, startTime=int((end - timedelta(hours=2)).timestamp() * 1000),
                                        filterPattern='?ERROR ?Error ?Traceback ?429', limit=20).get("events", [])
            for e in ev[-8:]:
                r.log("symdir log %s %s" % (datetime.fromtimestamp(e["timestamp"] / 1000, timezone.utc).strftime("%H:%M"), e["message"].strip()[:240]))
        except Exception as e:
            r.log("symdir log read failed: %s" % e)
        try:
            base = json.loads(urllib.request.urlopen("https://justhodl-dashboard-live.s3.amazonaws.com/data/symdir/endpoint.json", timeout=20).read())["url"].rstrip("/")
            for path in ("/health", "/series?id=FRED%3AWALCL"):
                try:
                    with urllib.request.urlopen(urllib.request.Request(base + path, headers={"User-Agent": "jh-ops-8047"}), timeout=40) as resp:
                        r.log("direct %s -> %s %s" % (path, resp.status, resp.read(160)))
                except urllib.error.HTTPError as e:
                    r.log("direct %s -> HTTP %s %s" % (path, e.code, e.read(200)))
        except Exception as e:
            r.log("direct call failed: %s" % e)
        r.kv(reserved=rc, throttles_24h=sum(series.get("Throttles", {}).values()), invocations_24h=sum(series.get("Invocations", {}).values()))


if __name__ == "__main__":
    main()
