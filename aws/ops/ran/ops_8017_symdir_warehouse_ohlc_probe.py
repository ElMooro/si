"""ops 8017 - read-only probe: the data proxy's /ohlc and /yf-ohlc answer 502 "warehouse lookup failed" (ops 8016),
so chart.html gets no price bars. The proxy asks justhodl-symdir's /warehouse-ohlc. This records that route's
answer, the function's state (last change, concurrency, recent errors/throttles) and its newest error log lines.
Read-only; exits 1 only if the probe itself cannot run.
"""
import json
import sys
import time
import urllib.error
import urllib.request
from datetime import datetime, timedelta, timezone
from pathlib import Path

import boto3

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

NAME = "ops_8017_symdir_warehouse_ohlc_probe"
FN = "justhodl-symdir"
BUCKET = "https://justhodl-dashboard-live.s3.us-east-1.amazonaws.com"


def get(u, timeout=60):
    t0 = time.time()
    try:
        resp = urllib.request.urlopen(urllib.request.Request(u, headers={"User-Agent": "Mozilla/5.0"}), timeout=timeout)
        b = resp.read()
        return {"status": resp.status, "ms": int((time.time() - t0) * 1000), "body": b[:700].decode("utf-8", "replace")}
    except urllib.error.HTTPError as e:
        return {"status": e.code, "ms": int((time.time() - t0) * 1000), "body": e.read()[:700].decode("utf-8", "replace")}
    except Exception as e:  # noqa: BLE001
        return {"error": "%s: %s" % (type(e).__name__, str(e)[:300])}


def main():
    with report(NAME) as r:
        r.heading("symdir /warehouse-ohlc probe")
        ep = get(BUCKET + "/data/symdir/endpoint.json")
        r.log("endpoint.json: %s" % json.dumps(ep)[:600])
        url = ""
        try:
            d = json.loads(ep.get("body") or "{}")
            url = d.get("url") or d.get("function_url") or d.get("endpoint") or ""
        except Exception:  # noqa: BLE001
            pass
        lam = boto3.client("lambda", region_name="us-east-1")
        if not url:
            try:
                url = lam.get_function_url_config(FunctionName=FN)["FunctionUrl"]
            except Exception as e:  # noqa: BLE001
                r.log("function url: %s" % e)
        for sym in ("SPY", "AAPL"):
            res = get(url.rstrip("/") + "/warehouse-ohlc?symbol=%s&span=day&mult=1" % sym) if url else {"error": "no url"}
            r.log("%s warehouse-ohlc: %s" % (sym, json.dumps(res)[:900]))
        try:
            cfg = lam.get_function_configuration(FunctionName=FN)
            r.kv(last_modified=cfg.get("LastModified"), state=cfg.get("State"), last_update=cfg.get("LastUpdateStatus"),
                 memory=cfg.get("MemorySize"), timeout=cfg.get("Timeout"), runtime=cfg.get("Runtime"))
        except Exception as e:  # noqa: BLE001
            r.log("config: %s" % e)
        try:
            r.kv(concurrency=lam.get_function_concurrency(FunctionName=FN).get("ReservedConcurrentExecutions"))
        except Exception as e:  # noqa: BLE001
            r.log("concurrency: %s" % e)
        cw = boto3.client("cloudwatch", region_name="us-east-1")
        now = datetime.now(timezone.utc)
        for metric in ("Invocations", "Errors", "Throttles"):
            try:
                m = cw.get_metric_statistics(Namespace="AWS/Lambda", MetricName=metric, Dimensions=[{"Name": "FunctionName", "Value": FN}],
                                             StartTime=now - timedelta(hours=3), EndTime=now, Period=900, Statistics=["Sum"])
                pts = sorted(m.get("Datapoints", []), key=lambda x: x["Timestamp"])
                r.log("%s by 15 min: %s" % (metric, [(p["Timestamp"].strftime("%H:%M"), int(p["Sum"])) for p in pts]))
            except Exception as e:  # noqa: BLE001
                r.log("%s: %s" % (metric, e))
        logs = boto3.client("logs", region_name="us-east-1")
        try:
            ev = logs.filter_log_events(logGroupName="/aws/lambda/" + FN, startTime=int((now - timedelta(minutes=90)).timestamp() * 1000),
                                        filterPattern="?ERROR ?Error ?Traceback ?Task ?timed ?Exception", limit=40)
            for e in ev.get("events", [])[-40:]:
                r.log("log %s %s" % (datetime.fromtimestamp(e["timestamp"] / 1000, timezone.utc).strftime("%H:%M:%S"), e["message"][:400].replace("\n", " | ")))
        except Exception as e:  # noqa: BLE001
            r.log("logs: %s" % e)
        r.ok("probe recorded")


if __name__ == "__main__":
    try:
        main()
    except Exception as e:  # noqa: BLE001
        print("probe failed", e)
        sys.exit(1)
