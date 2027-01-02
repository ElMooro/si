"""ops 10043 - runs justhodl-etf-universe once now that its 6-month and 1-year flow windows are deployed (deploy-lambdas green for 66b91c67),
so the fund documents carry w126 / w252 and each stock document carries flows_usd for Khalid's heat map. The same run as its daily 12:12 UTC job.
"""
import json
import sys
import time
import urllib.request
from pathlib import Path

import boto3
from botocore.config import Config

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

S3 = "https://justhodl-dashboard-live.s3.amazonaws.com/"
FN = "justhodl-etf-universe"


def get_json(url):
    try:
        req = urllib.request.Request(url + "?nc=%d" % (time.time() * 1000), headers={"User-Agent": "Mozilla/5.0 (JustHodl ops probe)", "Cache-Control": "no-cache"})
        with urllib.request.urlopen(req, timeout=40) as res:
            return json.loads(res.read().decode("utf-8", "replace"))
    except Exception as e:  # noqa: BLE001
        return {"error": str(e)[:200]}


ran = False
with report("ops_10043_etf_universe_windows_run") as r:
    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=960, connect_timeout=30, retries={"max_attempts": 0}))
    cfg = lam.get_function_configuration(FunctionName=FN)
    r.log("function last modified %s, code size %s" % (cfg.get("LastModified"), cfg.get("CodeSize")))
    r.log("reserved concurrency: %s" % lam.get_function_concurrency(FunctionName=FN).get("ReservedConcurrentExecutions"))
    logs = boto3.client("logs", region_name="us-east-1")
    try:
        ev = logs.filter_log_events(logGroupName="/aws/lambda/" + FN, startTime=int((time.time() - 3600) * 1000), limit=200).get("events", [])
        r.log("log lines in the last hour: %d" % len(ev))
        for e in ev:
            m = e.get("message", "")
            if any(k in m for k in ("START", "END", "REPORT", "Error", "error", "Traceback", "timed out", "funds read")):
                r.log("  %s" % m.strip()[:300])
    except Exception as e:  # noqa: BLE001
        r.log("logs: %s" % str(e)[:200])
    t0 = time.time()
    resp = lam.invoke(FunctionName=FN, InvocationType="RequestResponse", Payload=b"{}")
    ran = True
    body = resp["Payload"].read().decode("utf-8", "replace")
    r.log("run took %ds, function error %s" % (time.time() - t0, resp.get("FunctionError")))
    try:
        out = json.loads(body)
        r.log("result keys: %s" % sorted(out)[:30] if isinstance(out, dict) else str(out)[:300])
        for k in ("ok", "funds", "stocks", "errors", "written"):
            if isinstance(out, dict) and k in out:
                r.log("%s: %s" % (k, json.dumps(out[k], default=str)[:400]))
    except Exception:  # noqa: BLE001
        r.log("body: %s" % body[:600])
    time.sleep(5)
    for f in ("SPY", "IVV", "VOO", "GLD", "IBIT", "QQQ", "TLT"):
        d = get_json(S3 + "data/etf-universe/f/%s.json" % f)
        r.log("%s generated %s: w5 %s w20 %s w60 %s w126 %s w252 %s" % (f, d.get("generated_at"), d.get("w5"), d.get("w20"), d.get("w60"), d.get("w126"), d.get("w252")))
    for s in ("AAPL", "NVDA", "MSFT"):
        d = get_json(S3 + "data/etf-universe/s/%s.json" % s)
        r.log("%s stock: %s %s" % (s, d.get("flow_columns"), d.get("flows_usd")))
    r.ok("engine run recorded")

if not ran:
    sys.exit(1)
