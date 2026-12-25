"""ops 18401 - failing-engines task, Dec 25.
1. trade-nowcast: CPB named its October 2026 workbook cpb-world-trade-monitor-october-2026.xlsx (lower-case prefix;
   CPB-... before), so the engine refused the report since Dec 24. Main accepts either prefix, still exactly one
   same-period link. Deploy and run live.
2. port-cargo: logs which IMF error stopped it. Deploy and run live (its daily run failed Dec 24).
3. ka-metrics: one live run (its Dec 24 run timed out twice at 300 s).
4. Read back: data/trade-nowcast.json, data/port-cargo.json, data/fifx-vol.json + its Dec 23/24 run claims,
   data/boom-stage.json. No keys or query strings are printed."""
from pathlib import Path
import base64
import hashlib
import json
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "aws" / "ops"), str(ROOT / "aws" / "shared")]
BUCKET = "justhodl-dashboard-live"


def settle(lam, fn):
    c = {}
    for _ in range(60):
        time.sleep(5)
        c = lam.get_function_configuration(FunctionName=fn)
        if c.get("State") == "Active" and c.get("LastUpdateStatus") in (None, "Successful"):
            return c
    return c


def deploy(lam, H, r, fn):
    z = H.build_zip(ROOT / "aws" / "lambdas" / fn / "source")
    for _ in range(10):
        try:
            lam.update_function_code(FunctionName=fn, ZipFile=z)
            break
        except lam.exceptions.ResourceConflictException:
            time.sleep(15)
    c = settle(lam, fn)
    if c.get("LastUpdateStatus") != "Successful":
        r.fail("%s did not settle: %s" % (fn, c.get("LastUpdateStatus")))
        sys.exit(1)
    r.ok("%s code in place (%d bytes), modified %s" % (fn, len(z), c.get("LastModified")))


def invoke(lam, r, fn, words):
    t0 = time.time()
    out = lam.invoke(FunctionName=fn, Payload=b"{}", LogType="Tail")
    body = out["Payload"].read() or b"{}"
    tail = base64.b64decode(out.get("LogResult") or b"").decode("utf-8", "replace")
    r.kv(fn=fn, seconds=round(time.time() - t0), function_error=out.get("FunctionError"), body=body.decode("utf-8", "replace")[:300])
    for line in tail.splitlines():
        if any(w in line for w in words) or "ERROR" in line or "Task timed out" in line or line.startswith("REPORT"):
            r.log(line.strip()[:300])


def head(s3, r, key):
    try:
        h = s3.head_object(Bucket=BUCKET, Key=key)
        r.kv(key=key, written=h["LastModified"].isoformat(), bytes=h["ContentLength"])
        return h
    except Exception as e:
        r.log("%s: %s" % (key, type(e).__name__))


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    import _lambda_deploy_helpers as H
    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=840, connect_timeout=20, retries={"max_attempts": 0}))
    s3 = boto3.client("s3", region_name="us-east-1")
    with report("ops_18401_trade_nowcast_cpb_name_live") as r:
        r.heading("ops 18401 - trade nowcast reads CPB's renamed workbook; port cargo and KA metrics live runs")
        src = (ROOT / "aws" / "lambdas" / "justhodl-trade-nowcast" / "source" / "trade_measurements.py").read_text()
        if "for prefix in ('CPB', 'cpb')" not in src:
            r.fail("main does not carry the CPB name change")
            sys.exit(1)
        r.section("trade nowcast")
        deploy(lam, H, r, "justhodl-trade-nowcast")
        invoke(lam, r, "justhodl-trade-nowcast", ["[trade-nowcast]", "cpb"])
        h = head(s3, r, "data/trade-nowcast.json")
        try:
            d = json.loads(s3.get_object(Bucket=BUCKET, Key="data/trade-nowcast.json")["Body"].read())
            cpb = d.get("cpb_wtm") or {}
            r.kv(generated_at=d.get("generated_at"), ok=d.get("ok"), cpb_period=cpb.get("period") if isinstance(cpb, dict) else None,
                 errors=json.dumps(d.get("errors"))[:200])
        except Exception as e:
            r.warn("read: %s" % type(e).__name__)
        r.section("port cargo")
        deploy(lam, H, r, "justhodl-port-cargo")
        invoke(lam, r, "justhodl-port-cargo", ["[port-cargo]"])
        head(s3, r, "data/port-cargo.json")
        r.section("KA metrics")
        invoke(lam, r, "justhodl-ka-metrics", ["[ka"])
        for key in ("data/ka-metrics.json", "data/ka-analysis.json"):
            head(s3, r, key)
        r.section("FI/FX volatility study")
        head(s3, r, "data/fifx-vol.json")
        pre = "audit-private/20260909-originals/fifx-vol-research/requests/"
        for day in ("2026-12-22", "2026-12-23", "2026-12-24", "2026-12-25"):
            key = pre + hashlib.sha256(("native:scheduled:" + day).encode()).hexdigest() + ".json"
            try:
                o = s3.get_object(Bucket=BUCKET, Key=key)
                j = json.loads(o["Body"].read())
                r.kv(claim_day=day, status=j.get("status"), started=j.get("started_at"), claim_written=o["LastModified"].isoformat(),
                     error=str(j.get("error") or j.get("failure") or "")[:160])
            except Exception as e:
                r.kv(claim_day=day, status=type(e).__name__)
        r.section("Boom stage")
        head(s3, r, "data/boom-stage.json")


if __name__ == "__main__":
    main()
