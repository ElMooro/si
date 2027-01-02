"""Read-only trace 2: why the stock screener's universe (screener/data.json, read by the accounting campaign) lacks XOM, UNP and
XEL: its newest file, and the screener engine's own log lines (FAIL, DONE, symbol counts) over the last 30 days. Writes nothing."""
from pathlib import Path
import gzip
import json
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

B = "justhodl-dashboard-live"

with report("ops_15069_screener_drop_trace") as r:
    import boto3
    s3 = boto3.client("s3", region_name="us-east-1")
    o = s3.get_object(Bucket=B, Key="screener/data.json")
    raw = o["Body"].read()
    if raw[:2] == b"\x1f\x8b":
        raw = gzip.decompress(raw)
    d = json.loads(raw)
    rows = d.get("stocks") or d.get("rows") or d.get("data") or []
    syms = [x.get("symbol") for x in rows]
    r.log("screener/data.json %s: keys %s, count %s, rows %d, generated %s" % (o["LastModified"].isoformat(), list(d.keys())[:20], d.get("count"), len(rows), d.get("generated_at") or d.get("timestamp")))
    for t in ("XOM", "UNP", "XEL", "AAPL"):
        r.log("%s in screener: %s" % (t, t in syms))
    try:
        v = s3.list_object_versions(Bucket=B, Prefix="screener/data.json", MaxKeys=40)
        r.log("versions %s" % [(x["LastModified"].isoformat()[:16], x["Size"]) for x in v.get("Versions", [])][:40])
    except Exception as e:  # noqa: BLE001
        r.log("versions: %s" % str(e)[:150])
    logs = boto3.client("logs", region_name="us-east-1")
    since = int((time.time() - 30 * 86400) * 1000)
    seen = 0
    for pat in ('"FAIL XOM"', '"FAIL UNP"', '"FAIL XEL"', '"symbols |"', '"=== DONE"', '"ERR XOM"', '"SP500 attempt"'):
        try:
            ev = logs.filter_log_events(logGroupName="/aws/lambda/justhodl-stock-screener", startTime=since, filterPattern=pat, limit=60)
            lines = [(time.strftime("%m-%d %H:%M", time.gmtime(e["timestamp"] / 1000)), e["message"].strip()[:300]) for e in ev.get("events", [])]
            r.log("%s: %d lines %s" % (pat, len(lines), lines[-12:]))
            seen += len(lines)
        except Exception as e:  # noqa: BLE001
            r.log("%s: %s" % (pat, str(e)[:160]))
    try:
        ev = logs.filter_log_events(logGroupName="/aws/lambda/justhodl-stock-screener", startTime=since, filterPattern='"FAIL"', limit=200)
        from collections import Counter
        c = Counter()
        for e in ev.get("events", []):
            m = e["message"].strip()
            c[m.split(":")[0]] += 1
        r.log("all FAIL symbols in 30 days: %s" % c.most_common(40))
        r.log("sample FAIL messages: %s" % [e["message"].strip()[:240] for e in ev.get("events", [])][:10])
    except Exception as e:  # noqa: BLE001
        r.log("FAIL scan: %s" % str(e)[:160])
    r.ok("trace done")
    if False:
        sys.exit(1)
