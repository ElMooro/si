"""ops 20000 - READ ONLY: what the trading journal can stand on (Khalid, 2027-01-01 17:11 UTC: "I just came across a cool feature: Trading journal").

Reads the trade journal engine's settings, whether its stores hold anything (never what), whether a stranger can read them, and the shape of
the records of past calls a trade could be held against. Prints no trade, no note and no count of them: only "empty" or "holds something".
"""
from pathlib import Path
import gzip
import json
import sys
import urllib.error
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
BUCKET = "justhodl-dashboard-live"


def shape(x, depth=0, keep=6):
    if isinstance(x, dict):
        ks = list(x)
        if depth >= 3:
            return "{%d keys}" % len(ks)
        return {k: shape(x[k], depth + 1, keep) for k in ks[:14 if depth < 2 else keep]} | ({"...": len(ks)} if len(ks) > 14 else {})
    if isinstance(x, list):
        return ["len %d" % len(x)] + [shape(v, depth + 1, keep) for v in x[:2]] if x else []
    return x if not isinstance(x, str) else x[:90]


def main():
    import boto3
    import jh_pass
    from ops_report import report
    s3, lam, ev, ddb = (boto3.client(n, region_name="us-east-1") for n in ("s3", "lambda", "events", "dynamodb"))

    def doc(key):
        o = s3.get_object(Bucket=BUCKET, Key=key)
        raw = o["Body"].read()
        return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw), o["LastModified"], len(raw)

    with report("ops_20000_trading_journal_look") as r:
        r.heading("ops 20000 - what the trading journal can stand on (read only)")
        for fn in ("justhodl-trade-journal", "justhodl-journal-grader"):
            c = lam.get_function_configuration(FunctionName=fn)
            r.log("%s: %s %s MB %s s handler %s modified %s env %s arch %s role %s" % (fn, c["Runtime"], c["MemorySize"], c["Timeout"], c["Handler"], c["LastModified"][:19], sorted((c.get("Environment") or {}).get("Variables") or {}), c.get("Architectures"), c["Role"].split("/")[-1]))
            try:
                u = lam.get_function_url_config(FunctionName=fn)
                r.log("  url auth %s cors %s" % (u["AuthType"], u.get("Cors")))
            except Exception as e:  # noqa: BLE001
                r.log("  no url: %s" % type(e).__name__)
            arn = c["FunctionArn"]
            r.log("  rules %s" % ev.list_rule_names_by_target(TargetArn=arn).get("RuleNames"))
            try:
                r.log("  concurrency %s" % lam.get_function_concurrency(FunctionName=fn).get("ReservedConcurrentExecutions"))
            except Exception as e:  # noqa: BLE001
                r.log("  concurrency ? %s" % type(e).__name__)
        r.log("versioning %s" % s3.get_bucket_versioning(Bucket=BUCKET).get("Status"))
        for key in ("data/user-trades.json", "data/user-trades-stats.json", "data/journal-graded.json"):
            try:
                d, at, n = doc(key)
                rows = d.get("trades") if isinstance(d.get("trades"), list) else d.get("graded") or []
                r.log("%s: %s, written %s, keys %s" % (key, "holds something" if rows else "empty", str(at)[:19], sorted(d)[:12]))
                if rows:
                    r.log("  field names only: %s" % sorted({k for t in rows for k in t}))
            except Exception as e:  # noqa: BLE001
                r.log("%s: %s" % (key, type(e).__name__))
            try:
                code = urllib.request.urlopen("https://%s.s3.amazonaws.com/%s" % (BUCKET, key), timeout=20).status
            except urllib.error.HTTPError as e:
                code = e.code
            r.log("  a stranger gets %s" % code)
        for base in ("/owner-api/trades", "/journal"):
            try:
                q = urllib.request.Request("https://justhodl-data-proxy.raafouis.workers.dev" + base, headers={"User-Agent": "Mozilla/5.0", "X-JH-Service-Token": jh_pass._service_secret()})
                with urllib.request.urlopen(q, timeout=40) as f:
                    d = json.loads(f.read())
                rows = (d.get("trades") or {}).get("trades") if base.startswith("/owner") else d.get("entries")
                r.log("%s: %s %s keys %s" % (base, f.status, "holds something" if rows else "empty", sorted(d)[:10]))
            except urllib.error.HTTPError as e:
                r.log("%s: HTTP %s %s" % (base, e.code, e.read()[:120]))
        r.section("records of past calls")
        for key in ("data/signal-grades/ledger.json.gz", "data/live-scorecard/calls.json", "data/risk-on-off/calls.json", "data/risk-on-off/history.json",
                    "data/stock-signals/t/NVDA.json", "data/smart-money-footprints/t/NVDA.json", "data/boom-signs/stocks.json", "data/combined-score.json",
                    "data/sell-rules.json", "data/best-trades.json", "data/regime-verdict/history.json", "data/decision-desk/history.json", "data/explosive.json"):
            try:
                d, at, n = doc(key)
                r.log("%s %d KB %s" % (key, n // 1024, str(at)[:16]))
                r.log("  %s" % json.dumps(shape(d), default=str)[:2600])
            except Exception as e:  # noqa: BLE001
                r.log("%s: %s %s" % (key, type(e).__name__, str(e)[:100]))
        t = ddb.describe_table(TableName="justhodl-signals")["Table"]
        r.log("signals table %s items %s bytes %s key %s gsi %s" % (t["TableName"], t["ItemCount"], t["TableSizeBytes"], t["KeySchema"], [g["IndexName"] for g in t.get("GlobalSecondaryIndexes") or []]))
        r.section("prices")
        for q in ("/yf-ohlc?symbol=AAPL&range=5y&interval=1d", "/yf-ohlc?symbol=BTC-USD&range=1y&interval=1d", "/yf-ohlc?symbol=SPY&range=max&interval=1d", "/quotes?tickers=AAPL,BTC-USD,SPY"):
            try:
                url = "https://justhodl-data-proxy.raafouis.workers.dev" + q
                with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0", **jh_pass.headers(url)}), timeout=60) as f:
                    raw = f.read()
                r.log("%s %d KB %s" % (q, len(raw) // 1024, json.dumps(shape(json.loads(raw)))[:900]))
            except Exception as e:  # noqa: BLE001
                r.log("%s: %s %s" % (q, type(e).__name__, str(e)[:100]))


if __name__ == "__main__":
    main()
    sys.exit(0)
