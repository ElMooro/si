#!/usr/bin/env python3
"""ops 20001 - Trading journal (Khalid, 2027-01-01 17:11 UTC): the engine that grades past calls writes them once by ticker (from its ledger, no
scan), the files are checked, and the journal's new save is asked with a wrong version, which must be refused and change nothing. Never writes a trade."""
from pathlib import Path
import gzip
import json
import sys
import urllib.error
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
for p in ("aws/ops", "aws/shared"):
    sys.path.insert(0, str(ROOT / p))
BUCKET, PROXY = "justhodl-dashboard-live", "https://justhodl-data-proxy.raafouis.workers.dev"


def shard(name):
    h = 0
    for c in name:
        h = (h * 33 + ord(c)) % 65521
    return "%02d" % (h % 64)


def main():
    import boto3
    import jh_pass
    from botocore.config import Config
    from ops_report import report
    s3, lam, fails = boto3.client("s3", region_name="us-east-1"), boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=890, retries={"max_attempts": 0})), []

    def call(path, body=None):
        q = urllib.request.Request(PROXY + path, data=json.dumps(body).encode() if body is not None else None, headers={"User-Agent": "Mozilla/5.0", "Content-Type": "application/json", "X-JH-Service-Token": jh_pass._service_secret()})
        try:
            with urllib.request.urlopen(q, timeout=60) as f:
                return f.status, json.loads(f.read())
        except urllib.error.HTTPError as e:
            try:
                return e.code, json.loads(e.read())
            except ValueError:
                return e.code, {}
    with report("ops_20001_trading_journal_first_run") as r:
        def check(ok, words):
            (r.ok if ok else r.fail)(words)
            if not ok:
                fails.append(words)
        r.heading("ops 20001 - trading journal: past calls by ticker, and the new save")
        a = lam.invoke(FunctionName="justhodl-outcome-checker", Payload=json.dumps({"only": "by_ticker"}).encode())
        out = a["Payload"].read().decode()
        check(not a.get("FunctionError") and '"statusCode": 200' in out, "grader wrote the files: %s" % out[:400])
        keys = [o["Key"] for o in s3.list_objects_v2(Bucket=BUCKET, Prefix="data/signal-grades/t/").get("Contents", [])]
        check(len(keys) == 64, "%d files" % len(keys))
        for t in ("NVDA", "AAPL", "SPY", "BTC-USD", "BRK.B"):
            raw = s3.get_object(Bucket=BUCKET, Key="data/signal-grades/t/%s.json" % shard(t))["Body"].read()
            d = json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)
            rows = d["t"].get(t) or []
            r.log("%s: file %s, %d KB, %d names, %d calls, last %s %s" % (t, shard(t), len(raw) // 1024, len(d["t"]), len(rows), rows[-1:], d["types"][rows[-1][1]] if rows else ""))
            if t in ("NVDA", "AAPL"):
                check(len(rows) > 5 and all(x[2] in (1, -1) and len(x[0]) == 10 for x in rows), "%s rows are well formed" % t)
        c0, j0 = call("/owner-api/trades")
        before = (j0.get("trades") or {}).get("version")
        c1, j1 = call("/owner-api/trades/update", {"apply": {"base": 999999, "put": [], "drop": []}})
        c2, j2 = call("/owner-api/trades")
        check(c0 == 200 and c1 == 409, "a save on a wrong version is refused (%s), the journal reads %s" % (c1, c0))
        check((j2.get("trades") or {}).get("version") == before, "nothing changed in the journal")
        r.kv(problems=len(fails))
    if fails:
        sys.exit(1)


if __name__ == "__main__":
    main()
