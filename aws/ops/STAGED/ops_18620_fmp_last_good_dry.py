"""ops 18620 - READ-ONLY: (a) Sharadar's daily files held against FMP's stored price rows, name by name; (b) what the new last-good answers give on the real banks while FMP refuses. No FMP request. Sealed."""
from pathlib import Path
import base64
import concurrent.futures as cf
import gzip
import io
import json
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
for p in ("aws/ops", "aws/ops/checks", "aws/shared"):
    sys.path.insert(0, str(ROOT / p))
LIVE = "justhodl-dashboard-live"


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    import sealed_report
    import subprocess
    import tempfile
    lab = tempfile.mkdtemp()
    subprocess.run(["git", "fetch", "-q", "origin", "fmp-lab"], cwd=ROOT, check=True)
    for f in ("fmp_guard.py", "fmp_bankfirst.py"):
        Path(lab, f).write_bytes(subprocess.run(["git", "show", "FETCH_HEAD:aws/shared/" + f], cwd=ROOT, check=True, capture_output=True).stdout)
    sys.path.insert(0, lab)
    import sharadar_bank as B
    import fmp_bank
    import fmp_guard
    import fmp_bankfirst as F
    s3 = boto3.client("s3", config=Config(retries={"max_attempts": 12, "mode": "adaptive"}, max_pool_connections=40), region_name="us-east-1")
    OUT = {}

    def doc(bucket, key):
        raw = s3.get_object(Bucket=bucket, Key=key)["Body"].read()
        return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)
    with report("ops_18620_fmp_last_good_dry") as r:
        r.heading("ops 18620 - Sharadar against FMP, and the last good answers")
        days = {}
        for t in ("sep", "sfp"):
            keys = [(o["Key"], str(o["LastModified"])[:16]) for p in s3.get_paginator("list_objects_v2").paginate(Bucket=B.BUCKET, Prefix="sharadar-bank/%s/d/2026/2026-12" % t) for o in p.get("Contents", [])]
            OUT["files_" + t] = keys[-4:]
            for k, _ in keys[-6:]:
                d = doc(B.BUCKET, k)
                days.setdefault(t, {})[k[-18:-8]] = (None, d)
        OUT["days"] = {t: {k: [v[0], len(v[1] or [])] for k, v in x.items()} for t, x in days.items()}
        look = {}
        for t, x in days.items():
            for day, (cols, rows) in x.items():
                for tk, v in rows.items():
                    if isinstance(v, list) and len(v) > 4:
                        look.setdefault(tk, {})[day] = dict(zip(("open", "high", "low", "close", "volume"), v))
        names = sorted(look)[:: max(1, len(look) // 2500)]

        def one(t):
            try:
                rows = doc(LIVE, "data/warm/fmp/historical-price-eod-full/%s.json.gz" % t.replace(".", "-"))
            except Exception:  # noqa: BLE001
                return t, None
            return t, {str(x.get("date"))[:10]: x for x in rows[:12]}
        n = ok = no = 0
        bad, vol = [], []
        with cf.ThreadPoolExecutor(24) as ex:
            for t, h in ex.map(one, names):
                if h is None:
                    no += 1
                    continue
                for day, q in look[t].items():
                    a, b = q.get("close"), (h.get(day) or {}).get("close")
                    if a and b:
                        n += 1
                        if abs(a / b - 1) < 0.002:
                            ok += 1
                        else:
                            bad.append((t, day, a, b))
                        if q.get("volume") and h[day].get("volume"):
                            vol.append(q["volume"] / h[day]["volume"])
        vol.sort()
        OUT["against"] = {"names": len(names), "not_in_fmp": no, "pairs": n, "same": ok, "bad": bad[:60], "bad_n": len(bad), "volume_mid": vol[len(vol) // 2] if vol else None, "sample": {t: [look[t], one(t)[1] and list(one(t)[1].items())[:2]] for t in names[:2]}}
        r.log("Sharadar against FMP closes: %d of %d within 0.2%%" % (ok, n))
        # (b) the marker is pretended, never written
        fmp_guard._st["hold"], fmp_guard._st["looked"] = {"until": time.time() + 9999, "since": "test"}, time.time() + 9999
        fmp_bank._S3 = s3
        res = {}
        for p in ("quote?symbol=AAPL", "batch-quote?symbols=AAPL,MSFT,^GSPC,BTCUSD,EURUSD,SPY", "historical-price-eod/full?symbol=NVDA&from=2026-12-01", "historical-price-eod/light?symbol=^VIX", "treasury-rates?from=2026-12-01&to=2027-01-01",
                  "earnings-calendar?from=2026-12-28&to=2027-01-08", "economic-calendar?from=2026-12-28&to=2027-01-08", "sp500-constituent?", "income-statement?symbol=AAPL&limit=4&period=quarter", "ratios-ttm?symbol=AAPL", "profile?symbol=AAPL",
                  "biggest-gainers?", "analyst-estimates?symbol=AAPL&period=annual", "news/stock?symbols=AAPL&limit=5", "etf/holdings?symbol=SPY", "insider-trading/search?symbol=AAPL&page=0&limit=50", "key-metrics?symbol=AAPL", "stock-price-change?symbol=AAPL", "sector-performance-snapshot?date=2026-12-31",
                  "earning-call-transcript?symbol=AAPL&year=2026&quarter=3", "price-target-consensus?symbol=AAPL", "grades?symbol=AAPL", "company-screener?exchange=NASDAQ"):
            t0 = time.time()
            x = F.last_good("https://financialmodelingprep.com/stable/" + p)
            rows = json.loads(x[0]) if x else None
            res[p] = [x[1] if x else None, len(rows) if rows else 0, str(rows[0] if isinstance(rows, list) and rows else rows)[:260], round(time.time() - t0, 2)]
        OUT["last_good"] = res
        r.log("last good answers: %d of %d questions" % (sum(1 for v in res.values() if v[1]), len(res)))
        r.lines += ["<!-- SEALED", sealed_report.seal(base64.b64encode(gzip.compress(json.dumps(OUT, default=str).encode())).decode(), (ROOT / "aws/ops/checks/sealed_report_172.pem").read_text()), "SEALED-END -->"]
        r.ok("read")


if __name__ == "__main__":
    raise SystemExit(main())
