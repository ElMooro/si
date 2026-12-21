"""ops 13401 - read-only: month-end closes for the decision desk's asset topics (Khalid, 2026-12-21 14:45 UTC: one unified
decision per topic from every engine), so the build can be tested on real data before it is deployed.

Reads, changes nothing: the risk engine's and asset performance engine's private banks of FMP daily closes for the asset
topics and US sectors (month-end close of each month only), FRED DGS30/DGS10/TB3MS/DFII10/T10YIE month-ends, and whole copies of
the published documents the desk reads (regime verdict and its history, combined score history, quant tools timing/market,
beta vs leaders series, earnings growth history, regime board history).
Writes aws/ops/reports/13401-decision-prices.json.gz. Exits 1 only when no bank file can be read.
"""
import csv
import gzip
import io
import json
import sys
import time
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
from ops_report import report  # noqa: E402

NAME = "ops_13401_decision_desk_prices"
BUCKET = "justhodl-dashboard-live"
RISK = ["SPY", "QQQ", "IWM", "EFA", "EEM", "TLT", "IEF", "HYG", "GLD", "BTCUSD", "ETHUSD", "XLK", "XLF", "XLV", "XLY", "XLP",
        "XLI", "XLE", "XLU", "XLB", "SMH", "VNQ", "XLC", "XLRE"]
AP = ["GCUSD", "CLUSD", "HGUSD", "SIUSD", "^GSPC", "DX-Y.NYB", "^NDX", "XLC", "XLRE", "BTCUSD"]
DOCS = ["data/regime-verdict.json", "data/regime-verdict/history.json", "data/combined-score/history.json",
        "data/quant-tools/timing.json", "data/quant-tools/market.json", "data/beta-leaders/series.json",
        "data/earnings-growth/history.json", "data/regime-board/history.json", "data/quant-tools/spx.json"]
FRED = ["DGS30", "DGS10", "TB3MS", "DFII10", "T10YIE", "T10Y3M", "PCOPPUSDM", "DTWEXBGS", "BAMLH0A0HYM2"]


def month_end(rows):
    out = {}
    for r in sorted((x[0], x[1]) for x in rows if isinstance(x, (list, tuple)) and len(x) >= 2 and isinstance(x[1], (int, float))):
        out[str(r[0])[:7]] = [str(r[0])[:10], r[1]]
    return out


with report(NAME) as r:
    import boto3
    s3 = boto3.client("s3", region_name="us-east-1")

    def load(key):
        try:
            raw = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
            if raw[:2] == b"\x1f\x8b":
                raw = gzip.decompress(raw)
            return json.loads(raw)
        except Exception:  # noqa: BLE001
            return None

    jobs = [("risk", s, "risk-engine-bank/v1/%s.json.gz" % urllib.parse.quote(s, safe="")) for s in RISK] + \
           [("ap", s, "asset-performance-bank/v2/%s.json.gz" % urllib.parse.quote(s, safe="")) for s in AP]
    out = {"closes": {}, "docs": {}, "fred": {}, "generated_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())}
    with ThreadPoolExecutor(max_workers=12) as ex:
        for (src, sym, key), doc in zip(jobs, ex.map(lambda j: load(j[2]), jobs)):
            rows = (doc or {}).get("rows") or []
            if rows:
                out["closes"]["%s:%s" % (src, sym)] = {"first": rows[0][0], "last": rows[-1][0], "m": month_end(rows)}
        docs = list(ex.map(load, DOCS))
    for k, v in zip(DOCS, docs):
        out["docs"][k] = v
    r.ok("closes for %d series: %s" % (len(out["closes"]), ", ".join("%s %s..%s" % (k, v["first"], v["last"]) for k, v in out["closes"].items())))
    if not out["closes"]:
        r.fail("no bank file read")
        sys.exit(1)
    try:
        from managed_secret import managed_secret
        key = managed_secret(("FRED_API_KEY", "FRED_KEY"), ("/justhodl/fred/api-key",)) or ""
    except Exception:  # noqa: BLE001
        key = ""
    for sid in FRED:
        pts = []
        try:
            url = "https://api.stlouisfed.org/fred/series/observations?" + urllib.parse.urlencode(
                {"series_id": sid, "api_key": key, "file_type": "json", "observation_start": "1985-01-01"})
            with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": "JustHodl-DecisionDesk/1.0"}), timeout=60) as resp:
                for o in json.loads(resp.read()).get("observations", []):
                    try:
                        pts.append([o["date"], float(o["value"])])
                    except (TypeError, ValueError, KeyError):
                        pass
        except Exception as e:  # noqa: BLE001
            r.warn("FRED %s: %s" % (sid, str(e)[:80]))
        out["fred"][sid] = pts
    r.ok("FRED %s" % {k: len(v) for k, v in out["fred"].items()})
    dest = ROOT / "aws" / "ops" / "reports" / "13401-decision-prices.json.gz"
    dest.write_bytes(gzip.compress(json.dumps(out, separators=(",", ":"), default=str).encode(), 9))
    r.ok("wrote %s (%d bytes)" % (dest.name, dest.stat().st_size))
