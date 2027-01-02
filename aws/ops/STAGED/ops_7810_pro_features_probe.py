#!/usr/bin/env python3
"""ops 7810 - READ ONLY probe for four new desks (cross-asset returns, currency matrix, index movers, dividend calendar).

Khalid, 2026-12-13: "Do deep research and add any popular features that are missing from my system from bloomberg or
other high end charting and financial platform."

A. FMP daily closes: first day, last day and rows for the cross-asset list and the currency pairs
B. FMP corporate calendars: dividends, splits, IPOs (rows, fields, one sample) for the next 30 days
C. warehouse: SPY holdings from the issuer bank, the Polygon eod per-ticker files, FMP bank prefixes, stock-order.json
Nothing is written. No key is logged. Records what it finds and ends green; fails only when it cannot run.
"""
from datetime import date, timedelta
from pathlib import Path
import gzip
import json
import sys
import urllib.parse
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
NAME = "ops_7810_pro_features_probe"
BUCKET = "justhodl-dashboard-live"
ASSETS = ["SPY", "^GSPC", "QQQ", "IWM", "DIA", "EFA", "EEM", "VGK", "EWJ", "FXI", "TLT", "IEF", "SHY", "LQD", "HYG", "TIP", "EMB",
          "GLD", "SLV", "USO", "DBC", "UNG", "CPER", "VNQ", "UUP", "BTCUSD", "ETHUSD", "GCUSD", "CLUSD", "SIUSD", "HGUSD", "NGUSD",
          "XLK", "XLF", "XLE", "XLV", "XLY", "XLP", "XLI", "XLB", "XLU", "XLRE", "XLC", "MTUM", "QUAL", "USMV", "VLUE", "IWF", "IWD",
          "RSP", "^IXIC", "^RUT", "^VIX", "^TNX", "BIL", "AGG", "BND", "ACWI", "VT", "IJH", "IJR", "DX-Y.NYB", "^DJI"]
PAIRS = ["EURUSD", "USDJPY", "GBPUSD", "AUDUSD", "NZDUSD", "USDCAD", "USDCHF", "USDSEK", "USDNOK", "USDCNY", "USDCNH", "USDHKD",
         "USDINR", "USDKRW", "USDTWD", "USDSGD", "USDMXN", "USDBRL", "USDZAR", "USDTRY", "USDPLN", "USDIDR", "USDTHB", "USDCLP",
         "USDCOP", "USDPHP", "USDMYR", "USDILS", "USDHUF", "USDCZK", "USDDKK", "EURJPY", "EURGBP", "EURCHF", "XAUUSD"]


def get(path, key, timeout=60):
    url = "https://financialmodelingprep.com%s%sapikey=%s" % (path, "&" if "?" in path else "?", urllib.parse.quote(key))
    req = urllib.request.Request(url, headers={"User-Agent": "JustHodl-ProProbe/1.0", "Accept": "application/json"})
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return json.loads(resp.read())


def depth(sym, key):
    try:
        old = get("/stable/historical-price-eod/light?symbol=%s&from=1990-01-01&to=2001-12-31" % urllib.parse.quote(sym), key)
        new = get("/stable/historical-price-eod/light?symbol=%s&from=%s" % (urllib.parse.quote(sym), (date.today() - timedelta(days=10)).isoformat()), key)
        o = [x.get("date") for x in old if isinstance(x, dict)] if isinstance(old, list) else []
        n = [x.get("date") for x in new if isinstance(x, dict)] if isinstance(new, list) else []
        return "1990-2001 rows %d (first %s) | last 10 days rows %d (newest %s) | sample %s" % (
            len(o), min(o) if o else None, len(n), max(n) if n else None, json.dumps(new[0])[:160] if n else str(new)[:160])
    except Exception as e:  # noqa: BLE001
        return "error %s" % str(e)[:160]


def s3get(s3, key):
    raw = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
    if raw[:2] == b"\x1f\x8b":
        raw = gzip.decompress(raw)
    return json.loads(raw)


def main():
    import boto3
    from ops_report import report
    from managed_secret import managed_secret
    s3 = boto3.client("s3", region_name="us-east-1")
    key = managed_secret(("FMP_KEY", "FMP_API_KEY"), ("/justhodl/fmp/api-key",))
    with report(NAME) as r:
        r.heading("ops 7810 - pro features probe (read-only)")
        if not key:
            r.fail("no FMP key found")
            return
        r.section("A. FMP daily closes")
        for s in ASSETS + PAIRS:
            r.log("%s: %s" % (s, depth(s, key)))
        r.section("B. FMP corporate calendars")
        a, b = date.today().isoformat(), (date.today() + timedelta(days=30)).isoformat()
        for path in ("/stable/dividends-calendar", "/stable/splits-calendar", "/stable/ipos-calendar", "/stable/earnings-calendar",
                     "/stable/ipos-disclosure", "/stable/ipos-prospectus"):
            try:
                d = get("%s?from=%s&to=%s" % (path, a, b), key)
                if isinstance(d, list):
                    keys = sorted({k for x in d[:50] if isinstance(x, dict) for k in x})
                    r.ok("%s rows %d fields %s" % (path, len(d), keys))
                    if d:
                        r.ok("  sample %s" % json.dumps(d[0])[:500])
                else:
                    r.warn("%s answered %s" % (path, str(d)[:300]))
            except Exception as e:  # noqa: BLE001
                r.warn("%s: %s" % (path, str(e)[:200]))
        try:
            d = get("/stable/dividends?symbol=AAPL", key)
            r.ok("dividends AAPL rows %d sample %s" % (len(d), json.dumps(d[0])[:400] if d else None))
        except Exception as e:  # noqa: BLE001
            r.warn("dividends AAPL: %s" % str(e)[:200])
        r.section("C. warehouse")
        for k in ("data/warm/etf-bank/holdings/SPY.json.gz", "data/warm/etf-bank/holdings/IVV.json.gz", "data/warm/etf-bank/holdings/VOO.json.gz"):
            try:
                doc = s3get(s3, k)
                r.ok("%s top keys %s" % (k, list(doc.keys())[:20] if isinstance(doc, dict) else type(doc).__name__))
                r.ok("  head %s" % json.dumps(doc)[:1500])
            except Exception as e:  # noqa: BLE001
                r.warn("%s: %s" % (k, str(e)[:200]))
        for k in ("data/warm/polygon-full/eod/manifest.json", "data/warm/polygon-full/eod/AAPL.json.gz"):
            try:
                doc = s3get(s3, k)
                r.ok("%s: %s" % (k, json.dumps(doc)[:900] if not isinstance(doc, list) else "list %d first %s last %s" % (
                    len(doc), json.dumps(doc[0])[:200], json.dumps(doc[-1])[:200])))
                if isinstance(doc, dict):
                    for kk, vv in doc.items():
                        if isinstance(vv, list):
                            r.ok("  %s list %d first %s last %s" % (kk, len(vv), json.dumps(vv[0])[:200] if vv else None, json.dumps(vv[-1])[:200] if vv else None))
            except Exception as e:  # noqa: BLE001
                r.warn("%s: %s" % (k, str(e)[:200]))
        try:
            resp = s3.list_objects_v2(Bucket=BUCKET, Prefix="data/warm/fmp/", Delimiter="/")
            r.ok("fmp bank prefixes %s" % [p["Prefix"] for p in resp.get("CommonPrefixes", [])])
        except Exception as e:  # noqa: BLE001
            r.warn("fmp list: %s" % e)
        for k in ("data/warm/fmp/profile/AAPL.json.gz", "data/warm/fmp/profile.json.gz", "data/warm/fmp/historical-price-eod-full/SPY.json.gz"):
            try:
                doc = s3get(s3, k)
                r.ok("%s: %s" % (k, json.dumps(doc)[:600] if not isinstance(doc, list) else "list %d first %s" % (len(doc), json.dumps(doc[0])[:400])))
            except Exception as e:  # noqa: BLE001
                r.warn("%s: %s" % (k, str(e)[:160]))
        for k in ("data/stock-order.json", "data/strength-wide.json", "data/sector-rotation.json"):
            try:
                doc = s3get(s3, k)
                r.ok("%s keys %s head %s" % (k, list(doc.keys())[:25] if isinstance(doc, dict) else "list", json.dumps(doc)[:700]))
            except Exception as e:  # noqa: BLE001
                r.warn("%s: %s" % (k, str(e)[:160]))
        try:
            with urllib.request.urlopen(urllib.request.Request("https://www.ecb.europa.eu/stats/eurofxref/eurofxref-hist.zip",
                                                               headers={"User-Agent": "JustHodl-ProProbe/1.0"}), timeout=60) as resp:
                r.ok("ECB reference rates zip bytes %d" % len(resp.read()))
        except Exception as e:  # noqa: BLE001
            r.warn("ECB zip: %s" % e)


if __name__ == "__main__":
    main()
