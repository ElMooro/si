#!/usr/bin/env python3
"""ops 16404 - READ-ONLY.  Hong Kong's government bond yields after 2015 at the Hong Kong Monetary Authority, and which dollar
exchange rate files the warehouse keeps, for the world yield curves engine (Khalid Dec 23 19:31 UTC)."""
import gzip
import json
import pathlib
import sys
import urllib.request
from concurrent.futures import ThreadPoolExecutor

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
BUCKET = "justhodl-dashboard-live"
BASE = "https://api.hkma.gov.hk/public/market-data-and-statistics/"
B = BASE + "monthly-statistical-bulletin/"
JOBS = [B + "gov-bond/instit-bond-price-yield-daily?segment=Benchmark&pagesize=5", B + "gov-bond/instit-bond-price-yield-endperiod?segment=Benchmark&pagesize=5", B + "gov-bond/instit-bond-price-yield-daily?segment=Benchmark&pagesize=5&offset=2000",
        B + "gov-bond/institutional-bond-price-yield-daily?segment=Benchmark&pagesize=5", BASE + "daily-monetary-statistics/daily-figures-exchange-fund-bills-notes?pagesize=5",
        B + "efbn/efbn-indicative-pricing-daily?pagesize=3", B + "efbn/efbn-yield-daily?pagesize=3", B + "efbn/indicative-price-yield-endperiod?pagesize=3", B + "gov-bond/gov-bond-yield-endperiod?pagesize=3", B + "gov-bond/instit-bond-price-yield-endperiod?pagesize=3"]


def ask(u):
    try:
        with urllib.request.urlopen(urllib.request.Request(u, headers={"User-Agent": "Mozilla/5.0"}), timeout=40) as r:
            return r.read().decode()
    except Exception as ex:  # noqa: BLE001
        return repr(ex)[:120]


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", "us-east-1")
    with report("ops_16404_world_curves_hk") as r:
        with ThreadPoolExecutor(5) as ex:
            for u, t in zip(JOBS, ex.map(ask, JOBS)):
                r.log("%s -> %s" % (u.split("statistics/")[1], t[:900]))
        for c in ("JPY", "GBP", "EUR", "AUD", "NZD", "CAD", "CHF", "MXN", "BRL", "ZAR", "INR", "KRW", "CNY", "NOK", "SEK", "TRY", "IDR", "PLN", "HUF", "MYR"):
            for k in ("USD" + c, c + "USD"):
                try:
                    b = s3.get_object(Bucket=BUCKET, Key="data/warm/fmp/historical-price-eod-full/%s.json.gz" % k)["Body"].read()
                    q = json.loads(gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b)
                    d = sorted((x["date"], x["close"]) for x in q)
                    r.log("%s %d %s %s" % (k, len(d), d[0], d[-1]))
                except Exception as ex:  # noqa: BLE001
                    r.log("%s %s" % (k, repr(ex)[:60]))
        for k in ("beta-leaders-bank/v1/closes.json.gz", "asset-performance-bank/v1/_index.json"):
            try:
                b = s3.get_object(Bucket=BUCKET, Key=k)["Body"].read()
                r.log("%s %d %s" % (k, len(b), (gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b)[:200]))
            except Exception as ex:  # noqa: BLE001
                r.log("%s %s" % (k, repr(ex)[:80]))
        r.ok("done")


if __name__ == "__main__":
    main()
