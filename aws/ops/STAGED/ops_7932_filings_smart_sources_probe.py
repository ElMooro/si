#!/usr/bin/env python3
"""ops 7932 - READ ONLY: shapes of the documents the chart's new Filings, Smart money and Watch tabs would read.

For each market-wide filings document, prints its size, top-level keys, row count and the AAPL / MSFT rows (first few fields).
Also prints the keys of AAPL's smart-money-footprints, institutions and fundamentals-history files. Nothing is written. Ends green.
"""
from pathlib import Path
import gzip
import json
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7932_filings_smart_sources_probe"
BUCKET = "justhodl-dashboard-live"
DOCS = ["data/8k-filings-enriched.json", "data/8k-filings.json", "data/10kq-filings.json", "data/activist-filings.json",
        "data/insider-trades.json", "data/fast-filings.json", "data/sec-filings-intel.json", "data/sec-filing-diff.json"]
TICKERS = ("AAPL", "MSFT", "NVDA")


def get(s3, key):
    o = s3.get_object(Bucket=BUCKET, Key=key)
    body = o["Body"].read()
    n = len(body)
    try:
        body = gzip.decompress(body)
    except OSError:
        pass
    return json.loads(body), n, str(o.get("LastModified"))


def rows_in(d):
    if isinstance(d, list):
        return "<root>", d
    for k, v in (d or {}).items():
        if isinstance(v, list) and v and isinstance(v[0], dict):
            return k, v
    return None, []


def short(x, n=420):
    s = json.dumps(x, default=str)
    return s[:n]


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3")
    with report(NAME) as r:
        r.heading("Filings and smart money sources probe")
        for key in DOCS:
            try:
                d, n, lm = get(s3, key)
            except Exception as e:
                r.warn("%s: %s" % (key, str(e)[:160]))
                continue
            lk, rows = rows_in(d)
            r.ok("%s  %d bytes  modified %s  keys %s  rows under %s: %d" % (key, n, lm, list(d.keys())[:20] if isinstance(d, dict) else "list", lk, len(rows)))
            if rows:
                r.log("  first row keys %s" % list(rows[0].keys())[:30])
                r.log("  first row %s" % short(rows[0]))
                hits = [x for x in rows if any(str(x.get(f) or "").upper() in TICKERS for f in ("ticker", "symbol", "t", "issuer_ticker", "tickers"))]
                r.log("  AAPL/MSFT/NVDA rows %d; first %s" % (len(hits), short(hits[:2], 700)))
            if isinstance(d, dict):
                for k, v in list(d.items())[:12]:
                    if isinstance(v, dict):
                        r.log("  %s: dict keys %s" % (k, list(v.keys())[:15]))
        try:
            lst = s3.list_objects_v2(Bucket=BUCKET, Prefix="data/sec-filings/", MaxKeys=15)
            r.ok("data/sec-filings/ first keys %s" % [(o["Key"], o["Size"]) for o in lst.get("Contents", [])])
        except Exception as e:
            r.warn("list sec-filings: %s" % e)
        for key in ["data/smart-money-footprints/t/AAPL.json", "data/smart-money-footprints/t/XLK.json", "data/institutions/t/AAPL.json",
                    "data/warm/fundamentals-history/t/AAPL.json.gz", "data/etf-universe/s/AAPL.json"]:
            try:
                d, n, lm = get(s3, key)
                r.ok("%s %d bytes keys %s" % (key, n, list(d.keys())[:40]))
                for k in ("legs", "summary", "tape_detail", "fund", "short", "borrow", "dark_pool", "ftd", "insiders"):
                    if isinstance(d.get(k), (dict, list)):
                        r.log("  %s: %s" % (k, short(d[k], 900)))
                if "years" in d:
                    r.log("  years tail %s" % short(d["years"][-3:]))
                    r.log("  quarters tail %s" % short(d["quarters"][-3:]))
                if "holders" in d:
                    r.log("  columns %s holders %d first %s" % (d.get("columns"), len(d["holders"]), short(d["holders"][:2])))
            except Exception as e:
                r.warn("%s: %s" % (key, str(e)[:160]))


if __name__ == "__main__":
    main()
