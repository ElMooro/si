#!/usr/bin/env python3
"""ops 7931 - READ ONLY: is AAPL's low one-year correlation with SPY in the chart's daily file real, or a data fault?

Follows ops 7930. Reads the same tickers from the FMP end-of-day bank (data/warm/fmp/historical-price-eod-full/<T>.json.gz)
and from the chart's banked file (data/warm/tv-bars/universe/US__<T>.json.gz), lines them up by date, counts days where the
closes disagree by more than 0.5%, and works out one-year beta and correlation to SPY from each. Nothing is written. Ends green.
"""
from datetime import datetime, timezone
from pathlib import Path
import gzip
import json
import math
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7931_beta_sources_probe"
BUCKET = "justhodl-dashboard-live"
SYMS = ["AAPL", "MSFT", "NVDA", "XLK", "SPY"]


def get(s3, key):
    body = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
    try:
        body = gzip.decompress(body)
    except OSError:
        pass
    return json.loads(body)


def fmp(s3, sym):
    rows = get(s3, "data/warm/fmp/historical-price-eod-full/%s.json.gz" % sym)
    if isinstance(rows, dict):
        rows = rows.get("historical") or rows.get("rows") or []
    return {r["date"]: float(r.get("adjClose") or r["close"]) for r in rows if r.get("date") and r.get("close")}


def tv(s3, sym):
    doc = get(s3, "data/warm/tv-bars/universe/US__%s.json.gz" % sym)
    out = {}
    for r in doc.get("bars") or []:
        t, c = (r.get("time"), r.get("close")) if isinstance(r, dict) else (r[0], r[4])
        if t > 1e11:
            t /= 1000.0
        out[datetime.fromtimestamp(t, tz=timezone.utc).strftime("%Y-%m-%d")] = float(c)
    return out


def stats(a, b, days):
    keys = [d for d in days if d in a and d in b]
    ra, rb = [], []
    for i in range(1, len(keys)):
        ra.append(a[keys[i]] / a[keys[i - 1]] - 1)
        rb.append(b[keys[i]] / b[keys[i - 1]] - 1)
    n = len(ra)
    if n < 20:
        return None
    ma, mb = sum(ra) / n, sum(rb) / n
    cov = sum((x - ma) * (y - mb) for x, y in zip(ra, rb))
    va = sum((x - ma) ** 2 for x in ra)
    vb = sum((y - mb) ** 2 for y in rb)
    return {"n": n, "beta": round(cov / vb, 3), "corr": round(cov / math.sqrt(va * vb), 3)}


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3")
    with report(NAME) as r:
        r.heading("Beta sources probe")
        F, T = {}, {}
        for s in SYMS:
            try:
                F[s] = fmp(s3, s)
            except Exception as e:  # noqa: BLE001
                r.warn("fmp %s: %s" % (s, str(e)[:200]))
            try:
                T[s] = tv(s3, s)
            except Exception as e:  # noqa: BLE001
                r.warn("tv %s: %s" % (s, str(e)[:200]))
        spy_days = sorted(F.get("SPY", {}))[-253:]
        for s in SYMS:
            if s not in F or s not in T:
                continue
            both = [d for d in spy_days if d in F[s] and d in T[s]]
            off = [(d, T[s][d], F[s][d]) for d in both if abs(T[s][d] / F[s][d] - 1) > 0.005]
            r.ok("%s: last-year days in both %d, closes off by >0.5%% on %d days, first ones %s" % (s, len(both), len(off), off[:12]))
            r.ok("%s missing from chart file: %s" % (s, [d for d in spy_days if d in F[s] and d not in T[s]][:15]))
            if s != "SPY":
                r.ok("%s vs SPY 1Y  FMP %s  chart file %s" % (s, stats(F[s], F["SPY"], spy_days), stats(T[s], T.get("SPY", {}), spy_days)))
        if "AAPL" in F:
            r.ok("AAPL FMP last 10 %s" % [(d, F["AAPL"][d]) for d in sorted(F["AAPL"])[-10:]])


if __name__ == "__main__":
    main()
