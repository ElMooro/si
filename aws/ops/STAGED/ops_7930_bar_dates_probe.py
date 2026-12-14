#!/usr/bin/env python3
"""ops 7930 - READ ONLY probe: why the chart's beta of AAPL to SPY reads 0.58 (correlation 0.35).

Khalid, 2026-12-14: "Also make sure you have beta." The chart pairs daily returns by the UTC date of each bar. This reads the
banked daily bars for AAPL, MSFT, SPY and XLK, lists the time of day the stamps carry over the last 300 bars, any day that
appears twice or close-to-close jumps, and the one-year correlation when paired by UTC date versus by trading-day order.
Nothing is written. Ends green; fails only when it cannot run.
"""
from datetime import datetime, timezone
from collections import Counter
from pathlib import Path
import gzip
import json
import math
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7930_bar_dates_probe"
BUCKET = "justhodl-dashboard-live"
SYMS = ["AAPL", "MSFT", "SPY", "XLK"]


def load(s3, sym):
    body = s3.get_object(Bucket=BUCKET, Key="data/warm/tv-bars/universe/US__%s.json.gz" % sym)["Body"].read()
    try:
        body = gzip.decompress(body)
    except OSError:
        pass
    return json.loads(body)


def rows_of(doc):
    rows = doc.get("bars") or doc.get("d") or doc.get("ohlc") or doc.get("data") if isinstance(doc, dict) else doc
    out = []
    for r in rows or []:
        if isinstance(r, dict):
            t, c = r.get("time") or r.get("t"), r.get("close") or r.get("c")
        else:
            t, c = r[0], r[4] if len(r) > 4 else None
        if isinstance(t, str):
            t = datetime.fromisoformat(t.replace("Z", "+00:00")).replace(tzinfo=timezone.utc).timestamp() if "T" in t else datetime.strptime(t, "%Y-%m-%d").replace(tzinfo=timezone.utc).timestamp()
        if t and t > 1e11:
            t = t / 1000.0
        if t and c:
            out.append((float(t), float(c)))
    out.sort()
    return out


def utc(t):
    return datetime.fromtimestamp(t, tz=timezone.utc)


def corr(x, y):
    n = len(x)
    if n < 20:
        return None
    mx, my = sum(x) / n, sum(y) / n
    sxy = sum((a - mx) * (b - my) for a, b in zip(x, y))
    sxx = sum((a - mx) ** 2 for a in x)
    syy = sum((b - my) ** 2 for b in y)
    return sxy / math.sqrt(sxx * syy) if sxx and syy else None


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3")
    with report(NAME) as r:
        r.heading("Bar dates probe")
        data = {}
        for s in SYMS:
            try:
                doc = load(s3, s)
                r.log("%s top keys %s" % (s, list(doc.keys())[:15] if isinstance(doc, dict) else "list"))
                rows = rows_of(doc)
                data[s] = rows
                tail = rows[-300:]
                hours = Counter(utc(t).strftime("%H:%M") for t, _ in tail)
                days = Counter(utc(t).strftime("%Y-%m-%d") for t, _ in tail)
                dup = [d for d, n in days.items() if n > 1]
                wk = Counter(utc(t).strftime("%a") for t, _ in tail)
                jumps = [(utc(tail[i][0]).strftime("%Y-%m-%d %H:%M"), round(tail[i][1] / tail[i - 1][1] - 1, 4)) for i in range(1, len(tail)) if abs(tail[i][1] / tail[i - 1][1] - 1) > 0.12]
                r.ok("%s bars %d first %s last %s" % (s, len(rows), utc(rows[0][0]).isoformat(), utc(rows[-1][0]).isoformat()))
                r.ok("%s last-300 stamp times %s weekdays %s duplicate days %s big jumps %s" % (s, dict(hours.most_common(6)), dict(wk), dup[:10], jumps[:10]))
                r.ok("%s last 8 %s" % (s, [(utc(t).strftime("%Y-%m-%d %H:%M"), c) for t, c in rows[-8:]]))
            except Exception as e:  # noqa: BLE001
                r.warn("%s: %s" % (s, str(e)[:300]))
        for a, b in (("AAPL", "SPY"), ("AAPL", "XLK"), ("MSFT", "SPY"), ("XLK", "SPY")):
            if a not in data or b not in data:
                continue
            def rets(rows):
                return {utc(rows[i][0]).strftime("%Y-%m-%d"): rows[i][1] / rows[i - 1][1] - 1 for i in range(1, len(rows))}
            ra, rb = rets(data[a][-260:]), rets(data[b][-260:])
            keys = sorted(set(ra) & set(rb))
            c0 = corr([ra[k] for k in keys], [rb[k] for k in keys])
            res = {}
            for lag in (-1, 1):
                ka = sorted(ra)
                kb = sorted(rb)
                x, y = [], []
                for i, k in enumerate(kb):
                    j = i + lag
                    if 0 <= j < len(kb) and kb[j] in ra:
                        x.append(ra[kb[j]]); y.append(rb[k])
                res[lag] = corr(x, y)
            r.ok("%s vs %s: shared days %d, corr by UTC date %s, A shifted -1 day %s, +1 day %s" % (a, b, len(keys), c0, res[-1], res[1]))


if __name__ == "__main__":
    main()
