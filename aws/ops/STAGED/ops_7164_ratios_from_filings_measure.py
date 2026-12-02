#!/usr/bin/env python3
"""ops 7164 - can the stock ratios (P/E, P/S, P/B, ROE) be worked out for free from what the warehouse already holds?
A measure, read-only, before anything is built (Khalid, 2026-12-02: "there has to be either free sources and cheap
sources to get these and all the stock ratios such as p/e from").

For 45 US companies (25 of the largest + 20 picked at random):
  ours   the company's own filings with the SEC (the raw facts justhodl-xbrl-fundamentals keeps) -> the last twelve
         months of earnings per share, net income and revenue, and the newest shareholders' equity; the price bank's
         newest close; the share count on the details document -> P/E, P/S, P/B, ROE
  FMP's  ratios-ttm and key-metrics-ttm of the same ticker (what 44 engines ask FMP for today)

READ-ONLY: objects are read; FMP is asked 90 light requests (two a ticker); nothing is invoked or written.  The FMP key
is read from the parameter store and never logged; an address carrying it is never logged.  No identifier is printed.
"""
from datetime import date, datetime, timezone
from pathlib import Path
import gzip
import json
import random
import re
import sys
import time
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7164_ratios_from_filings_measure"
LIVE = "justhodl-dashboard-live"
_MASK = [(re.compile(r"(api_?key=|apikey=|token=)[^&\s\"']*", re.I), r"\1***"), (re.compile(r"[\w.+-]+\x40[\w-]+\.[\w.-]+"), "***")]
LARGE = ["AAPL", "MSFT", "NVDA", "AMZN", "JPM", "XOM", "KO", "PG", "JNJ", "WMT", "HD", "UNH", "CVX", "PEP", "COST", "ABBV", "MRK", "CSCO", "ORCL", "CRM", "NFLX", "TSLA", "MCD", "IBM", "CAT"]
TAGS = {"eps": ("EarningsPerShareDiluted",), "income": ("NetIncomeLoss", "ProfitLoss"),
        "revenue": ("RevenueFromContractWithCustomerExcludingAssessedTax", "Revenues", "SalesRevenueNet", "RevenueFromContractWithCustomerIncludingAssessedTax"),
        "equity": ("StockholdersEquity", "StockholdersEquityIncludingPortionAttributableToNoncontrollingInterest")}


def clean(text):
    text = str(text)
    for pat, rep in _MASK:
        text = pat.sub(rep, text)
    return text


def days(a, b):
    return (date.fromisoformat(b) - date.fromisoformat(a)).days


def flows(facts, tags):
    """Every period a company reported for the first tag it uses lately: {(start, end): value}, the latest filing's word."""
    best = {}
    for tag in tags:
        units = ((facts.get("us-gaap") or {}).get(tag) or {}).get("units") or {}
        got = {}
        for rows in units.values():
            for o in rows:
                if o.get("start") and o.get("end") and isinstance(o.get("val"), (int, float)):
                    k = (o["start"], o["end"])
                    if k not in got or str(o.get("filed")) > got[k][1]:
                        got[k] = (float(o["val"]), str(o.get("filed")))
        if got and (not best or max(e for _, e in got) > max(e for _, e in best)):
            best = got
    return {k: v[0] for k, v in best.items()}


def instant(facts, tags):
    best = None
    for tag in tags:
        for rows in (((facts.get("us-gaap") or {}).get(tag) or {}).get("units") or {}).values():
            for o in rows:
                if not o.get("start") and o.get("end") and isinstance(o.get("val"), (int, float)):
                    k = (o["end"], str(o.get("filed")))
                    if best is None or k > best[0]:
                        best = (k, float(o["val"]))
    return (best[1], best[0][0]) if best else (None, None)


def ttm(periods):
    """The last twelve months of a flow: the newest year reported, plus the year so far, less the same stretch a year before."""
    years = {k: v for k, v in periods.items() if 350 <= days(*k) <= 380}
    if not years:
        return None, None
    fy = max(years, key=lambda k: k[1])
    part = [k for k in periods if k[1] > fy[1] and abs(days(fy[1], k[0]) - 1) <= 7 and days(*k) < 300]
    if not part:
        return years[fy], fy[1]
    cur = max(part, key=lambda k: k[1])
    before = [k for k in periods if abs(days(k[0], cur[0]) - 365) <= 10 and abs(days(k[1], cur[1]) - 365) <= 10]
    if not before:
        return None, cur[1]
    return years[fy] + periods[cur] - periods[before[0]], cur[1]


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")

    def read(key):
        body = s3.get_object(Bucket=LIVE, Key=key)["Body"].read()
        return json.loads(gzip.decompress(body) if body[:2] == b"\x1f\x8b" else body)

    with report(NAME) as r:
        def say(text, limit=1900):
            r.log(clean(text)[:limit])

        now = datetime.now(timezone.utc)
        r.heading("7164 - the ratios worked out from SEC filings, beside FMP's (read-only), %s" % now.isoformat(timespec="minutes"))
        doc = read("data/warm/polygon-bank/tickers-stocks-active/latest.json.gz")
        listed = {x["ticker"]: x for x in (doc if isinstance(doc, list) else doc.get("results") or [])}
        index = read("data/xbrl-fundamentals-index.json")
        have = index.get("tickers")
        have = set(have if isinstance(have, list) and have and isinstance(have[0], str) else [x.get("ticker") for x in have] if isinstance(have, list) else have or [])
        random.seed(5)
        pool = sorted(t for t, x in listed.items() if x.get("type") == "CS" and t in have and t not in LARGE and "." not in t)
        sample = LARGE + random.sample(pool, 20)
        key = boto3.client("ssm", region_name="us-east-1").get_parameter(Name="/justhodl/fmp/api-key", WithDecryption=True)["Parameter"]["Value"]

        def fmp(path, t):
            time.sleep(0.25)
            try:
                req = urllib.request.Request("https://financialmodelingprep.com/stable/%s?symbol=%s&apikey=%s" % (path, t, key), headers={"User-Agent": "justhodl-ops/1.0"})
                with urllib.request.urlopen(req, timeout=30) as resp:
                    got = json.loads(resp.read())
                return got[0] if isinstance(got, list) and got else {}
            except Exception as e:                           # noqa: BLE001
                return {"_error": type(e).__name__}

        rows, misses = [], []
        for t in sample:
            try:
                small = read("data/xbrl-fundamentals/%s.json" % t)
                raw = read("data/xbrl-raw/CIK%010d.json" % int(small.get("cik")))
                facts = raw.get("facts") or {}
                eps, eps_end = ttm(flows(facts, TAGS["eps"]))
                income, _ = ttm(flows(facts, TAGS["income"]))
                revenue, _ = ttm(flows(facts, TAGS["revenue"]))
                equity, eq_end = instant(facts, TAGS["equity"])
                hist = read("data/warm/fmp/historical-price-eod-full/%s.json.gz" % t)
                hist = hist if isinstance(hist, list) else hist.get("historical") or []
                newest = max(hist, key=lambda x: str(x.get("date")))
                price = float(newest["close"])
                det = read("data/warm/polygon-bank/ticker-details/%s.json.gz" % t)
                det = (det.get("results") if isinstance(det, dict) else None) or {}
                shares = det.get("weighted_shares_outstanding")
                cap = price * shares if shares else None
                ours = {"pe": price / eps if eps and eps > 0 else None, "ps": cap / revenue if cap and revenue else None,
                        "pb": cap / equity if cap and equity and equity > 0 else None, "roe": income / equity if income is not None and equity and equity > 0 else None}
                a, b = fmp("ratios-ttm", t), fmp("key-metrics-ttm", t)
                theirs = {"pe": a.get("priceToEarningsRatioTTM"), "ps": a.get("priceToSalesRatioTTM"), "pb": a.get("priceToBookRatioTTM"), "roe": b.get("returnOnEquityTTM")}
                rows.append((t, ours, theirs, eps_end, eq_end, a.get("_error") or b.get("_error")))
            except Exception as e:                           # noqa: BLE001
                misses.append((t, type(e).__name__))
        del key
        say("companies measured: %d of %d; not read: %s" % (len(rows), len(sample), misses))
        say("FMP's fields seen: ratios-ttm %s; errors %s" % (sorted(k for k in ("priceToEarningsRatioTTM", "priceToSalesRatioTTM", "priceToBookRatioTTM") if any(th.get(n) is not None for _, _, th, _, _, _ in rows for n in ("pe", "ps", "pb"))),
                                                         sorted({e for *_, e in rows if e})))
        for name, label in (("pe", "P/E"), ("ps", "P/S"), ("pb", "P/B"), ("roe", "ROE")):
            pairs = [(t, o[name], th[name]) for t, o, th, _, _, _ in rows if isinstance(o.get(name), (int, float)) and isinstance(th.get(name), (int, float)) and th[name] > 0 and o[name] > 0]
            both_none = sum(1 for t, o, th, _, _, _ in rows if o.get(name) is None and not (isinstance(th.get(name), (int, float)) and th[name] > 0))
            only_fmp = [t for t, o, th, _, _, _ in rows if o.get(name) is None and isinstance(th.get(name), (int, float)) and th[name] > 0]
            d = sorted(abs(o / th - 1) * 100 for _, o, th in pairs)
            if d:
                within = lambda x: sum(1 for v in d if v <= x)                          # noqa: E731
                say("%s: both give one for %d companies: within 2%% on %d, 5%% on %d, 10%% on %d; median %.1f%% apart | neither gives one (a loss, or no figure): %d | only FMP: %s" % (
                    label, len(d), within(2), within(5), within(10), d[len(d) // 2], both_none, only_fmp))
                far = sorted(pairs, key=lambda p: -abs(p[1] / p[2] - 1))[:6]
                say("   the furthest apart (ticker, ours, FMP's): %s" % [(t, round(o, 2), round(th, 2)) for t, o, th in far])
        for t, o, th, eps_end, eq_end, _ in rows[:10]:
            fmt = lambda x: {k: (round(v, 3) if isinstance(v, (int, float)) else None) for k, v in x.items()}        # noqa: E731
            say("   %s: ours %s (twelve months to %s, equity of %s) | FMP %s" % (t, fmt(o), eps_end, eq_end, fmt(th)))
        r.ok("measured")


if __name__ == "__main__":
    main()
