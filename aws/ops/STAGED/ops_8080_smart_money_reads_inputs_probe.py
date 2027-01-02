"""ops 8080 - read-only probe for the smart money market reads (Khalid, 2026-12-16: risk on / risk off, panic,
capitulation, extreme fear, extreme bullish / bearish, caution, for now and the weeks ahead). Measures how far back each
long-history input goes so every read can be tested against history: index ETF prices in the price bank and in
Sharadar, the CFTC bank's years, FRED series (public CSV), the leverage monitor's margin debt layers, AAII and other
banks under data/warm/. Writes nothing. Ends green; fails only if the probe itself can't run."""
import csv
import gzip
import io
import json
import sys
import urllib.request
from pathlib import Path

import boto3

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
from ops_report import report  # noqa: E402

BUCKET = "justhodl-dashboard-live"
UA = {"User-Agent": "Mozilla/5.0 (JustHodl research probe)"}


def fred_span(sid):
    url = "https://fred.stlouisfed.org/graph/fredgraph.csv?id=%s&cosd=1960-01-01" % sid
    with urllib.request.urlopen(urllib.request.Request(url, headers=UA), timeout=60) as h:
        rows = [r for r in csv.reader(io.StringIO(h.read().decode("utf-8"))) if r]
    vals = [r for r in rows[1:] if len(r) > 1 and r[1] not in (".", "")]
    return (vals[0][0], vals[-1][0], len(vals)) if vals else (None, None, 0)


with report("ops_8080_smart_money_reads_inputs_probe") as r:
    s3 = boto3.client("s3", region_name="us-east-1")
    # 1. price bank
    try:
        import price_bank
        b = price_bank.Bank(s3, BUCKET)
        for sym in ("SPY", "QQQ", "IWM", "DIA", "GLD", "SLV", "TLT", "IEF", "HYG", "LQD", "UUP", "USO", "XLF", "SMH"):
            try:
                s = b.equity(sym)
                if s is None or not len(s):
                    r.log("price bank %s: none" % sym)
                    continue
                import datetime as _d
                f = _d.datetime.utcfromtimestamp(s.t[0] / 1000).date()
                l = _d.datetime.utcfromtimestamp(s.t[-1] / 1000).date()
                r.log("price bank %s: %s to %s, %d bars" % (sym, f, l, len(s)))
            except Exception as e:  # noqa: BLE001
                r.log("price bank %s: %s %s" % (sym, type(e).__name__, str(e)[:80]))
        for sym in ("BTC", "X:BTCUSD", "BTCUSD"):
            try:
                s = b.crypto(sym)
                if s is not None and len(s):
                    r.log("price bank crypto %s: %d bars from %s" % (sym, len(s), s.t[0]))
                    break
            except Exception as e:  # noqa: BLE001
                r.log("price bank crypto %s: %s" % (sym, type(e).__name__))
    except Exception as e:  # noqa: BLE001
        r.log("price bank not read: %s %s" % (type(e).__name__, str(e)[:120]))
    # 2. Sharadar fund prices
    try:
        import sharadar_bank as sb
        r.log("sharadar access: %s" % sb.access())
        for sym in ("SPY", "GLD", "TLT", "HYG"):
            try:
                rows = list(sb.query("SFP", {"ticker": sym, "date.lte": "2003-12-31", "qopts.columns": "ticker,date,closeadj"}, max_pages=3))
                ds = sorted(x["date"] for x in rows)
                r.log("sharadar SFP %s before 2004: %d rows, first %s" % (sym, len(ds), ds[0] if ds else None))
            except Exception as e:  # noqa: BLE001
                r.log("sharadar SFP %s: %s %s" % (sym, type(e).__name__, str(e)[:100]))
    except Exception as e:  # noqa: BLE001
        r.log("sharadar not read: %s" % str(e)[:120])
    # 3. CFTC bank
    try:
        import cftc_bank_read as cb
        bank = cb.Bank(s3, BUCKET)
        for rep in ("legacy", "tff", "disagg"):
            try:
                ys = bank.years(rep)
                r.log("cftc %s: %d years, %s to %s" % (rep, len(ys), ys[-1], ys[0]))
            except Exception as e:  # noqa: BLE001
                r.log("cftc %s: %s" % (rep, str(e)[:80]))
        mk = bank.markets()
        for rep, m in (mk or {}).items():
            hits = [(c, v) for c, v in m.items() if any(w in str(v[0]).upper() for w in ("S&P 500", "E-MINI S&P", "GOLD", "10-YEAR", "10 YEAR", "VIX", "BITCOIN", "NASDAQ"))]
            for c, v in hits[:14]:
                r.log("cftc %s market %s %s" % (rep, c, str(v)[:110]))
    except Exception as e:  # noqa: BLE001
        r.log("cftc not read: %s" % str(e)[:120])
    # 4. FRED
    for sid in ("VIXCLS", "VXVCLS", "BAA10Y", "AAA10Y", "BAMLH0A0HYM2", "NFCI", "ANFCI", "STLFSI4", "T10Y2Y", "T10Y3M",
                "SP500", "NASDAQCOM", "DJIA", "WILL5000PR", "DTWEXBGS", "BOGZ1FL663067003Q", "WRMFNS", "WALCL", "TEDRATE",
                "UMCSENT", "ICSA", "DCOILWTICO", "GOLDAMGBD228NLBM"):
        try:
            f, l, n = fred_span(sid)
            r.log("fred %s: %s to %s, %d values" % (sid, f, l, n))
        except Exception as e:  # noqa: BLE001
            r.log("fred %s: %s %s" % (sid, type(e).__name__, str(e)[:60]))
    # 5. documents with histories
    for k in ("data/leverage-monitor.json", "data/aaii-sentiment.json", "data/capitulation.json", "data/risk-regime.json",
              "data/vix-curve.json", "data/margin-debt.json", "data/finra-margin.json", "data/put-call.json",
              "data/cboe-put-call.json", "data/fear-greed.json", "data/sentiment-surveys.json", "data/naaim.json"):
        try:
            d = json.loads(s3.get_object(Bucket=BUCKET, Key=k)["Body"].read())
            longest = []

            def walk(x, p, depth=0):
                if depth > 5:
                    return
                if isinstance(x, list) and len(x) >= 30:
                    first, last = x[0], x[-1]
                    longest.append((len(x), p, str(first)[:90], str(last)[:90]))
                    return
                if isinstance(x, dict):
                    for kk, vv in x.items():
                        walk(vv, p + "." + str(kk), depth + 1)
            walk(d, "")
            longest.sort(reverse=True)
            r.log("doc %s: top keys %s" % (k, list(d.keys())[:14] if isinstance(d, dict) else type(d).__name__))
            for n, p, a, z in longest[:6]:
                r.log("   %s: %d  first %s  last %s" % (p, n, a, z))
        except Exception as e:  # noqa: BLE001
            r.log("doc %s: %s" % (k, type(e).__name__))
    # 6. what banks live under data/warm/ and data/ (names only)
    try:
        for pre in ("data/warm/", "data/bank/", "data/history/"):
            res = s3.list_objects_v2(Bucket=BUCKET, Prefix=pre, Delimiter="/")
            names = [c["Prefix"][len(pre):] for c in res.get("CommonPrefixes", [])]
            r.log("%s: %d prefixes: %s" % (pre, len(names), ", ".join(names)[:1500]))
        res = s3.list_objects_v2(Bucket=BUCKET, Prefix="data/", Delimiter="/")
        names = [c["Prefix"][5:] for c in res.get("CommonPrefixes", [])]
        hits = [n for n in names if any(w in n for w in ("aaii", "sentiment", "margin", "put", "vix", "capit", "risk", "fear", "naaim", "cot", "cftc", "flow", "breadth", "fund"))]
        r.log("data/ prefixes about sentiment/risk: %s" % ", ".join(hits)[:1500])
    except Exception as e:  # noqa: BLE001
        r.log("listing: %s" % str(e)[:100])
    r.ok("probe finished")
