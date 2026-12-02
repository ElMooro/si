#!/usr/bin/env python3
"""ops 7140 - what FMP gives for the chart's proxy routes (/quotes, /stream, /ohlc, /poly/ref), beside Massive's own.
READ-ONLY: about twenty light requests to FMP and eight to Massive; nothing is invoked or written.
Field names, counts and stamps are printed - never a key, never an address that carries one.
"""
from datetime import datetime, timedelta, timezone
from pathlib import Path
import json
import re
import sys
import time
import urllib.error
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7140_worker_stand_in_probe"
_MASK = [(re.compile(r"(api_?key=|apikey=|token=|Bearer\s+)[^&\s\"']*", re.I), r"\1***"), (re.compile(r"[\w.+-]+\x40[\w-]+\.[\w.-]+"), "***")]
FMP = "https://financialmodelingprep.com/stable/"


def clean(text):
    text = str(text)
    for pat, rep in _MASK:
        text = pat.sub(rep, text)
    return text


def main():
    import boto3
    from ops_report import report
    ssm = boto3.client("ssm", region_name="us-east-1")
    fkey = ssm.get_parameter(Name="/justhodl/fmp/api-key", WithDecryption=True)["Parameter"]["Value"]
    mkey = ssm.get_parameter(Name="/justhodl/massive-api-key", WithDecryption=True)["Parameter"]["Value"]
    now = datetime.now(timezone.utc)
    with report(NAME) as r:
        def say(text, limit=1700):
            r.log(clean(text)[:limit])

        def fmp(path):
            url = FMP + path + ("&" if "?" in path else "?") + "apikey=" + fkey
            try:
                with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": "JustHodl-ops/1.0"}), timeout=25) as resp:
                    raw = resp.read()
                    return json.loads(raw), len(raw), None
            except urllib.error.HTTPError as e:
                return None, 0, "HTTP %s" % e.code
            except Exception as e:                           # noqa: BLE001
                return None, 0, type(e).__name__

        def massive(path):
            time.sleep(1.3)
            try:
                with urllib.request.urlopen(urllib.request.Request("https://api.polygon.io" + path, headers={"Authorization": "Bearer " + mkey, "User-Agent": "JustHodl-ops/1.0"}), timeout=25) as resp:
                    return json.loads(resp.read()), None
            except urllib.error.HTTPError as e:
                return None, "HTTP %s" % e.code
            except Exception as e:                           # noqa: BLE001
                return None, type(e).__name__

        r.heading("7140 - FMP for the chart's proxy routes, beside Massive (read-only), %s" % now.isoformat(timespec="minutes"))
        r.section("1. quotes: many symbols in one request")
        for path in ("batch-quote?symbols=AAPL,MSFT,BRK-B,SPY,NOPEX", "quote?symbol=AAPL", "batch-quote-short?symbols=AAPL,MSFT", "quote?symbol=AAPL,MSFT"):
            d, n, why = fmp(path)
            if why or not isinstance(d, list):
                say("%s: %s" % (path.split("?")[0] + "?" + path.split("?")[1][:22], why or type(d).__name__ + " " + json.dumps(d)[:160]))
                continue
            say("%s: %d rows, %d bytes; fields %s" % (path.split("?")[0], len(d), n, sorted(d[0]) if d else None))
            if d:
                x = d[0]
                stamp = x.get("timestamp")
                say("   %s: price %s, open %s, dayHigh %s, dayLow %s, previousClose %s, volume %s, change %s, pct %s, stamp %s (%s)" % (
                    x.get("symbol"), x.get("price"), x.get("open"), x.get("dayHigh"), x.get("dayLow"), x.get("previousClose"), x.get("volume"), x.get("change"),
                    x.get("changePercentage", x.get("changesPercentage")), stamp, datetime.fromtimestamp(stamp, timezone.utc).isoformat(timespec="seconds") if isinstance(stamp, (int, float)) else None))
                say("   symbols answered: %s" % [y.get("symbol") for y in d])
        m, why = massive("/v2/snapshot/locale/us/markets/stocks/tickers?tickers=AAPL,MSFT,BRK.B,SPY")
        if m:
            for t in m.get("tickers") or []:
                say("   Massive %s: lastTrade %s, min.c %s, day %s, prevDay.c %s, updated %s" % (t.get("ticker"), (t.get("lastTrade") or {}).get("p"), (t.get("min") or {}).get("c"),
                                                                                              json.dumps(t.get("day")), (t.get("prevDay") or {}).get("c"), t.get("updated")))
        else:
            say("   Massive snapshot: %s" % why)

        r.section("2. bars finer than a day")
        a, b = (now - timedelta(days=6)).date().isoformat(), now.date().isoformat()
        for iv in ("1min", "5min", "15min", "30min", "1hour", "4hour"):
            d, n, why = fmp("historical-chart/%s?symbol=AAPL&from=%s&to=%s" % (iv, a, b))
            if why or not isinstance(d, list) or not d:
                say("%s: %s" % (iv, why or json.dumps(d)[:140]))
                continue
            dates = sorted(x["date"] for x in d)
            days = sorted({x[:10] for x in dates})
            first_day = [x for x in dates if x[:10] == days[-1]]
            say("%s: %d rows, %d KB, fields %s; %s .. %s; sessions %s; the newest session runs %s .. %s (%d bars)" % (
                iv, len(d), n // 1000, sorted(d[0]), dates[0], dates[-1], days, first_day[0][11:], first_day[-1][11:], len(first_day)))
        d, n, why = fmp("historical-chart/5min?symbol=AAPL&from=%s&to=%s" % ((now - timedelta(days=40)).date().isoformat(), b))
        if isinstance(d, list) and d:
            say("5min asked over 40 days: %d rows from %s to %s (%d KB)" % (len(d), min(x["date"] for x in d), max(x["date"] for x in d), n // 1000))
        d5, n, why = fmp("historical-chart/5min?symbol=AAPL&from=%s&to=%s" % (a, b))
        m, why = massive("/v2/aggs/ticker/AAPL/range/5/minute/%s/%s?adjusted=true&sort=asc&limit=50000" % (a, b))
        if m and isinstance(d5, list):
            mr = m.get("results") or []
            ms = [datetime.fromtimestamp(x["t"] / 1000, timezone.utc) for x in mr]
            say("Massive 5 minute over the same days: %d bars, %s .. %s; hours of day (UTC) %s .. %s" % (len(mr), ms[0].isoformat(timespec="minutes") if ms else None,
                                                                                                    ms[-1].isoformat(timespec="minutes") if ms else None,
                                                                                                    min(s.strftime("%H:%M") for s in ms) if ms else None, max(s.strftime("%H:%M") for s in ms) if ms else None))
            # FMP's stamps are New York's clock: line them up with Massive's (UTC) through the hour difference that fits best
            by = {x["t"] // 1000: x for x in mr}
            best = None
            for hours in (4, 5):
                hit, close = 0, 0
                for x in d5:
                    ts = int(datetime.strptime(x["date"], "%Y-%m-%d %H:%M:%S").replace(tzinfo=timezone.utc).timestamp()) + hours * 3600
                    if ts in by:
                        hit += 1
                        close += 1 if abs(x["close"] / by[ts]["c"] - 1) <= 0.001 else 0
                if best is None or hit > best[1]:
                    best = (hours, hit, close)
            say("FMP's 5-minute bars are New York's clock (UTC-%d): %d of FMP's %d bars sit on one of Massive's stamps; close within 0.1%% on %d" % (best[0], best[1], len(d5), best[2]))
        else:
            say("Massive 5 minute: %s" % why)

        r.section("3. what the chart's panels read (/poly/ref)")
        for path, label in (("profile?symbol=AAPL", "profile"), ("dividends?symbol=AAPL&limit=5", "dividends"), ("splits?symbol=AAPL&limit=5", "splits"),
                            ("news/stock?symbols=AAPL&limit=5", "news"), ("stock-peers?symbol=AAPL", "peers"),
                            ("technical-indicators/rsi?symbol=AAPL&periodLength=14&timeframe=1day", "rsi"), ("shares-float?symbol=AAPL", "float")):
            d, n, why = fmp(path)
            if why or not isinstance(d, list) or not d:
                say("%s: %s" % (label, why or json.dumps(d)[:140]))
                continue
            say("%s: %d rows, fields %s" % (label, len(d), sorted(d[0])))
        for path, label in (("/v3/reference/tickers/AAPL", "ticker"), ("/v3/reference/dividends?ticker=AAPL&limit=2&order=desc", "dividends"), ("/v3/reference/splits?ticker=AAPL&limit=2&order=desc", "splits"),
                            ("/v2/reference/news?ticker=AAPL&limit=2&order=desc&sort=published_utc", "news"), ("/v1/related-companies/AAPL", "related"),
                            ("/v1/indicators/rsi/AAPL?timespan=day&window=14&limit=3&order=desc", "rsi")):
            m, why = massive(path)
            if not m:
                say("Massive %s: %s" % (label, why))
                continue
            res = m.get("results")
            one = res[0] if isinstance(res, list) and res else res
            if label == "rsi":
                one = (res or {}).get("values", [{}])[0] if isinstance(res, dict) else one
                say("Massive rsi: results holds %s; a value %s" % (sorted(res) if isinstance(res, dict) else type(res).__name__, json.dumps(one)[:120]))
                continue
            say("Massive %s: %s row(s), fields %s" % (label, len(res) if isinstance(res, list) else 1, sorted(one) if isinstance(one, dict) else type(one).__name__))
        r.ok("read")


if __name__ == "__main__":
    main()
