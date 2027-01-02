"""ops 7068 - read-only dry probe: the candidates to stand in for Massive, measured against Massive's own figures
while the account still answers. Re-runnable. Nothing is written, nothing is invoked. No key is printed.

  1. FMP's whole-market end-of-day file for the newest sessions, against Massive's banked file of the same day
  2. FMP's whole-exchange quote files (the stand-in for the delayed snapshot) and its intraday bars: do they answer,
     how many names, how many bytes a pull costs
  3. FMP's splits, dividends and news
  4. the EODHD and Alpha Vantage keys the system already holds: what their free plans give
  5. Cboe's delayed option chains with a browser's headers, against Massive's chain
  6. Nasdaq's public screeners against Massive's closes; its option chain; OCC's open interest
"""
from datetime import datetime, timedelta, timezone
from pathlib import Path
import csv
import gzip
import io
import json
import re
import statistics
import sys
import time
import urllib.error
import urllib.request

import boto3

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7068_massive_substitutes_dry_probe"
BUCKET = "justhodl-dashboard-live"
UA = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36"
MASK = re.compile(r"(api_?key=|apikey=|api_token=|token=|Bearer\s+)[A-Za-z0-9_\-\.]+", re.I)
ADDR = re.compile(r"[A-Za-z0-9._%+\-]+\x40[A-Za-z0-9.\-]+\.[A-Za-z]{2,}")
FMP = "https://financialmodelingprep.com/stable/"


def clean(text):
    return ADDR.sub("[address]", MASK.sub(r"\1***", str(text)))


def get(url, headers=None, timeout=60):
    """-> (status, text, bytes on the wire, seconds). Never raises."""
    t0 = time.time()
    h = {"User-Agent": UA, "Accept": "*/*", "Accept-Encoding": "gzip"}
    h.update(headers or {})
    try:
        with urllib.request.urlopen(urllib.request.Request(url, headers=h), timeout=timeout) as resp:
            raw = resp.read()
            wire = len(raw)
            if resp.headers.get("Content-Encoding") == "gzip" or raw[:2] == b"\x1f\x8b":
                try:
                    raw = gzip.decompress(raw)
                except Exception:               # noqa: BLE001
                    pass
            return resp.status, raw.decode("utf-8", "replace"), wire, time.time() - t0
    except urllib.error.HTTPError as exc:
        body = b""
        try:
            body = exc.read(2000)
            if body[:2] == b"\x1f\x8b":
                body = gzip.decompress(body)
        except Exception:                       # noqa: BLE001
            pass
        return exc.code, body.decode("utf-8", "replace")[:300], len(body), time.time() - t0
    except Exception as exc:                    # noqa: BLE001
        return 0, "%s %s" % (type(exc).__name__, str(exc)[:120]), 0, time.time() - t0


def norm(sym):
    s = str(sym or "").strip()
    m = re.match(r"^([A-Z]+)p([A-Z]*)$", s)
    if m:
        return m.group(1) + "-P" + m.group(2)
    return re.sub(r"[./ ]", "-", s.upper())


def num(x):
    try:
        return float(str(x).replace("$", "").replace(",", "").replace("%", ""))
    except Exception:                           # noqa: BLE001
        return None


def main():
    from ops_report import report
    s3 = boto3.client("s3", "us-east-1")
    ssm = boto3.client("ssm", "us-east-1")
    now = datetime.now(timezone.utc)
    fails = []
    with report(NAME) as r:
        def say(text):
            r.log(clean(text)[:1900])

        def secret(name):
            try:
                return ssm.get_parameter(Name=name, WithDecryption=True)["Parameter"]["Value"].strip()
            except Exception:                   # noqa: BLE001
                return None

        def read(key):
            try:
                raw = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
                return gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw
            except Exception:                   # noqa: BLE001
                return None

        r.heading("7068 - the stand-ins for Massive, measured against Massive's own figures, %s" % now.isoformat(timespec="minutes"))
        fmp, mas, eod, av = secret("/justhodl/fmp/api-key"), secret("/justhodl/massive-api-key"), secret("/justhodl/eodhd_api"), secret("/justhodl/alphavantage/api-key")
        say("keys read (never printed): FMP %s, Massive %s, EODHD %s, Alpha Vantage %s" % tuple("yes" if k else "NO" for k in (fmp, mas, eod, av)))
        fmp = fmp or ""

        # Massive's banked sessions
        gkeys = {}
        for page in s3.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix="data/warm/polygon-full/grouped/2026/"):
            for o in page.get("Contents") or []:
                m = re.search(r"(\d{4}-\d{2}-\d{2})", o["Key"])
                if m:
                    gkeys[m.group(1)] = o["Key"]
        days = sorted(gkeys)[-3:]
        wire_total = 0

        # ------------------------------------------------------------------ 1
        r.section("1. FMP's whole-market end-of-day file against Massive's")
        P_last = {}
        for d in days:
            g = json.loads(read(gkeys[d]) or b"{}").get("results") or []
            P = {norm(x.get("T")): x for x in g if x.get("T") and isinstance(x.get("c"), (int, float)) and x["c"] > 0}
            P_last = P
            st, body, wire, sec = get(FMP + "eod-bulk?date=%s&apikey=%s" % (d, fmp), timeout=120)
            wire_total += wire
            if st != 200 or not body:
                say("%s: FMP's file HTTP %s in %.1f s - %s" % (d, st, sec, clean(body[:120])))
                continue
            rd = csv.DictReader(io.StringIO(body))
            F, dates = {}, {}
            for x in rd:
                c = num(x.get("close"))
                if c and c > 0:
                    F[norm(x.get("symbol"))] = (num(x.get("open")), num(x.get("high")), num(x.get("low")), c, num(x.get("volume")) or 0, num(x.get("adjClose")))
                    dates[x.get("date")] = dates.get(x.get("date"), 0) + 1
            both = [t for t in P if t in F]
            dc = [abs(F[t][3] / P[t]["c"] - 1) for t in both]
            ohlc = [t for t in both if all(F[t][i] and abs(F[t][i] / (P[t].get(k) or 1e-9) - 1) < 0.002 for i, k in enumerate(("o", "h", "l", "c")))]
            vr = sorted(F[t][4] / P[t]["v"] for t in both if (P[t].get("v") or 0) > 0 and F[t][4] > 0)
            miss = sorted((((P[t].get("c") or 0) * (P[t].get("v") or 0)), t) for t in P if t not in F)
            dollars = sum((x.get("c") or 0) * (x.get("v") or 0) for x in P.values()) or 1
            say("%s: FMP's file HTTP 200, %.1f MB on the wire, %.1f s, %d symbols (columns %s; dates in it %s)" % (d, wire / 1e6, sec, len(F), rd.fieldnames, dict(sorted(dates.items(), key=lambda kv: -kv[1])[:3])))
            say("   Massive has %d tickers; FMP has %d of them = %.1f%% of the names and %.2f%% of the day's dollars traded" % (
                len(P), len(both), 100.0 * len(both) / max(1, len(P)), 100.0 * sum(P[t]["c"] * (P[t].get("v") or 0) for t in both) / dollars))
            say("   close equal within 0.01%% on %.2f%% of them, within 0.1%% on %.2f%%, within 1%% on %.2f%%; open, high, low and close all within 0.2%% on %.2f%%" % (
                100.0 * sum(1 for x in dc if x < 1e-4) / max(1, len(dc)), 100.0 * sum(1 for x in dc if x < 1e-3) / max(1, len(dc)), 100.0 * sum(1 for x in dc if x < 1e-2) / max(1, len(dc)), 100.0 * len(ohlc) / max(1, len(both))))
            if vr:
                say("   volume, FMP over Massive: median %.3f; a tenth of the names under %.3f, a tenth over %.3f; equal within 2%% on %.1f%%" % (
                    statistics.median(vr), vr[len(vr) // 10], vr[-max(1, len(vr) // 10)], 100.0 * sum(1 for x in vr if abs(x - 1) < 0.02) / len(vr)))
            far = sorted(((abs(F[t][3] / P[t]["c"] - 1), t) for t in both), reverse=True)[:8]
            say("   furthest apart on the close: %s" % [(t, P[t]["c"], F[t][3]) for _x, t in far])
            say("   in Massive's and not in FMP's: %d tickers; the most traded: %s" % (len(miss), [t for _x, t in miss[-16:]][::-1]))
            for t in ("SPY", "AAPL", "BRK-B", "IWM"):
                if t in P and t in F:
                    say("   %-6s Massive o h l c v vw n %s | FMP o h l c v adj %s" % (t, [P[t].get(k) for k in ("o", "h", "l", "c", "v", "vw", "n")], list(F[t])))

        # ------------------------------------------------------------------ 2
        r.section("2. FMP's whole-exchange quotes and intraday bars")
        Q = {}
        for ex in ("NASDAQ", "NYSE", "AMEX"):
            st, body, wire, sec = get(FMP + "batch-exchange-quote?exchange=%s&short=false&apikey=%s" % (ex, fmp), timeout=120)
            wire_total += wire
            rows = []
            try:
                rows = json.loads(body) if st == 200 else []
            except Exception:                   # noqa: BLE001
                pass
            if not isinstance(rows, list):
                rows = []
            for x in rows:
                if isinstance(x, dict) and x.get("symbol"):
                    Q[norm(x["symbol"])] = x
            ts = sorted(x.get("timestamp") for x in rows if isinstance(x, dict) and x.get("timestamp"))
            say("%-7s HTTP %s, %.2f MB on the wire, %.1f s, %d rows; a row holds %s; stamps %s to %s%s" % (
                ex, st, wire / 1e6, sec, len(rows), sorted(rows[0].keys()) if rows else None,
                ts and datetime.fromtimestamp(ts[0], timezone.utc).isoformat(timespec="minutes"), ts and datetime.fromtimestamp(ts[-1], timezone.utc).isoformat(timespec="minutes"), "" if st == 200 else " - " + clean(body[:120])))
        if Q and P_last:
            both = [t for t in P_last if t in Q and num(Q[t].get("price"))]
            dc = [abs(num(Q[t]["price"]) / P_last[t]["c"] - 1) for t in both]
            full = [t for t in both if all(num(Q[t].get(k)) for k in ("open", "dayHigh", "dayLow", "price", "volume"))]
            say("the three files together: %d symbols; %d of Massive's %d tickers (%.1f%%); price equal to Massive's close of %s within 0.1%% on %.1f%%; %d carry open, high, low, price and volume" % (
                len(Q), len(both), len(P_last), 100.0 * len(both) / max(1, len(P_last)), days[-1], 100.0 * sum(1 for x in dc if x < 1e-3) / max(1, len(dc)), len(full)))
            for t in ("SPY", "AAPL"):
                if t in Q:
                    say("   %s: %s" % (t, {k: Q[t].get(k) for k in ("price", "open", "dayHigh", "dayLow", "volume", "previousClose", "timestamp", "exchange")}))
        for label, path in (("batch quote, a few names", "batch-quote?symbols=SPY,AAPL,IWM"), ("5-minute bars, one name", "historical-chart/5min?symbol=SPY&from=%s&to=%s" % (days[-1], days[-1])),
                            ("1-minute bars, one name", "historical-chart/1min?symbol=SPY&from=%s&to=%s" % (days[-1], days[-1])), ("1-hour bars, one name", "historical-chart/1hour?symbol=SPY&from=%s&to=%s" % (days[0], days[-1])),
                            ("daily bars, one name, since 1990", "historical-price-eod/full?symbol=SPY&from=1990-01-01&to=1993-03-01")):
            st, body, wire, sec = get(FMP + path + "&apikey=" + fmp)
            wire_total += wire
            n, first = None, None
            try:
                j = json.loads(body)
                n, first = len(j), (j[-1] if isinstance(j, list) and j else None)
            except Exception:                   # noqa: BLE001
                pass
            say("%-34s HTTP %s, %d rows, %.2f MB, %.1f s; earliest row %s%s" % (label, st, n or 0, wire / 1e6, sec, str(first)[:150], "" if st == 200 else " - " + clean(body[:120])))

        # ------------------------------------------------------------------ 3
        r.section("3. FMP's splits, dividends, news")
        w0 = (datetime.strptime(days[-1], "%Y-%m-%d") - timedelta(days=30)).date()
        for label, path in (("splits calendar, 30 days", "splits-calendar?from=%s&to=%s" % (w0, days[-1])), ("dividends calendar, 30 days", "dividends-calendar?from=%s&to=%s" % (w0, days[-1])),
                            ("stock news, latest", "news/stock-latest?limit=20"), ("market holidays", "holidays-by-exchange?exchange=NASDAQ"), ("market hours", "exchange-market-hours?exchange=NASDAQ")):
            st, body, wire, sec = get(FMP + path + "&apikey=" + fmp)
            wire_total += wire
            n, one = None, None
            try:
                j = json.loads(body)
                n, one = len(j), (j[0] if isinstance(j, list) and j else j)
            except Exception:                   # noqa: BLE001
                pass
            say("%-30s HTTP %s, %s rows; a row: %s%s" % (label, st, n, str(one)[:170], "" if st == 200 else " - " + clean(body[:120])))
        say("FMP bytes on the wire for this whole probe: %.1f MB" % (wire_total / 1e6))

        # ------------------------------------------------------------------ 4
        r.section("4. The EODHD and Alpha Vantage keys already held")
        if eod:
            for label, url in (("EODHD whole US market, last day", "https://eodhd.com/api/eod-bulk-last-day/US?fmt=json&api_token=" + eod), ("EODHD one name, daily", "https://eodhd.com/api/eod/SPY.US?fmt=json&from=%s&api_token=%s" % (w0, eod)),
                               ("EODHD one name, delayed quote", "https://eodhd.com/api/real-time/SPY.US?fmt=json&api_token=" + eod), ("EODHD one name, 5-minute bars", "https://eodhd.com/api/intraday/SPY.US?fmt=json&interval=5m&api_token=" + eod),
                               ("EODHD plan", "https://eodhd.com/api/user?api_token=" + eod)):
                st, body, wire, sec = get(url)
                n = None
                try:
                    j = json.loads(body)
                    n = len(j) if isinstance(j, list) else None
                    if label == "EODHD plan" and isinstance(j, dict):
                        body = str({k: j.get(k) for k in ("subscriptionType", "apiRequests", "dailyRateLimit", "paymentMethod") if k in j})
                except Exception:               # noqa: BLE001
                    pass
                say("%-34s HTTP %s, %s rows, %.2f MB - %s" % (label, st, n, wire / 1e6, clean(body[:150])))
        if av:
            st, body, wire, sec = get("https://www.alphavantage.co/query?function=TIME_SERIES_DAILY&symbol=SPY&apikey=" + av)
            say("Alpha Vantage one name, daily       HTTP %s - %s" % (st, clean(body[:160]).replace("\n", " ")))

        # ------------------------------------------------------------------ 5
        r.section("5. Cboe's delayed option chains against Massive's")
        chain = None
        for label, h in (("a browser's headers", {"Accept": "application/json, text/plain, */*", "Origin": "https://www.cboe.com", "Referer": "https://www.cboe.com/", "Accept-Language": "en-US,en;q=0.9",
                                                    "Sec-Fetch-Site": "same-site", "Sec-Fetch-Mode": "cors", "Sec-Fetch-Dest": "empty"}),
                         ("a plain client", {"User-Agent": "python-requests/2.32.3", "Accept": "*/*"}), ("curl", {"User-Agent": "curl/8.5.0", "Accept": "*/*"})):
            for host in ("https://cdn.cboe.com/api/global/delayed_quotes/options/SPY.json", "https://www.cboe.com/delayed_quote/api/options/SPY"):
                st, body, wire, sec = get(host, headers=h)
                what = ""
                if st == 200:
                    try:
                        j = json.loads(body)
                        o = (j.get("data") or {}).get("options") or []
                        what = "%d contracts as of %s; a contract holds %s" % (len(o), j.get("timestamp"), sorted(o[0].keys()) if o else None)
                        chain = chain or {x["option"]: x for x in o}
                    except Exception as exc:    # noqa: BLE001
                        what = "answered, not read (%s)" % type(exc).__name__
                say("%-22s %-70s HTTP %s %.2f MB %s" % (label, host[8:78], st, wire / 1e6, what or clean(body[:60]).replace("\n", " ")))
        if chain and mas:
            st, body, wire, sec = get("https://api.polygon.io/v3/snapshot/options/SPY?limit=250&expiration_date.gte=%s" % days[-1], headers={"Authorization": "Bearer " + mas})
            try:
                res = json.loads(body).get("results") or []
            except Exception:                   # noqa: BLE001
                res = []
            same, oi, shown = 0, [], []
            for x in res:
                tk = (x.get("details") or {}).get("ticker", "").replace("O:", "")
                c = chain.get(tk)
                if c:
                    same += 1
                    if x.get("open_interest") and c.get("open_interest"):
                        oi.append(c["open_interest"] / x["open_interest"])
                    if len(shown) < 5 and (x.get("open_interest") or 0) > 500:
                        shown.append("%s open interest %s / %s, implied volatility %s / %s, delta %s / %s" % (tk, x.get("open_interest"), c.get("open_interest"), round(x.get("implied_volatility") or 0, 4), c.get("iv"),
                                                                                                             round((x.get("greeks") or {}).get("delta") or 0, 4), c.get("delta")))
            say("Massive's first %d SPY contracts: %d are in Cboe's chain of %d; open interest Cboe over Massive, median %s; Massive / Cboe: %s" % (len(res), same, len(chain), oi and round(statistics.median(oi), 3), shown))

        # ------------------------------------------------------------------ 6
        r.section("6. Nasdaq's public screeners and option chain, OCC's open interest")
        NH = {"Accept": "application/json, text/plain, */*", "Origin": "https://www.nasdaq.com", "Referer": "https://www.nasdaq.com/"}
        st, body, wire, sec = get("https://api.nasdaq.com/api/screener/stocks?tableonly=true&limit=25&offset=0&download=true", headers=NH)
        S = {}
        try:
            for x in (json.loads(body).get("data") or {}).get("rows") or []:
                S[norm(x.get("symbol"))] = x
        except Exception:                       # noqa: BLE001
            pass
        if S and P_last:
            both = [t for t in P_last if t in S and num(S[t].get("lastsale"))]
            dc = [abs(num(S[t]["lastsale"]) / P_last[t]["c"] - 1) for t in both]
            vr = sorted(num(S[t].get("volume")) / P_last[t]["v"] for t in both if (P_last[t].get("v") or 0) > 0 and num(S[t].get("volume")))
            say("stocks screener: HTTP %s, %.2f MB, %d rows; %d of Massive's %d tickers; last sale equal to Massive's close of %s within 0.1%% on %.1f%%; volume over Massive's, median %s" % (
                st, wire / 1e6, len(S), len(both), len(P_last), days[-1], 100.0 * sum(1 for x in dc if x < 1e-3) / max(1, len(dc)), vr and round(statistics.median(vr), 3)))
        else:
            say("stocks screener: HTTP %s, %d rows - %s" % (st, len(S), clean(body[:100])))
        st, body, wire, sec = get("https://api.nasdaq.com/api/screener/etf?tableonly=true&limit=25&offset=0&download=true", headers=NH)
        try:
            d = json.loads(body).get("data") or {}
            inner = d.get("data") if isinstance(d.get("data"), dict) else d
            rows = inner.get("rows") or (inner.get("table") or {}).get("rows") or []
            E = {norm(x.get("symbol")): x for x in rows if isinstance(x, dict)}
            both = [t for t in P_last if t in E and num(E[t].get("lastSalePrice") or E[t].get("lastsale"))]
            say("ETF screener: HTTP %s, %.2f MB, %d rows as of %s; a row holds %s; %d of them are Massive tickers" % (st, wire / 1e6, len(rows), d.get("dataAsOf"), sorted(rows[0].keys()) if rows else sorted(inner.keys())[:8], len(both)))
        except Exception as exc:                # noqa: BLE001
            say("ETF screener: HTTP %s, not read (%s) %s" % (st, type(exc).__name__, clean(body[:120])))
        for label, url in (("option chain, one name", "https://api.nasdaq.com/api/quote/SPY/option-chain?assetclass=etf&limit=5000&fromdate=all&todate=all&excode=oprac&callput=callput&money=all&type=all"),
                           ("option greeks, one name", "https://api.nasdaq.com/api/quote/SPY/option-chain/greeks?assetclass=etf"), ("5-minute chart, one name", "https://api.nasdaq.com/api/quote/SPY/chart?assetclass=etf")):
            st, body, wire, sec = get(url, headers=NH)
            what = ""
            try:
                d = json.loads(body).get("data") or {}
                rows = (d.get("table") or {}).get("rows") or d.get("chart") or []
                what = "%s rows of %s; keys %s; a row: %s" % (len(rows), d.get("totalRecord"), sorted(d.keys())[:8], str(rows[3] if len(rows) > 3 else rows[:1])[:260])
            except Exception as exc:            # noqa: BLE001
                what = "not read (%s) %s" % (type(exc).__name__, clean(body[:80]))
            say("%-26s HTTP %s %.2f MB %s" % (label, st, wire / 1e6, what))
        st, body, wire, sec = get("https://marketdata.theocc.com/series-search?symbolType=U&symbol=SPY")
        try:
            rows = [x.split("\t") for x in body.splitlines()[6:] if x.strip()]
            tot = sum(int(x[-2] or 0) + int(x[-1] or 0) if x[-1].strip().isdigit() and x[-2].strip().isdigit() else 0 for x in rows)
            say("OCC series for SPY: HTTP %s, %d series; header lines %s; a row %s; call + put open interest summed %s" % (st, len(rows), [x[:90] for x in body.splitlines()[:6] if x.strip()][:4], rows[0] if rows else None, tot))
        except Exception as exc:                # noqa: BLE001
            say("OCC series: HTTP %s not read (%s)" % (st, type(exc).__name__))

        r.kv(failed_checks=len(fails), sessions_compared=len(days), fmp_mb=round(wire_total / 1e6, 1))
        r.ok("dry probe done: nothing was written, nothing was invoked")


if __name__ == "__main__":
    main()
