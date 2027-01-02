"""ops 7067 - read-only audit: what the system still gets from Massive (Polygon), what the warehouse already holds,
and which free sources answer from the runner. Re-runnable. Nothing is written, nothing is invoked.

Khalid, 2026-11-29 19:38 ET: "i want you to substitute the data i get from massive with free data source ( as much as
you can) bcs they are about to cancel my account".

  1. which provider keys exist (names only, never a value)
  2. what Massive answers today, family by family (status and a count; the key is sent in a header and never printed)
  3. what the warehouse holds of it: the price banks, the Polygon bank's datasets, the FMP whole-market file
  4. the FMP whole-market file against Massive's, session by session (the candidate for the daily bars)
  5. free sources, asked from the runner without a key: do they answer, and what do they carry
"""
from datetime import date, datetime, timedelta, timezone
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
NAME = "ops_7067_massive_dependency_audit"
BUCKET = "justhodl-dashboard-live"
UA = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36"
MASK = re.compile(r"(api_?key=|apikey=|token=|Bearer\s+)[A-Za-z0-9_\-\.]+", re.I)
ADDR = re.compile(r"[A-Za-z0-9._%+\-]+\x40[A-Za-z0-9.\-]+\.[A-Za-z]{2,}")
PROVIDERS = re.compile(r"massive|polygon|alpaca|tiingo|twelve|finnhub|alpha.?vantage|eodhd|stooq|iex|nasdaq|quandl|ndl|marketstack|fmp|coingecko|cmc|coinmarket|cryptoquant|benzinga|tradier|yahoo", re.I)


def clean(text):
    return ADDR.sub("[address]", MASK.sub(r"\1***", str(text)))


def get(url, headers=None, timeout=30, binary=False, limit=None):
    """-> (status, body or '', seconds). Never raises."""
    t0 = time.time()
    h = {"User-Agent": UA, "Accept": "*/*", "Accept-Encoding": "gzip"}
    h.update(headers or {})
    try:
        req = urllib.request.Request(url, headers=h)
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read(limit) if limit else resp.read()
            if resp.headers.get("Content-Encoding") == "gzip":
                try:
                    raw = gzip.decompress(raw)
                except Exception:               # noqa: BLE001
                    pass
            return resp.status, (raw if binary else raw.decode("utf-8", "replace")), time.time() - t0
    except urllib.error.HTTPError as exc:
        body = b""
        try:
            body = exc.read(600)
        except Exception:                       # noqa: BLE001
            pass
        return exc.code, (body if binary else body.decode("utf-8", "replace")), time.time() - t0
    except Exception as exc:                    # noqa: BLE001
        return 0, (b"" if binary else "%s %s" % (type(exc).__name__, str(exc)[:120])), time.time() - t0


def last_sessions(n, today=None):
    """the n newest weekdays before today (holidays are told by an empty file)"""
    d, out = (today or datetime.now(timezone.utc).date()), []
    while len(out) < n:
        d -= timedelta(days=1)
        if d.weekday() < 5:
            out.append(d)
    return out


def norm(sym):
    """one spelling for a class share or a preferred across vendors: BRK.B = BRK-B = BRK/B; ABCpA = ABC-PA"""
    s = str(sym or "").strip()
    m = re.match(r"^([A-Z]+)p([A-Z]*)$", s)
    if m:
        return m.group(1) + "-P" + m.group(2)
    return re.sub(r"[./ ]", "-", s.upper())


def main():
    from ops_report import report
    s3 = boto3.client("s3", "us-east-1")
    ssm = boto3.client("ssm", "us-east-1")
    now = datetime.now(timezone.utc)
    fails = []
    with report(NAME) as r:
        def say(text):
            r.log(clean(text)[:1900])

        def check(ok, text):
            (r.ok if ok else r.fail)(clean(text)[:1700])
            if not ok:
                fails.append(text)
            return ok

        def read(key):
            try:
                raw = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
            except Exception as exc:            # noqa: BLE001
                return None, "%s" % type(exc).__name__
            if key.endswith(".gz") or raw[:2] == b"\x1f\x8b":
                try:
                    raw = gzip.decompress(raw)
                except Exception:               # noqa: BLE001
                    pass
            return raw, None

        def listing(prefix, pages=400):
            n = size = 0
            first = last = newest = None
            pg = s3.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix=prefix, PaginationConfig={"MaxItems": pages * 1000})
            for page in pg:
                for o in page.get("Contents") or []:
                    n += 1
                    size += o["Size"]
                    k = o["Key"]
                    first = k if first is None or k < first else first
                    last = k if last is None or k > last else last
                    newest = o["LastModified"] if newest is None or o["LastModified"] > newest else newest
            return {"n": n, "mb": round(size / 1e6, 1), "first": first and first[len(prefix):][:44], "last": last and last[len(prefix):][:44], "newest": newest and newest.strftime("%m-%d %H:%M"), "capped": n >= pages * 1000}

        def folders(prefix):
            out = []
            for page in s3.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix=prefix, Delimiter="/"):
                out += [p["Prefix"] for p in page.get("CommonPrefixes") or []]
            return out

        r.heading("7067 - what the system gets from Massive (Polygon), what the warehouse holds, and which free sources answer, %s" % now.isoformat(timespec="minutes"))

        # ------------------------------------------------------------------ 1
        r.section("1. Provider keys the system holds (names only)")
        names = []
        try:
            for page in ssm.get_paginator("describe_parameters").paginate():
                names += [p["Name"] for p in page.get("Parameters") or []]
        except Exception as exc:                # noqa: BLE001
            say("parameter names not listed: %s" % type(exc).__name__)
        mine = sorted(n for n in names if PROVIDERS.search(n))
        say("%d parameters in all; market-data providers by name: %s" % (len(names), mine))
        free_keys = [n for n in mine if re.search(r"alpaca|tiingo|twelve|finnhub|alpha.?vantage|eodhd|tradier", n, re.I)]
        say("keys of providers with a free plan already held: %s" % (free_keys or "none"))

        # ------------------------------------------------------------------ 2
        r.section("2. What Massive answers today (status, count; the key goes in a header)")
        key = None
        for pname in ("/justhodl/massive-api-key", "/justhodl/polygon/api-key", "/justhodl/polygon-api-key"):
            try:
                key = ssm.get_parameter(Name=pname, WithDecryption=True)["Parameter"]["Value"].strip()
                say("the key is read from %s (%d characters, never printed)" % (pname, len(key)))
                break
            except Exception:                   # noqa: BLE001
                continue
        sess = last_sessions(6)
        d0 = None
        served = {}

        def massive(label, path, count=lambda j: j.get("resultsCount") or j.get("count") or len(j.get("results") or j.get("tickers") or []), note=None):
            if not key:
                return None
            st, body, sec = get("https://api.polygon.io" + path, headers={"Authorization": "Bearer " + key}, timeout=40)
            j = {}
            try:
                j = json.loads(body) if body else {}
            except Exception:                   # noqa: BLE001
                pass
            n = None
            try:
                n = count(j) if st == 200 else None
            except Exception:                   # noqa: BLE001
                pass
            served[label] = (st, n)
            jd = j if isinstance(j, dict) else {}
            msg = "" if st == 200 else " - %s" % clean(str(jd.get("message") or jd.get("error") or jd.get("status") or body)[:110])
            say("%-34s HTTP %s  %s  %.1f s%s%s" % (label, st, "" if n is None else "%s results" % n, sec, msg, "" if not note or st != 200 else "  " + note(j)))
            return j if st == 200 else None

        for d in sess:                          # the newest session Massive has whole
            j = massive("grouped daily %s" % d, "/v2/aggs/grouped/locale/us/market/stocks/%s?adjusted=true" % d)
            if j and (j.get("resultsCount") or 0) > 5000:
                d0 = d
                break
        d0 = d0 or sess[0]
        w0 = d0 - timedelta(days=12)
        massive("day bars, one ticker", "/v2/aggs/ticker/SPY/range/1/day/%s/%s?adjusted=true" % (w0, d0))
        massive("day bars, 20 years back", "/v2/aggs/ticker/SPY/range/1/day/2004-01-01/2004-03-01?adjusted=true")
        massive("5-minute bars", "/v2/aggs/ticker/SPY/range/5/minute/%s/%s?adjusted=true&limit=5000" % (d0, d0))
        massive("snapshot, whole market", "/v2/snapshot/locale/us/markets/stocks/tickers?tickers=SPY,AAPL,IWM", count=lambda j: len(j.get("tickers") or []),
                note=lambda j: "fields %s" % sorted((j.get("tickers") or [{}])[0].keys())[:9])
        opt = massive("options chain snapshot", "/v3/snapshot/options/SPY?limit=250&expiration_date.gte=%s" % d0, count=lambda j: len(j.get("results") or []),
                      note=lambda j: "a row holds %s" % sorted((j.get("results") or [{}])[0].keys()))
        massive("option contracts list", "/v3/reference/options/contracts?underlying_ticker=SPY&limit=5", count=lambda j: len(j.get("results") or []))
        massive("tickers list", "/v3/reference/tickers?market=stocks&active=true&limit=5", count=lambda j: len(j.get("results") or []))
        massive("ticker details", "/v3/reference/tickers/AAPL", count=lambda j: 1 if j.get("results") else 0, note=lambda j: "fields %s" % sorted((j.get("results") or {}).keys())[:12])
        massive("splits", "/v3/reference/splits?limit=5", count=lambda j: len(j.get("results") or []))
        massive("dividends", "/v3/reference/dividends?limit=5", count=lambda j: len(j.get("results") or []))
        massive("market holidays", "/v1/marketstatus/upcoming", count=lambda j: len(j) if isinstance(j, list) else 0)
        massive("ETF fund flows (ETF Global)", "/etf-global/v1/fund-flows?composite_ticker=SPY&limit=5", count=lambda j: len(j.get("results") or []),
                note=lambda j: "fields %s" % sorted((j.get("results") or [{}])[0].keys())[:10])
        massive("ETF constituents (ETF Global)", "/etf-global/v1/constituents?composite_ticker=SPY&limit=5", count=lambda j: len(j.get("results") or []))
        massive("ETF profiles (ETF Global)", "/etf-global/v1/profiles?composite_ticker=SPY&limit=5", count=lambda j: len(j.get("results") or []))
        massive("short interest", "/stocks/v1/short-interest?ticker=AAPL&limit=5", count=lambda j: len(j.get("results") or []))
        massive("short volume", "/stocks/v1/short-volume?ticker=AAPL&limit=5", count=lambda j: len(j.get("results") or []))
        massive("crypto day bars", "/v2/aggs/ticker/X:BTCUSD/range/1/day/%s/%s" % (w0, d0))
        massive("currency day bars", "/v2/aggs/ticker/C:EURUSD/range/1/day/%s/%s" % (w0, d0))
        massive("index day bars", "/v2/aggs/ticker/I:SPX/range/1/day/%s/%s" % (w0, d0))
        massive("news", "/v2/reference/news?limit=5", count=lambda j: len(j.get("results") or []))
        massive("related companies", "/v1/related-companies/AAPL", count=lambda j: len(j.get("results") or []))
        massive("last trade (real time)", "/v2/last/trade/SPY", count=lambda j: 1 if j.get("results") else 0)
        ok_now = sorted(k for k, v in served.items() if v[0] == 200)
        say("answering today: %d of %d families asked; refused or gone: %s" % (len(ok_now), len(served), sorted("%s (%s)" % (k, v[0]) for k, v in served.items() if v[0] != 200)))

        # ------------------------------------------------------------------ 3
        r.section("3. What the warehouse holds of it")
        for p in ("data/warm/polygon-full/grouped/", "data/warm/polygon-full/eod/", "data/warm/tv-bars/universe/", "data/warm/fmp-bank/eod-bulk/", "data/warm/fmp/historical-price-eod-full/"):
            try:
                say("%-44s %s" % (p, listing(p)))
            except Exception as exc:            # noqa: BLE001
                say("%s not listed: %s" % (p, type(exc).__name__))
        try:
            say("folders of data/warm/polygon-full/: %s" % [f.split("/")[-2] for f in folders("data/warm/polygon-full/")])
        except Exception as exc:                # noqa: BLE001
            say("folders not listed: %s" % type(exc).__name__)
        tm, _e = read("data/warm/polygon-full/today-manifest.json")
        if tm:
            try:
                j = json.loads(tm)
                say("the forming-bar file: %s" % {k: j.get(k) for k in ("session", "as_of", "n_forming", "n", "delay_minutes", "written_at") if k in j})
            except Exception:                   # noqa: BLE001
                pass
        try:
            bank = folders("data/warm/polygon-bank/")
        except Exception:                       # noqa: BLE001
            bank = []
        say("the Polygon bank has %d folders" % len(bank))
        for f in bank:
            try:
                say("   %-34s %s" % (f.split("/")[-2], listing(f, pages=120)))
            except Exception as exc:            # noqa: BLE001
                say("   %s not listed: %s" % (f, type(exc).__name__))
        cov, _e = read("data/provider-coverage.json")
        if cov:
            try:
                j = json.loads(cov)
                blocks = j.get("providers") or j
                for name, b in (blocks.items() if isinstance(blocks, dict) else []):
                    if re.search(r"polygon|massive", str(name), re.I) and isinstance(b, dict):
                        say("the coverage document on %s (%s): %s" % (name, j.get("generated_at") or j.get("as_of"), {k: (len(v) if isinstance(v, (list, dict)) else v) for k, v in b.items()}))
                        for k in ("refused", "untested", "skipped"):
                            v = b.get(k)
                            if isinstance(v, (list, dict)) and v:
                                say("   %s: %s" % (k, (list(v)[:30] if isinstance(v, dict) else v[:30])))
            except Exception as exc:            # noqa: BLE001
                say("coverage document not read: %s" % type(exc).__name__)

        # ------------------------------------------------------------------ 4
        r.section("4. The FMP whole-market file against Massive's, session by session")

        gkeys = {}
        for page in s3.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix="data/warm/polygon-full/grouped/"):
            for o in page.get("Contents") or []:
                m = re.search(r"(\d{4}-\d{2}-\d{2})", o["Key"])
                if m:
                    gkeys[m.group(1)] = o["Key"]
        say("Massive's whole-market sessions in the warehouse: %d, %s to %s; a key looks like %s" % (len(gkeys), min(gkeys or [None]), max(gkeys or [None]), (sorted(gkeys.values()) or [None])[-1]))
        told = []

        def grouped_of(d):
            k = gkeys.get(str(d))
            if not k:
                return None, []
            raw, err = read(k)
            if not raw:
                return k, []
            j = json.loads(raw)
            rows = j.get("results") if isinstance(j, dict) and "results" in j else (j.get("rows") if isinstance(j, dict) and "rows" in j else j)
            if not told:
                told.append(1)
                say("   its shape: %s; %s" % (type(j).__name__ + (" with " + str(sorted(j.keys())[:10]) if isinstance(j, dict) else ""),
                                                 str(rows[0])[:160] if isinstance(rows, list) and rows else str(list(rows.items())[:1])[:200] if isinstance(rows, dict) else ""))
            if isinstance(rows, dict):
                cols = j.get("fields") or j.get("columns") or ["o", "h", "l", "c", "v"]
                rows = [dict(v, T=t) if isinstance(v, dict) else dict(zip(cols, v), T=t) for t, v in rows.items()]
            return k, [x for x in (rows or []) if isinstance(x, dict)]

        def fmp_of(d):
            k = "data/warm/fmp-bank/eod-bulk/%s/%s.csv.gz" % (d.year, d)
            raw, err = read(k)
            if not raw:
                return k, [], []
            rd = csv.DictReader(io.StringIO(raw.decode("utf-8", "replace")))
            rows = list(rd)
            return k, rows, rd.fieldnames or []

        compared = 0
        for d in last_sessions(8):
            if compared >= 3:
                break
            try:
                gk, g = grouped_of(d)
                fk, f, cols = fmp_of(d)
            except Exception as exc:            # noqa: BLE001
                say("%s: not read: %s %s" % (d, type(exc).__name__, str(exc)[:120]))
                continue
            if not g or not f:
                say("%s: Massive's file %s (%d rows), FMP's file %s (%d rows) - not both there" % (d, gk, len(g), fk.split("/")[-1], len(f)))
                continue
            compared += 1
            P = {norm(x.get("T")): x for x in g if x.get("T") and isinstance(x.get("c"), (int, float))}
            F = {}
            for x in f:
                try:
                    F[norm(x.get("symbol"))] = (float(x.get("open") or 0), float(x.get("high") or 0), float(x.get("low") or 0), float(x.get("close") or 0), float(x.get("volume") or 0))
                except Exception:               # noqa: BLE001
                    continue
            both = [t for t in P if t in F and (P[t].get("c") or 0) > 0 and F[t][3] > 0]
            dc = [abs(F[t][3] / P[t]["c"] - 1) for t in both]
            ohlc = [t for t in both if all(abs((F[t][i] or 0) / (P[t].get(k) or 1e-9) - 1) < 0.002 for i, k in enumerate(("o", "h", "l", "c")))]
            vr = sorted(F[t][4] / P[t]["v"] for t in both if (P[t].get("v") or 0) > 0 and F[t][4] > 0)
            dv = sorted(((P[t].get("c") or 0) * (P[t].get("v") or 0), t) for t in P if t not in F)
            say("%s: Massive %d tickers, FMP %d symbols (columns %s); in both %d = %.1f%% of Massive's" % (d, len(P), len(F), cols, len(both), 100.0 * len(both) / max(1, len(P))))
            say("   close: equal within 0.01%% on %.1f%%, within 0.1%% on %.1f%%, within 1%% on %.1f%%; open, high, low and close all within 0.2%% on %.1f%%" % (
                100.0 * sum(1 for x in dc if x < 1e-4) / max(1, len(dc)), 100.0 * sum(1 for x in dc if x < 1e-3) / max(1, len(dc)), 100.0 * sum(1 for x in dc if x < 1e-2) / max(1, len(dc)), 100.0 * len(ohlc) / max(1, len(both))))
            if vr:
                say("   volume, FMP over Massive: median %.3f, a tenth of names under %.3f, a tenth over %.3f" % (statistics.median(vr), vr[len(vr) // 10], vr[-len(vr) // 10]))
            say("   in Massive's and not in FMP's: %d tickers; the most traded of them: %s" % (len(dv), [t for _x, t in dv[-14:]][::-1]))
            say("   in FMP's and not in Massive's: %d symbols (other countries' listings, funds, OTC): e.g. %s" % (len([t for t in F if t not in P]), sorted(t for t in F if t not in P)[:8]))
            for t in ("SPY", "AAPL", "BRK-B", "IWM"):
                if t in P and t in F:
                    say("   %-6s Massive o h l c v %s | FMP %s" % (t, [P[t].get(k) for k in ("o", "h", "l", "c", "v")], list(F[t])))

        # ------------------------------------------------------------------ 5
        r.section("5. Free sources, asked from the runner without a key")
        ds = d0.strftime("%Y%m%d")

        def probe(label, url, tell, headers=None, binary=False, limit=None):
            st, body, sec = get(url, headers=headers, binary=binary, limit=limit)
            try:
                what = tell(body) if st == 200 else clean(str(body)[:100] if not binary else "")
            except Exception as exc:            # noqa: BLE001
                what = "answered, not read: %s %s" % (type(exc).__name__, str(exc)[:80])
            say("%-40s HTTP %s  %.1f s  %s" % (label, st, sec, what))
            return st, body

        def csv_tail(b):
            rows = [x for x in b.strip().splitlines() if x]
            return "%d rows, header %s, last row %s" % (len(rows) - 1, rows[0][:60], rows[-1][:70])

        probe("Stooq, one symbol's daily history", "https://stooq.com/q/d/l/?s=spy.us&i=d", csv_tail)
        probe("Stooq, 5-minute bars", "https://stooq.com/q/d/l/?s=spy.us&i=5", csv_tail)

        def cboe_chain(b):
            j = json.loads(b)
            d = j.get("data") or {}
            o = d.get("options") or []
            return "%d contracts, as of %s; the underlying holds %s; a contract holds %s" % (len(o), j.get("timestamp"), sorted(k for k in d if k != "options")[:14], sorted(o[0].keys()) if o else None)

        cb = {}
        for sym in ("SPY", "AAPL", "PLUG", "_SPX"):
            st, body = probe("Cboe delayed options chain %s" % sym, "https://cdn.cboe.com/api/global/delayed_quotes/options/%s.json" % sym, cboe_chain)
            if st == 200 and sym == "SPY":
                try:
                    cb = {o["option"]: o for o in (json.loads(body).get("data") or {}).get("options") or []}
                except Exception:               # noqa: BLE001
                    pass
        probe("Cboe delayed quote, a stock", "https://cdn.cboe.com/api/global/delayed_quotes/quotes/SPY.json", lambda b: "%s" % {k: v for k, v in list((json.loads(b).get("data") or {}).items())[:16]})
        if opt and cb:
            same = 0
            shown = []
            for x in opt.get("results") or []:
                tk = (x.get("details") or {}).get("ticker", "").replace("O:", "")
                c = cb.get(tk)
                if c:
                    same += 1
                    if len(shown) < 4:
                        shown.append("%s open interest %s / %s, implied volatility %s / %s, delta %s / %s" % (tk, x.get("open_interest"), c.get("open_interest"), round(x.get("implied_volatility") or 0, 4), c.get("iv"),
                                                                                                             round((x.get("greeks") or {}).get("delta") or 0, 4), c.get("delta")))
            say("Massive's SPY chain against Cboe's: %d of %d of Massive's first contracts are in Cboe's %d; Massive / Cboe: %s" % (same, len(opt.get("results") or []), len(cb), shown))

        def symdir(b):
            rows = b.strip().splitlines()
            return "%d rows, columns %s" % (len(rows) - 2, rows[0][:150])

        for f in ("nasdaqlisted", "otherlisted", "nasdaqtraded"):
            probe("Nasdaq Trader symbol directory, %s" % f, "https://www.nasdaqtrader.com/dynamic/SymDir/%s.txt" % f, symdir)

        NH = {"Accept": "application/json, text/plain, */*", "Origin": "https://www.nasdaq.com", "Referer": "https://www.nasdaq.com/"}

        def screener(b):
            j = json.loads(b)
            d = j.get("data") or {}
            rows = d.get("rows") or (d.get("table") or {}).get("rows") or (d.get("data") or {}).get("rows") or []
            return "%d rows, as of %s, a row holds %s" % (len(rows), d.get("asof") or d.get("asOf") or (d.get("data") or {}).get("asof"), sorted(rows[0].keys()) if rows else sorted(d.keys())[:8])

        probe("Nasdaq screener, every stock", "https://api.nasdaq.com/api/screener/stocks?tableonly=true&limit=25&offset=0&download=true", screener, headers=NH)
        probe("Nasdaq screener, every ETF", "https://api.nasdaq.com/api/screener/etf?tableonly=true&limit=25&offset=0&download=true", screener, headers=NH)
        probe("Nasdaq, one symbol's quote", "https://api.nasdaq.com/api/quote/SPY/info?assetclass=etf", lambda b: "%s" % {k: v for k, v in list(((json.loads(b).get("data") or {}).get("primaryData") or {}).items())[:8]}, headers=NH)
        probe("Nasdaq, one symbol's daily history", "https://api.nasdaq.com/api/quote/SPY/historical?assetclass=etf&fromdate=%s&todate=%s&limit=20" % (w0, d0),
              lambda b: "%s rows, a row holds %s" % ((((json.loads(b).get("data") or {}).get("tradesTable") or {}).get("rows") or [None]).__len__(), (((json.loads(b).get("data") or {}).get("tradesTable") or {}).get("rows") or [{}])[0]), headers=NH)
        probe("Nasdaq, one symbol's option chain", "https://api.nasdaq.com/api/quote/SPY/option-chain?assetclass=etf&limit=20", lambda b: "keys %s" % sorted((json.loads(b).get("data") or {}).keys())[:8], headers=NH)

        def ychart(b):
            res = ((json.loads(b).get("chart") or {}).get("result") or [{}])[0]
            ts = res.get("timestamp") or []
            return "%d bars, last %s, meta %s" % (len(ts), ts and datetime.fromtimestamp(ts[-1], timezone.utc).isoformat(timespec="minutes"), {k: (res.get("meta") or {}).get(k) for k in ("regularMarketPrice", "regularMarketVolume", "dataGranularity", "exchangeName")})

        probe("Yahoo chart, daily", "https://query1.finance.yahoo.com/v8/finance/chart/SPY?interval=1d&range=1mo", ychart)
        probe("Yahoo chart, 5-minute", "https://query1.finance.yahoo.com/v8/finance/chart/SPY?interval=5m&range=5d", ychart)
        probe("FINRA daily short-sale volume", "https://cdn.finra.org/equity/regsho/daily/CNMSshvol%s.txt" % ds, lambda b: "%d rows, header %s, SPY %s" % (len(b.splitlines()) - 1, b.splitlines()[0], next((x for x in b.splitlines() if "|SPY|" in x), None)))
        probe("OCC, open interest by series", "https://marketdata.theocc.com/series-search?symbolType=U&symbol=SPY", lambda b: "%d lines; line 7: %s" % (len(b.splitlines()), (b.splitlines() + [""] * 8)[7][:110]))
        probe("OCC, daily volume by symbol", "https://marketdata.theocc.com/daily-volume-statistics?reportDate=%s&format=csv" % ds, lambda b: "%d lines, first %s" % (len(b.splitlines()), b.splitlines()[0][:110] if b else ""))
        probe("SPDR, a fund's daily NAV and shares file", "https://www.ssga.com/us/en/intermediary/etfs/library-content/products/fund-data/etfs/us/navhist-us-en-spy.xlsx", lambda b: "%d bytes (a spreadsheet)" % len(b), binary=True)
        probe("SPDR, a fund's daily holdings file", "https://www.ssga.com/us/en/intermediary/etfs/library-content/products/fund-data/etfs/us/holdings-daily-us-en-spy.xlsx", lambda b: "%d bytes (a spreadsheet)" % len(b), binary=True)
        probe("iShares, a fund's daily holdings file", "https://www.ishares.com/us/products/239726/ishares-core-sp-500-etf/1467271812596.ajax?fileType=csv&fileName=IVV_holdings&dataType=fund",
              lambda b: "%d lines; the head says %s" % (len(b.splitlines()), [x[:60] for x in b.splitlines()[:9] if x.strip()]))
        probe("Invesco, a fund's daily holdings file", "https://www.invesco.com/us/financial-products/etfs/holdings/main/holdings/0?audienceType=Investor&action=download&ticker=QQQ", lambda b: "%d lines, header %s" % (len(b.splitlines()), b.splitlines()[0][:120] if b else ""))
        probe("Vanguard, a fund's price and NAV", "https://investor.vanguard.com/investment-products/etfs/profile/api/VOO/price", lambda b: "%s" % str(json.loads(b))[:200])
        probe("Coinbase, daily candles", "https://api.exchange.coinbase.com/products/BTC-USD/candles?granularity=86400", lambda b: "%d candles, newest %s" % (len(json.loads(b)), json.loads(b)[0]))
        probe("Kraken, daily candles", "https://api.kraken.com/0/public/OHLC?pair=XBTUSD&interval=1440", lambda b: "%d candles" % len(list((json.loads(b).get("result") or {}).values())[0]))
        probe("Binance, daily candles", "https://api.binance.com/api/v3/klines?symbol=BTCUSDT&interval=1d&limit=5", lambda b: "%d candles" % len(json.loads(b)))
        probe("ECB, daily reference rates", "https://www.ecb.europa.eu/stats/eurofxref/eurofxref-daily.xml", lambda b: "%d currencies, %s" % (b.count("currency="), re.search(r"time='([\d-]+)'", b).group(1)))
        probe("Frankfurter, daily rates on the dollar", "https://api.frankfurter.dev/v1/latest?base=USD", lambda b: "%d currencies, %s" % (len(json.loads(b).get("rates") or {}), json.loads(b).get("date")))
        probe("Treasury, daily par yield curve", "https://home.treasury.gov/resource-center/data-chart-center/interest-rates/daily-treasury-rates.csv/all/%s?type=daily_treasury_yield_curve&field_tdr_date_value_month=%s&page&_format=csv" % (d0.strftime("%Y%m"), d0.strftime("%Y%m")), csv_tail)

        r.kv(failed_checks=len(fails), massive_families_asked=len(served), massive_families_answering=len(ok_now), newest_whole_session=str(d0), fmp_sessions_compared=compared)
        if fails:
            r.fail("%d checks failed" % len(fails))
            raise SystemExit(1)
        r.ok("audit done: nothing was written, nothing was invoked")


if __name__ == "__main__":
    main()
