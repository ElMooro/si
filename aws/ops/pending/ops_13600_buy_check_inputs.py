"""ops 13600 - read-only: inputs for the buy checklist and its screener (Khalid, 2026-12-21 16:59 UTC: "Add 2 engines: first that
would help me analyze a stock, etf or any other asset class i wanna buy ... sp500 trend ... DXY ... credit spread especially ice boa
semiworst ... 10 year us treasury and treausury Auctions ... fred balance sheet and fred liquidity and us securities held outright ...
sofr overnight repo market ... inflation ... CiSS sovereign systematic risk for usa, japan, europe ... frontier markets and emerging
markets ... spain, france, netherlands, finland ... stock own trend ... sector etf and leaders trend ... etf inflow ... accumulation ...
250 ma ... 200 ma ... bollinger band ... 3M support or resistence ... financials, stock issuance, news"; 17:03 UTC: "The 2nd engine would
give a list of stocks and etfs and asset classes that fit that criteria. Also they have to be significantly down from their all time
high at least 50% ... rsi, macd, bollinger bad, double tops, double bottoms, head and shoulders, inverse head and shoulders").

Reads, changes nothing:
  * which daily-bar banks exist and how deep they go (Polygon EOD per ticker, FMP full-history warehouse, TradingView universe,
    world indices bank, quant tools bank, risk / asset performance banks)
  * shapes of the documents the checklist would read (ETF universe stocks / funds tables, leaders, stock order, campaign scan,
    share flows table, factor book index, CISS warehouse, auction desk, repo, world indices history)
  * FRED first / last observations for the macro series, the warehouse copies of the ICE BofA series, Yahoo history depth for
    the dollar index and the world indexes, the ECB's CISS series keys, Treasury FiscalData 10-year auction rows
Writes aws/ops/reports/13600-buy-inputs.json.gz. Exits 1 only when the bucket cannot be read.
"""
import csv
import gzip
import io
import json
import sys
import time
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
from ops_report import report  # noqa: E402

NAME = "ops_13600_buy_check_inputs"
BUCKET = "justhodl-dashboard-live"
OUT = ROOT / "aws" / "ops" / "reports" / "13600-buy-inputs.json.gz"
UA = "JustHodl-BuyCheck-Probe/1.0"
RESOLVER = "https://justhodl-data-proxy.raafouis.workers.dev"
PREFIXES = ["data/warm/polygon-full/eod/", "data/warm/fmp/historical-price-eod-full/", "data/warm/tv-bars/universe/",
            "world-indices-bank/", "quant-tools-bank/v1/", "risk-engine-bank/v1/", "asset-performance-bank/v2/", "data/warm/factor-book/",
            "data/stock-compare/t/", "data/etf-universe/s/", "data/etf-universe/f/", "data/warm/fundamentals-history/t/", "asset-picker-bank/"]
SAMPLES = ["data/warm/polygon-full/eod/AAPL.json.gz", "data/warm/polygon-full/eod/SPY.json.gz", "data/warm/polygon-full/eod/manifest.json",
           "data/warm/fmp/historical-price-eod-full/AAPL.json.gz", "data/warm/fmp/historical-price-eod-full/SPY.json.gz",
           "data/warm/fmp/historical-price-eod-full/XLK.json.gz", "data/warm/fmp/historical-price-eod-full/^GSPC.json.gz",
           "data/warm/tv-bars/universe/US__NVDA.json.gz", "data/warm/tv-bars/universe/US__SPY.json.gz",
           "world-indices-bank/%5EGSPC.json.gz", "world-indices-bank/%5EIBEX.json.gz", "world-indices-bank/%5EOMXH25.json.gz",
           "quant-tools-bank/v1/AAPL.json.gz", "risk-engine-bank/v1/SPY.json.gz", "asset-performance-bank/v2/%5EGSPC.json.gz"]
DOCS = ["data/etf-universe/stocks.json", "data/etf-universe/funds.json", "data/etf-universe/s/NVDA.json", "data/etf-universe/f/XLK.json",
        "data/stock-order.json", "data/leaders.json", "data/campaign-scan.json", "data/campaign-scan/tape.json", "data/share-flows-desk/table.json",
        "data/ciss-stress.json", "data/ciss-sovereign.json", "data/auction-desk.json", "data/repo.json", "data/world-indices/history.json",
        "data/stock-compare/t/NVDA.json", "data/strength.json", "data/finviz-news.json", "data/warm/fundamentals-history/t/NVDA.json.gz",
        "data/quant-tools/spx.json", "data/treasury-buyers.json", "data/top-band.json", "data/warm/factor-book/index.json",
        "data/warm/factor-book/manifest.json", "data/fortress.json", "data/stock-volatility.json"]
FRED = ["DGS10", "WALCL", "WSHOSHO", "WTREGEN", "RRPONTSYD", "SOFR", "IORB", "IOER", "EFFR", "DFF", "DFEDTAR", "DFEDTARU", "DFEDTARL",
        "CPIAUCSL", "CPILFESL", "PCEPILFE", "BAMLH0A0HYM2SYTW", "BAMLH0A0HYM2", "BAMLH0A0HYM2EY", "DTWEXBGS", "DTWEXM", "TEDRATE",
        "BOGMBASE", "TOTRESNS", "WRESBAL", "SOFR99", "RPONTSYD", "NFCI", "STLFSI4", "DEXJPUS", "IRLTLT01JPM156N", "TB3MS", "DTB3"]
YAHOO = ["DX-Y.NYB", "^GSPC", "EEM", "VEIEX", "FRN", "FM", "^IBEX", "^FCHI", "^AEX", "^OMXH25", "^OMXHPI", "EFNL", "^N225", "CL=F", "GC=F",
         "BTC-USD", "^TNX", "HYG", "^MOVE"]
WAREHOUSE = ["BAMLH0A0HYM2SYTW", "BAMLH0A0HYM2", "BAMLH0A3HYC", "WALCL", "SOFR"]


def http(url, timeout=60):
    req = urllib.request.Request(url, headers={"User-Agent": UA, "Accept": "*/*"})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return r.read()


def trim(x, depth=0, lst=4):
    if depth >= 7:
        return "<depth>"
    if isinstance(x, dict):
        keys = list(x)
        out = {k: trim(x[k], depth + 1, lst) for k in keys[:70]}
        if len(keys) > 70:
            out["<more keys>"] = len(keys) - 70
        return out
    if isinstance(x, list):
        if len(x) <= lst + 1:
            return [trim(v, depth + 1, lst) for v in x]
        return [trim(v, depth + 1, lst) for v in x[:lst]] + ["<%d more>" % (len(x) - lst - 1), trim(x[-1], depth + 1, lst)]
    if isinstance(x, str) and len(x) > 300:
        return x[:300] + "..."
    return x


def load(raw):
    if raw[:2] == b"\x1f\x8b":
        raw = gzip.decompress(raw)
    return json.loads(raw)


def span(rows):
    """first / last date and count of a list of rows, whatever the row shape."""
    def day(r):
        if isinstance(r, dict):
            for k in ("date", "d", "t", "time"):
                if k in r:
                    return str(r[k])[:10]
            return None
        if isinstance(r, (list, tuple)) and r:
            return str(r[0])[:10]
        return None
    if not isinstance(rows, list) or not rows:
        return None
    return {"n": len(rows), "first": day(rows[0]), "last": day(rows[-1]), "row0": trim(rows[0], 5), "rowN": trim(rows[-1], 5)}


with report(NAME) as r:
    import boto3
    s3 = boto3.client("s3", region_name="us-east-1")
    out = {"generated_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), "prefixes": {}, "samples": {}, "docs": {}, "fred": {},
           "warehouse": {}, "yahoo": {}, "ecb": {}, "fiscal": {}}
    r.heading("Buy checklist inputs (read only)")
    r.section("1. bank prefixes")
    try:
        s3.head_bucket(Bucket=BUCKET)
    except Exception as e:  # noqa: BLE001
        r.fail("bucket not readable: %s" % e)
        sys.exit(1)

    def count(prefix):
        n, size, keys, newest = 0, 0, [], None
        pg = s3.get_paginator("list_objects_v2")
        try:
            for page in pg.paginate(Bucket=BUCKET, Prefix=prefix):
                for o in page.get("Contents") or []:
                    n += 1
                    size += o["Size"]
                    if len(keys) < 12:
                        keys.append(o["Key"])
                    lm = o["LastModified"].isoformat()
                    newest = lm if newest is None or lm > newest else newest
                if n > 60000:
                    break
        except Exception as e:  # noqa: BLE001
            return {"error": str(e)[:200]}
        return {"n": n, "mb": round(size / 1e6, 1), "first_keys": keys, "newest_write": newest}

    with ThreadPoolExecutor(max_workers=8) as ex:
        for p, res in zip(PREFIXES, ex.map(count, PREFIXES)):
            out["prefixes"][p] = res
            r.log("%s %s" % (p, json.dumps({k: v for k, v in res.items() if k != "first_keys"})))

    r.section("2. bank samples")

    def sample(key):
        try:
            o = s3.get_object(Bucket=BUCKET, Key=urllib.parse.unquote(key))
            d = load(o["Body"].read())
        except Exception as e:  # noqa: BLE001
            return {"error": str(e)[:160]}
        res = {"type": type(d).__name__, "written": o["LastModified"].isoformat()}
        if isinstance(d, dict):
            res["keys"] = list(d)[:30]
            for k in ("rows", "bars", "historical", "data", "series", "closes"):
                if isinstance(d.get(k), list):
                    res[k] = span(d[k])
            res["head"] = trim({k: v for k, v in d.items() if k not in ("rows", "bars", "historical", "data", "series", "closes")}, 0, 3)
        elif isinstance(d, list):
            res["list"] = span(d)
        return res

    with ThreadPoolExecutor(max_workers=8) as ex:
        for k, res in zip(SAMPLES, ex.map(sample, SAMPLES)):
            out["samples"][k] = res
            r.log("%s %s" % (k, json.dumps(res)[:700]))

    r.section("3. documents")

    def doc(key):
        try:
            o = s3.get_object(Bucket=BUCKET, Key=key)
            d = load(o["Body"].read())
            return {"written": o["LastModified"].isoformat(), "bytes": o["ContentLength"], "doc": trim(d, 0, 3)}
        except Exception as e:  # noqa: BLE001
            return {"error": str(e)[:160]}

    with ThreadPoolExecutor(max_workers=8) as ex:
        for k, res in zip(DOCS, ex.map(doc, DOCS)):
            out["docs"][k] = res
            r.log("%s %s" % (k, json.dumps(res)[:500]))

    r.section("4. FRED")
    try:
        from managed_secret import managed_secret
        key = managed_secret(("FRED_API_KEY", "FRED_KEY"), ("/justhodl/fred/api-key",)) or ""
    except Exception:  # noqa: BLE001
        key = ""

    def fred(sid):
        try:
            d = json.loads(http("https://api.stlouisfed.org/fred/series/observations?" + urllib.parse.urlencode(
                {"series_id": sid, "api_key": key, "file_type": "json"}), 60))
            obs = [o for o in d.get("observations", []) if o.get("value") not in (".", None)]
            return {"n": len(obs), "first": obs[0]["date"] if obs else None, "last": obs[-1]["date"] if obs else None,
                    "last_value": obs[-1]["value"] if obs else None}
        except Exception as e:  # noqa: BLE001
            return {"error": str(e)[:120]}

    with ThreadPoolExecutor(max_workers=4) as ex:
        for s, res in zip(FRED, ex.map(fred, FRED)):
            out["fred"][s] = res
            r.log("FRED %s %s" % (s, json.dumps(res)))

    r.section("5. warehouse copies through the resolver")
    for s in WAREHOUSE:
        try:
            d = json.loads(http(RESOLVER + "/series?id=" + urllib.parse.quote("FRED:" + s), 90))
            obs = [o for o in d.get("obs") or [] if isinstance(o, (list, tuple)) and len(o) >= 2 and o[1] is not None]
            out["warehouse"][s] = {"n": len(obs), "first": obs[0][0] if obs else None, "last": obs[-1][0] if obs else None, "keys": list(d)[:15]}
        except Exception as e:  # noqa: BLE001
            out["warehouse"][s] = {"error": str(e)[:120]}
        r.log("warehouse %s %s" % (s, json.dumps(out["warehouse"][s])))

    r.section("6. Yahoo history depth")

    def yahoo(sym):
        try:
            d = json.loads(http("https://query1.finance.yahoo.com/v8/finance/chart/%s?range=max&interval=1d" % urllib.parse.quote(sym), 60))
            res = d["chart"]["result"][0]
            ts = res.get("timestamp") or []
            q = res["indicators"]["quote"][0]
            vol = [v for v in q.get("volume") or [] if v]
            return {"n": len(ts), "first": time.strftime("%Y-%m-%d", time.gmtime(ts[0])) if ts else None,
                    "last": time.strftime("%Y-%m-%d", time.gmtime(ts[-1])) if ts else None, "last_close": (q.get("close") or [None])[-1],
                    "with_volume": len(vol), "has_high": any(q.get("high") or [])}
        except Exception as e:  # noqa: BLE001
            return {"error": str(e)[:120]}

    with ThreadPoolExecutor(max_workers=4) as ex:
        for s, res in zip(YAHOO, ex.map(yahoo, YAHOO)):
            out["yahoo"][s] = res
            r.log("Yahoo %s %s" % (s, json.dumps(res)))

    r.section("7. ECB CISS keys")
    for flow, q in (("CISS", "D..Z0Z.4F.EC.SS_CIN.IDX"), ("CISS", "D..Z0Z.4F.EC.SOV_CIN.IDX"), ("CISS", "D.U2.Z0Z.4F.EC.SOV_GDPWN.IDX"),
                    ("CISS", "M..Z0Z.4F.EC.SS_CIN.IDX"), ("CISS", "D.JP...")):
        try:
            raw = http("https://data-api.ecb.europa.eu/service/data/%s/%s?format=csvdata&detail=dataonly&lastNObservations=3" % (flow, q), 60)
            rows = list(csv.DictReader(io.StringIO(raw.decode("utf-8", "replace"))))
            keys = sorted({x.get("KEY") for x in rows})
            out["ecb"][q] = {"keys": keys, "last": [(x.get("KEY"), x.get("TIME_PERIOD"), x.get("OBS_VALUE")) for x in rows[-12:]]}
            first = {}
            for k in keys[:12]:
                try:
                    raw2 = http("https://data-api.ecb.europa.eu/service/data/%s/%s?format=csvdata&detail=dataonly&firstNObservations=1" % (flow, k.split(".", 1)[1]), 60)
                    rr = list(csv.DictReader(io.StringIO(raw2.decode("utf-8", "replace"))))
                    first[k] = rr[0].get("TIME_PERIOD") if rr else None
                except Exception as e:  # noqa: BLE001
                    first[k] = str(e)[:60]
            out["ecb"][q]["first"] = first
        except Exception as e:  # noqa: BLE001
            out["ecb"][q] = {"error": str(e)[:160]}
        r.log("ECB %s %s" % (q, json.dumps(out["ecb"][q])[:1500]))

    r.section("8. Treasury FiscalData 10-year auctions")
    for term, sec in (("10-Year", "Note"), ("30-Year", "Bond")):
        try:
            u = ("https://api.fiscaldata.treasury.gov/services/api/fiscal_service/v1/accounting/od/auctions_query?"
                 "filter=security_term:eq:%s,security_type:eq:%s&sort=auction_date&page[size]=3" % (term, sec))
            d = json.loads(http(u, 60))
            u2 = u.replace("sort=auction_date", "sort=-auction_date")
            d2 = json.loads(http(u2, 60))
            out["fiscal"][term] = {"oldest": trim(d.get("data"), 0, 2), "newest": trim(d2.get("data"), 0, 2), "meta": trim(d.get("meta"), 0, 3)}
        except Exception as e:  # noqa: BLE001
            out["fiscal"][term] = {"error": str(e)[:160]}
        r.log("FiscalData %s %s" % (term, json.dumps(out["fiscal"][term])[:2500]))

    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_bytes(gzip.compress(json.dumps(out, default=str).encode(), 6))
    r.ok("wrote %s (%d bytes)" % (OUT.relative_to(ROOT), OUT.stat().st_size))
