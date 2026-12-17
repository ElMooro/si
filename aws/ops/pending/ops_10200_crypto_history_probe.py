"""ops 10200 - why ETH (and other coins) start in 2017 on the chart, and which free sources reach each coin's first trading day.
Khalid 2026-12-17 19:54 UTC: "Why does eth history only goes back to 2017? It should go farther than that." Read-only probe:
  1. what the data proxy serves the chart for ~45 coins (first day, rows, source, history source, refused outside series);
  2. the banked crypto tape data/warm/katlin/crypto-bars/ (first and last day per coin);
  3. first day each free / in-system source answers: Coin Metrics community, CryptoCompare, Bitfinex, Bitstamp, CoinGecko,
     Binance, Coinbase, FMP, CoinMarketCap (plan + historical access);
  4. the crypto engines' published documents (age, size) for the crypto data plan.
Writes aws/ops/reports/10200-crypto-history-probe.json. Changes nothing.
"""
import gzip
import json
import sys
import time
import urllib.parse
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
from ops_report import report  # noqa: E402

PROXY = "https://justhodl-data-proxy.raafouis.workers.dev"
BUCKET = "justhodl-dashboard-live"
COINS = ["BTC", "ETH", "XRP", "SOL", "BNB", "DOGE", "ADA", "TRX", "LINK", "AVAX", "XLM", "LTC", "BCH", "DOT", "XMR", "ETC", "ATOM", "UNI",
         "NEAR", "HBAR", "FIL", "AAVE", "ALGO", "XTZ", "EOS", "ZEC", "DASH", "MKR", "SHIB", "TON", "SUI", "APT", "ARB", "OP", "PEPE", "ICP",
         "VET", "BSV", "NEO", "IOTA", "XEM", "WAVES", "QTUM", "BAT", "MANA", "SAND", "COMP", "CRV", "GRT", "LDO", "INJ", "RNDR", "STX", "KAS"]
OUT = {"generated_at": datetime.now(timezone.utc).isoformat(), "coins": {}, "sources": {}, "docs": []}


def day(t):
    t = float(t)
    if t > 1e12:
        t /= 1000.0
    return datetime.fromtimestamp(t, timezone.utc).strftime("%Y-%m-%d")


def get(url, headers=None, timeout=45, raw=False):
    h = {"User-Agent": "Mozilla/5.0 (JustHodl research probe)", "Accept": "application/json"}
    h.update(headers or {})
    try:
        with urllib.request.urlopen(urllib.request.Request(url, headers=h), timeout=timeout) as res:
            b = res.read()
            if res.headers.get("Content-Encoding") == "gzip":
                b = gzip.decompress(b)
            return (res.status, b if raw else json.loads(b.decode("utf-8", "replace")))
    except urllib.error.HTTPError as e:  # noqa
        try:
            body = e.read()[:300].decode("utf-8", "replace")
        except Exception:  # noqa
            body = ""
        return (e.code, {"error": body})
    except Exception as e:  # noqa
        return (0, {"error": str(e)[:200]})


def bars_span(rows):
    ts = []
    for b in rows or []:
        if isinstance(b, dict):
            t = b.get("time", b.get("t", b.get("date")))
            c = b.get("close", b.get("c"))
        elif isinstance(b, (list, tuple)) and b:
            t, c = b[0], (b[4] if len(b) > 4 else (b[1] if len(b) > 1 else None))
        else:
            continue
        if t is None:
            continue
        try:
            if isinstance(t, str):
                ts.append(t[:10])
            else:
                ts.append(day(t))
        except Exception:  # noqa
            pass
    ts.sort()
    return {"n": len(ts), "first": ts[0] if ts else None, "last": ts[-1] if ts else None}


def coin(c):
    return OUT["coins"].setdefault(c, {})


with report("ops_10200_crypto_history_probe") as r:
    r.heading("Crypto history probe (ETH starts 2017?)")
    t0 = time.time()
    # 1. the proxy as the chart asks it
    for c in COINS:
        for tk in (c + "USD", c + "-USD"):
            st, j = get(PROXY + "/ohlc?ticker=" + urllib.parse.quote(tk) + "&span=day&mult=1&days=12000", timeout=60)
            sp = bars_span((j or {}).get("bars") if isinstance(j, dict) else None)
            coin(c)["proxy_" + tk] = dict(sp, status=st, source=(j or {}).get("source") if isinstance(j, dict) else None,
                                          history_source=(j or {}).get("history_source") if isinstance(j, dict) else None,
                                          refused=(j or {}).get("outside_refused") if isinstance(j, dict) else None,
                                          key=(j or {}).get("warehouse_key") if isinstance(j, dict) else None)
        st, j = get(PROXY + "/yf-ohlc?symbol=" + c + "-USD&range=max&interval=1d&nowarehouse=1", timeout=60)
        rows = []
        if isinstance(j, dict):
            if j.get("bars"):
                rows = j["bars"]
            elif j.get("chart"):
                try:
                    rows = [[t] for t in j["chart"]["result"][0]["timestamp"]]
                except Exception:  # noqa
                    rows = []
        coin(c)["yahoo"] = dict(bars_span(rows), status=st)
        r.log("%s proxy %s first %s src %s | yahoo first %s" % (c, coin(c)["proxy_%sUSD" % c]["n"], coin(c)["proxy_%sUSD" % c]["first"],
                                                                coin(c)["proxy_%sUSD" % c]["source"], coin(c)["yahoo"]["first"]))
    # 2. the bank
    try:
        import boto3
        s3 = boto3.client("s3", region_name="us-east-1")
        keys = []
        kw = {"Bucket": BUCKET, "Prefix": "data/warm/katlin/crypto-bars/"}
        while True:
            res = s3.list_objects_v2(**kw)
            keys += [o["Key"] for o in res.get("Contents", [])]
            if not res.get("IsTruncated"):
                break
            kw["ContinuationToken"] = res["NextContinuationToken"]
        OUT["sources"]["bank_count"] = len(keys)
        OUT["sources"]["bank_sample_keys"] = keys[:20]
        for c in COINS:
            k = "data/warm/katlin/crypto-bars/%s.json.gz" % c
            if k not in keys:
                coin(c)["bank"] = None
                continue
            d = json.loads(gzip.decompress(s3.get_object(Bucket=BUCKET, Key=k)["Body"].read()))
            rows = d.get("bars") if isinstance(d, dict) else d
            coin(c)["bank"] = dict(bars_span(rows), keys=list(d.keys())[:12] if isinstance(d, dict) else None)
        # 4. crypto documents for the plan
        pre = []
        for p in ("data/",):
            kw = {"Bucket": BUCKET, "Prefix": p, "Delimiter": "/"}
            while True:
                res = s3.list_objects_v2(**kw)
                pre += res.get("Contents", [])
                if not res.get("IsTruncated"):
                    break
                kw["ContinuationToken"] = res["NextContinuationToken"]
        import re
        pat = re.compile(r"crypto|coin|onchain|on-chain|stable|funding|dvol|whale|miner|hyperliquid|etf-flow|defi|deribit|btc|eth|bitcoin|halving|liquidat|perp|glass|cq-|cryptoquant|mempool", re.I)
        now = datetime.now(timezone.utc)
        for o in pre:
            if pat.search(o["Key"]):
                OUT["docs"].append({"key": o["Key"], "kb": round(o["Size"] / 1024, 1), "age_h": round((now - o["LastModified"]).total_seconds() / 3600, 1)})
        r.log("crypto docs under data/: %d" % len(OUT["docs"]))
        try:
            d = json.loads(gzip.decompress(s3.get_object(Bucket=BUCKET, Key="data/warm/coinmetrics/series.json.gz")["Body"].read()))
            OUT["sources"]["coinmetrics_bank_keys"] = list(d.keys())[:10] if isinstance(d, dict) else str(type(d))
        except Exception as e:  # noqa
            OUT["sources"]["coinmetrics_bank_err"] = str(e)[:150]
    except Exception as e:  # noqa
        r.warn("s3: %s" % e)
    # 3. free sources
    cm = "https://community-api.coinmetrics.io/v4/"
    st, j = get(cm + "catalog-v2/asset-metrics?assets=" + ",".join(x.lower() for x in COINS) + "&metrics=PriceUSD,ReferenceRateUSD&page_size=10000", timeout=60)
    cmd = {}
    if isinstance(j, dict):
        for a in j.get("data") or []:
            for m in a.get("metrics") or []:
                for f in m.get("frequencies") or []:
                    if f.get("frequency") == "1d":
                        cmd.setdefault(a["asset"].upper(), {})[m["metric"]] = f.get("min_time", "")[:10]
    OUT["sources"]["coinmetrics_status"] = st
    for c in COINS:
        coin(c)["coinmetrics"] = cmd.get(c)
    st, j = get(cm + "catalog-v2/asset-metrics?metrics=PriceUSD&page_size=10000", timeout=90)
    OUT["sources"]["coinmetrics_priceusd_assets"] = len((j or {}).get("data") or []) if isinstance(j, dict) else st
    st, j = get(cm + "catalog-v2/asset-metrics?metrics=ReferenceRateUSD&page_size=10000", timeout=90)
    OUT["sources"]["coinmetrics_refrate_assets"] = len((j or {}).get("data") or []) if isinstance(j, dict) else st
    st, j = get(cm + "catalog-v2/market-candles?markets=coinbase-eth-usd-spot,bitstamp-btc-usd-spot&page_size=10", timeout=60)
    OUT["sources"]["coinmetrics_candles_catalog"] = {"status": st, "sample": (json.dumps(j)[:600] if j else None)}
    st, j = get(cm + "timeseries/market-candles?markets=bitstamp-btc-usd-spot&frequency=1d&page_size=3&paging_from=start", timeout=60)
    OUT["sources"]["coinmetrics_candles_ts"] = {"status": st, "sample": json.dumps(j)[:500]}
    st, j = get(cm + "timeseries/asset-metrics?assets=eth&metrics=PriceUSD&frequency=1d&page_size=3&paging_from=start", timeout=60)
    OUT["sources"]["coinmetrics_eth_first"] = {"status": st, "sample": json.dumps(j)[:400]}
    # catalog of free metrics for btc / eth (plan)
    st, j = get(cm + "catalog-v2/asset-metrics?assets=btc,eth&page_size=10000", timeout=90)
    if isinstance(j, dict):
        for a in j.get("data") or []:
            OUT["sources"]["coinmetrics_free_metrics_" + a["asset"]] = sorted(m["metric"] for m in a.get("metrics") or [])
    r.log("coinmetrics status %s; PriceUSD assets %s" % (OUT["sources"]["coinmetrics_status"], OUT["sources"]["coinmetrics_priceusd_assets"]))
    # CryptoCompare
    for c in COINS:
        st, j = get("https://min-api.cryptocompare.com/data/v2/histoday?fsym=%s&tsym=USD&allData=true" % c, timeout=60)
        rows = (((j or {}).get("Data") or {}).get("Data") or []) if isinstance(j, dict) else []
        nz = [x for x in rows if (x.get("close") or 0) > 0]
        coin(c)["cryptocompare"] = {"status": st, "n": len(nz), "first": day(nz[0]["time"]) if nz else None,
                                    "msg": (j or {}).get("Message") if isinstance(j, dict) else None,
                                    "has_vol": bool(nz and any((x.get("volumeto") or 0) > 0 for x in nz[:30]))}
        time.sleep(0.25)
    r.log("cryptocompare ETH %s" % coin("ETH")["cryptocompare"])
    # Bitfinex, Bitstamp, CoinGecko, Binance, Coinbase for the large coins
    for c in COINS[:16]:
        st, j = get("https://api-pub.bitfinex.com/v2/candles/trade:1D:t%sUSD/hist?sort=1&limit=3&start=0" % c, timeout=40)
        coin(c)["bitfinex"] = {"status": st, "first": day(j[0][0]) if isinstance(j, list) and j else None}
        st, j = get("https://www.bitstamp.net/api/v2/ohlc/%susd/?step=86400&limit=3&start=1300000000" % c.lower(), timeout=40)
        rows = ((j or {}).get("data") or {}).get("ohlc") if isinstance(j, dict) else None
        coin(c)["bitstamp"] = {"status": st, "first": day(int(rows[0]["timestamp"])) if rows else None}
        st, j = get("https://data-api.binance.vision/api/v3/klines?symbol=%sUSDT&interval=1d&limit=2&startTime=0" % c, timeout=40)
        coin(c)["binance"] = {"status": st, "first": day(j[0][0]) if isinstance(j, list) and j else None}
        time.sleep(1.2)
    for cid, c in (("ethereum", "ETH"), ("bitcoin", "BTC"), ("ripple", "XRP")):
        st, j = get("https://api.coingecko.com/api/v3/coins/%s/market_chart?vs_currency=usd&days=max" % cid, timeout=60)
        p = (j or {}).get("prices") if isinstance(j, dict) else None
        coin(c)["coingecko"] = {"status": st, "first": day(p[0][0]) if p else None, "n": len(p or []), "err": (json.dumps(j)[:200] if not p else None)}
        time.sleep(3)
    # FMP and CoinMarketCap (paid keys already held)
    try:
        from managed_secret import managed_secret
        fk = managed_secret(("FMP_KEY", "FMP_API_KEY"), ("/justhodl/fmp/api-key",))
        for c in ("BTC", "ETH", "XRP", "SOL", "LTC", "DOGE"):
            st, j = get("https://financialmodelingprep.com/stable/historical-price-eod/light?symbol=%sUSD&from=2009-01-01&apikey=%s" % (c, fk), timeout=60)
            rows = j if isinstance(j, list) else []
            ds = sorted(x.get("date", "")[:10] for x in rows if isinstance(x, dict))
            coin(c)["fmp"] = {"status": st, "first": ds[0] if ds else None, "n": len(ds)}
        ck = managed_secret(("CMC_KEY", "COINMARKETCAP_API_KEY"), ("/justhodl/cmc/api-key",))
        st, j = get("https://pro-api.coinmarketcap.com/v1/key/info", headers={"X-CMC_PRO_API_KEY": ck})
        OUT["sources"]["cmc_key"] = {"status": st, "plan": ((j or {}).get("data") or {}).get("plan") if isinstance(j, dict) else None}
        st, j = get("https://pro-api.coinmarketcap.com/v2/cryptocurrency/ohlcv/historical?symbol=ETH&time_start=2015-08-01&count=3", headers={"X-CMC_PRO_API_KEY": ck})
        OUT["sources"]["cmc_hist"] = {"status": st, "body": json.dumps(j)[:300]}
    except Exception as e:  # noqa
        r.warn("keys: %s" % e)
    OUT["seconds"] = round(time.time() - t0)
    Path(ROOT / "aws/ops/reports/10200-crypto-history-probe.json").write_text(json.dumps(OUT, indent=1, default=str))
    r.ok("done in %ss" % OUT["seconds"])
sys.exit(0 if OUT["coins"] else 1)
