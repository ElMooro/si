#!/usr/bin/env python3
"""ops 15600 - read-only probe for the altvsbtc.com parity work (Khalid, 2026-12-22: "Look at where altvsbtc.com gets their
crypto data from and lets get our crypto data from the same source").

A. What the CoinMarketCap and Coin Metrics banks already hold. B. Whether the stored CoinMarketCap key may read ranked listings of
a past day (free plan: one year). C. Public exchange endpoints, DefiLlama chains, blockchain.com hash rate. D. Month-end prices and
market values of every Coin Metrics coin, printed as one packed block (Coin Metrics community data, CC BY-NC 4.0) so the
breadth rules can be worked out offline. Writes nothing to AWS. No key is printed.
"""
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import base64
import gzip
import json
import sys
import time
import urllib.error
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
NAME = "ops_15600_altvsbtc_sources_probe"
BUCKET = "justhodl-dashboard-live"
CMC, CM = "data/warm/provider-bank/cmc/", "data/warm/coinmetrics/a/"
UA = "Mozilla/5.0 (compatible; JustHodl-research/1.0)"


def get(url, headers=None, timeout=25):
    req = urllib.request.Request(url, headers=dict({"User-Agent": UA, "Accept": "application/json"}, **(headers or {})))
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            raw = r.read()
            if raw[:2] == b"\x1f\x8b":
                raw = gzip.decompress(raw)
            return r.status, json.loads(raw)
    except urllib.error.HTTPError as e:
        return e.code, e.read()[:200].decode("utf-8", "replace")
    except Exception as e:  # noqa: BLE001
        return 0, "%s %s" % (type(e).__name__, str(e)[:120])


def size(x):
    if isinstance(x, list):
        return len(x)
    if isinstance(x, dict):
        for k in ("data", "result", "list", "symbols", "tickers"):
            if k in x:
                return "%s:%s" % (k, size(x[k]))
        return "keys %d" % len(x)
    return str(x)[:140]


ENDPOINTS = {
    "binance spot vision": "https://data-api.binance.vision/api/v3/ticker/24hr?type=MINI",
    "binance futures live": "https://fapi.binance.com/fapi/v1/premiumIndex",
    "bybit spot": "https://api.bybit.com/v5/market/tickers?category=spot",
    "bybit linear": "https://api.bybit.com/v5/market/tickers?category=linear",
    "okx spot": "https://www.okx.com/api/v5/market/tickers?instType=SPOT",
    "okx swap": "https://www.okx.com/api/v5/market/tickers?instType=SWAP",
    "okx oi": "https://www.okx.com/api/v5/public/open-interest?instType=SWAP",
    "okx funding": "https://www.okx.com/api/v5/public/funding-rate?instId=BTC-USDT-SWAP",
    "okx funding ANY": "https://www.okx.com/api/v5/public/funding-rate?instId=ANY",
    "okx liquidations": "https://www.okx.com/api/v5/public/liquidation-orders?instType=SWAP&uly=BTC-USDT&state=filled&limit=100",
    "okx taker": "https://www.okx.com/api/v5/rubik/stat/taker-volume?ccy=BTC&instType=SPOT&period=1D",
    "coinbase products": "https://api.exchange.coinbase.com/products",
    "coinbase stats": "https://api.exchange.coinbase.com/products/stats",
    "kraken ticker": "https://api.kraken.com/0/public/Ticker",
    "kraken futures": "https://futures.kraken.com/derivatives/api/v3/tickers",
    "bitstamp ticker": "https://www.bitstamp.net/api/v2/ticker/",
    "bitfinex tickers": "https://api-pub.bitfinex.com/v2/tickers?symbols=ALL",
    "bitfinex liquidations": "https://api-pub.bitfinex.com/v2/liquidations/hist?limit=500",
    "bitget spot": "https://api.bitget.com/api/v2/spot/market/tickers",
    "bitget perp": "https://api.bitget.com/api/v2/mix/market/tickers?productType=USDT-FUTURES",
    "gate spot": "https://api.gateio.ws/api/v4/spot/tickers",
    "gate perp": "https://api.gateio.ws/api/v4/futures/usdt/tickers",
    "gate contracts": "https://api.gateio.ws/api/v4/futures/usdt/contracts",
    "gate liquidations": "https://api.gateio.ws/api/v4/futures/usdt/liq_orders?limit=1000",
    "gate stats": "https://api.gateio.ws/api/v4/futures/usdt/contract_stats?contract=BTC_USDT&interval=1d&limit=100",
    "mexc spot": "https://api.mexc.com/api/v3/ticker/24hr",
    "mexc perp": "https://contract.mexc.com/api/v1/contract/ticker",
    "kucoin spot": "https://api.kucoin.com/api/v1/market/allTickers",
    "llama dexs": "https://api.llama.fi/overview/dexs?excludeTotalDataChart=true&excludeTotalDataChartBreakdown=true&dataType=dailyVolume",
    "llama dex solana": "https://api.llama.fi/overview/dexs/Solana?excludeTotalDataChart=false&excludeTotalDataChartBreakdown=true&dataType=dailyVolume",
    "blockchain hash": "https://api.blockchain.info/charts/hash-rate?timespan=all&format=json&sampled=false",
    "dexscreener": "https://api.dexscreener.com/latest/dex/search?q=PEPE",
    "geckoterminal": "https://api.geckoterminal.com/api/v2/networks/eth/trending_pools",
    "cmc keyless altseason": "https://pro-api.coinmarketcap.com/public-api/v1/altcoin-season-index/historical",
    "cmc keyless altseason latest": "https://pro-api.coinmarketcap.com/public-api/v1/altcoin-season-index/latest",
    "cmc keyless fng": "https://pro-api.coinmarketcap.com/public-api/v3/fear-and-greed/historical?limit=500",
    "bitstamp ohlc first": "https://www.bitstamp.net/api/v2/ohlc/btcusd/?step=86400&limit=5&start=1313000000&end=1314200000",
}


def main():
    import boto3
    from managed_secret import managed_secret
    from ops_report import report
    with report(NAME) as r:
        s3 = boto3.client("s3", region_name="us-east-1")

        def doc(k):
            raw = s3.get_object(Bucket=BUCKET, Key=k)["Body"].read()
            return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)

        def ls(prefix, delim=None):
            out, tok = [], None
            while True:
                kw = {"Bucket": BUCKET, "Prefix": prefix}
                if delim:
                    kw["Delimiter"] = delim
                if tok:
                    kw["ContinuationToken"] = tok
                p = s3.list_objects_v2(**kw)
                out += [x["Prefix"] for x in p.get("CommonPrefixes", [])] if delim else [o["Key"] for o in p.get("Contents", [])]
                if not p.get("IsTruncated"):
                    return out
                tok = p["NextContinuationToken"]

        r.section("A. CoinMarketCap bank")
        for p in ls(CMC, "/"):
            ks = ls(p)
            r.log("%s: %d files, %s .. %s" % (p[len(CMC):], len(ks), ks[0][len(p):] if ks else None, ks[-1][len(p):] if ks else None))
        h = doc(CMC + "global-metrics-historical/latest.json.gz")
        q = (h.get("data") or {}).get("quotes") or []
        r.log("global history: %d rows %s .. %s keys %s" % (len(q), q[0].get("timestamp"), q[-1].get("timestamp"),
                                                          sorted((q[-1].get("quote") or {}).get("USD") or {})))
        r.section("B. CoinMarketCap ranked listings of a past day")
        key = managed_secret(("CMC_KEY", "CMC_API_KEY", "COINMARKETCAP_API_KEY"), ("/justhodl/cmc/api-key",))
        hd = {"X-CMC_PRO_API_KEY": key}
        for url in ("https://pro-api.coinmarketcap.com/v1/key/info",
                    "https://pro-api.coinmarketcap.com/v1/cryptocurrency/listings/historical?date=2025-12-27&limit=100&convert=USD",
                    "https://pro-api.coinmarketcap.com/v1/cryptocurrency/listings/historical?date=2026-11-30&limit=500&convert=USD",
                    "https://pro-api.coinmarketcap.com/v1/cryptocurrency/listings/historical?date=2021-12-31&limit=100&convert=USD"):
            st, d = get(url, hd)
            if isinstance(d, dict):
                dd = d.get("data")
                if "key/info" in url:
                    r.log("key: plan %s usage %s" % (json.dumps((dd or {}).get("plan"))[:600], json.dumps((dd or {}).get("usage"))[:400]))
                else:
                    r.log("%s -> %s, %s rows, credits %s, first %s" % (url.split("?")[1][:30], st, len(dd or []), (d.get("status") or {}).get("credit_count"),
                                                                     json.dumps((dd or [None])[1])[:700] if dd else None))
            else:
                r.log("%s -> %s %s" % (url.split("?")[-1][:40], st, d))
        r.section("C. public endpoints from this runner")
        with ThreadPoolExecutor(max_workers=12) as ex:
            res = dict(zip(ENDPOINTS, ex.map(lambda k: get(ENDPOINTS[k]), ENDPOINTS)))
        for k, (st, d) in res.items():
            r.log("%s: %s %s" % (k, st, size(d)))
        ch = res["llama dexs"][1]
        if isinstance(ch, dict):
            r.log("llama chains %d: %s" % (len(ch.get("allChains") or []), (ch.get("allChains") or [])[:30]))
        so = res["llama dex solana"][1]
        if isinstance(so, dict):
            t = so.get("totalDataChart") or []
            r.log("solana dex rows %d first %s last %s total24h %s" % (len(t), t[:1], t[-1:], so.get("total24h")))
        hv = (res["blockchain hash"][1] or {}).get("values") if isinstance(res["blockchain hash"][1], dict) else None
        r.log("hash rate rows %s first %s last %s" % (len(hv or []), (hv or [None])[0], (hv or [None])[-1]))
        for k in ("okx liquidations", "gate liquidations", "bitfinex liquidations", "gate stats", "okx taker", "cmc keyless altseason", "bitget perp",
                  "gate perp", "mexc perp", "coinbase stats", "bitstamp ohlc first", "okx funding ANY", "okx oi"):
            r.log("%s sample %s" % (k, json.dumps(res[k][1])[:420]))
        r.section("D. Coin Metrics month ends")
        keys = [k for k in ls(CM) if k.endswith(".json.gz")]

        def one(k):
            m = (doc(k) or {}).get("m") or {}
            p = m.get("PriceUSD") or []
            cur, est = m.get("CapMrktCurUSD") or [], m.get("CapMrktEstUSD") or []
            if len(p) < 30:
                return None
            pm, cm = {}, {}
            for d, v in p:
                pm[d[:7]] = v                      # the last day of each month wins; the running month holds the newest day
            for d, v in est:
                cm[d[:7]] = v
            for d, v in cur:
                cm[d[:7]] = v
            return k[len(CM):-8], {a: [float("%.5g" % float(v)), float("%.4g" % float(cm[a])) if cm.get(a) else None] for a, v in pm.items() if a >= "2014-12" and v}, str(p[-1][0])[:10], bool(cur)
        coins = {}
        with ThreadPoolExecutor(max_workers=24) as ex:
            for x in ex.map(one, keys):
                if x:
                    coins[x[0]] = {"m": x[1], "last": x[2], "cur": x[3]}
        r.log("coin files %d, with prices %d, with own market value %d" % (len(keys), len(coins), sum(1 for c in coins.values() if c["cur"])))
        for y in range(2015, 2027):
            mm = "%d-12" % y
            r.log("%s: priced %d, with market value %d" % (mm, sum(1 for c in coins.values() if mm in c["m"]), sum(1 for c in coins.values() if (c["m"].get(mm) or [0, None])[1])))
        blob = base64.b64encode(gzip.compress(json.dumps(coins, separators=(",", ":")).encode(), 9)).decode()
        r.lines.append("<!-- DATA15600 " + blob + " DATA15600 -->")
        r.log("block %d bytes" % len(blob))
    return 0


if __name__ == "__main__":
    sys.exit(main())
