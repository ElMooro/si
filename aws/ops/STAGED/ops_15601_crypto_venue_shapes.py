#!/usr/bin/env python3
"""ops 15601 - read-only: the exact row shapes the altvsbtc.com parity engines will read (Khalid, 2026-12-22). Exchange tickers, open
interest, funding and liquidations; the closes bank; ISM manufacturing index sources; one CoinMarketCap row. Writes nothing to AWS."""
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import gzip
import json
import sys
import urllib.error
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
NAME = "ops_15601_crypto_venue_shapes"
BUCKET = "justhodl-dashboard-live"
UA = "Mozilla/5.0 (compatible; JustHodl-research/1.0)"
URLS = {
    "binance spot": "https://data-api.binance.vision/api/v3/ticker/24hr?type=MINI",
    "okx spot": "https://www.okx.com/api/v5/market/tickers?instType=SPOT",
    "okx swap": "https://www.okx.com/api/v5/market/tickers?instType=SWAP",
    "okx oi": "https://www.okx.com/api/v5/public/open-interest?instType=SWAP",
    "okx funding ANY": "https://www.okx.com/api/v5/public/funding-rate?instId=ANY",
    "okx instruments": "https://www.okx.com/api/v5/public/instruments?instType=SWAP",
    "okx liq": "https://www.okx.com/api/v5/public/liquidation-orders?instType=SWAP&uly=BTC-USDT&state=filled&limit=2",
    "coinbase stats": "https://api.exchange.coinbase.com/products/stats",
    "coinbase intx": "https://api.international.coinbase.com/api/v1/instruments",
    "kraken ticker": "https://api.kraken.com/0/public/Ticker",
    "kraken pairs": "https://api.kraken.com/0/public/AssetPairs",
    "kraken futures": "https://futures.kraken.com/derivatives/api/v3/tickers",
    "bitstamp": "https://www.bitstamp.net/api/v2/ticker/",
    "bitfinex": "https://api-pub.bitfinex.com/v2/tickers?symbols=ALL",
    "bitfinex deriv": "https://api-pub.bitfinex.com/v2/status/deriv?keys=ALL",
    "bitfinex liq": "https://api-pub.bitfinex.com/v2/liquidations/hist?limit=2",
    "bitget spot": "https://api.bitget.com/api/v2/spot/market/tickers",
    "bitget perp": "https://api.bitget.com/api/v2/mix/market/tickers?productType=USDT-FUTURES",
    "gate spot": "https://api.gateio.ws/api/v4/spot/tickers",
    "gate perp": "https://api.gateio.ws/api/v4/futures/usdt/tickers",
    "gate stats": "https://api.gateio.ws/api/v4/futures/usdt/contract_stats?contract=BTC_USDT&interval=1d&limit=2",
    "gate stats old": "https://api.gateio.ws/api/v4/futures/usdt/contract_stats?contract=BTC_USDT&interval=1d&limit=100&from=1640995200",
    "mexc spot": "https://api.mexc.com/api/v3/ticker/24hr",
    "mexc perp": "https://contract.mexc.com/api/v1/contract/ticker",
    "mexc detail": "https://contract.mexc.com/api/v1/contract/detail",
    "kucoin spot": "https://api.kucoin.com/api/v1/market/allTickers",
    "kucoin perp": "https://api-futures.kucoin.com/api/v1/contracts/active",
    "hyperliquid mids": "https://api.hyperliquid.xyz/info",
    "dbnomics ism": "https://api.db.nomics.world/v22/series/ISM/pmi?observations=1&limit=5",
    "coingecko listing terms not read": "https://api.llama.fi/overview/dexs?excludeTotalDataChart=true&excludeTotalDataChartBreakdown=true&dataType=dailyVolume",
}


def get(url, headers=None, data=None):
    h = dict({"User-Agent": UA, "Accept": "application/json"}, **(headers or {}))
    if data:
        h["Content-Type"] = "application/json"
    try:
        with urllib.request.urlopen(urllib.request.Request(url, headers=h, data=data), timeout=40) as r:
            raw = r.read()
            return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)
    except urllib.error.HTTPError as e:
        return "HTTP %s %s" % (e.code, e.read()[:150])
    except Exception as e:  # noqa: BLE001
        return "%s %s" % (type(e).__name__, str(e)[:120])


def pick(d):
    n = None
    for k in ("data", "result", "tickers", "ticker"):
        if isinstance(d, dict) and k in d and isinstance(d[k], (list, dict)):
            d = d[k]
    if isinstance(d, dict) and "ticker" in d:
        d = d["ticker"]
    if isinstance(d, dict) and len(d) > 30:
        n, d = len(d), {k: d[k] for k in list(d)[:2]}
    if isinstance(d, list):
        n, d = len(d), [x for x in d if "BTC" in json.dumps(x)][:1] or d[:1]
    return "%s rows, %s" % (n, json.dumps(d)[:1100])


def main():
    import boto3
    from managed_secret import managed_secret
    from ops_report import report
    with report(NAME) as r:
        s3 = boto3.client("s3", region_name="us-east-1")

        def doc(k):
            raw = s3.get_object(Bucket=BUCKET, Key=k)["Body"].read()
            return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)
        with ThreadPoolExecutor(max_workers=10) as ex:
            res = dict(zip(URLS, ex.map(lambda k: get(URLS[k], data=b'{"type":"metaAndAssetCtxs"}' if "hyperliquid" in k else None), URLS)))
        r.section("exchanges")
        for k, d in res.items():
            if k == "dbnomics ism":
                try:
                    for s in d["series"]["docs"]:
                        r.log("ISM %s %s: %s .. %s n=%d last %s" % (s.get("series_code"), s.get("series_name"), s["period"][0], s["period"][-1], len(s["period"]), s["value"][-6:]))
                except Exception as e:  # noqa: BLE001
                    r.log("ISM %s %s" % (e, str(d)[:200]))
            elif k == "gate stats old":
                r.log("gate old: %s" % (("%d rows %s .. %s" % (len(d), d[0].get("time"), d[-1].get("time"))) if isinstance(d, list) and d else d))
            elif isinstance(d, str):
                r.log("%s: %s" % (k, d))
            elif k == "hyperliquid mids":
                r.log("hyperliquid: %s | %s" % (json.dumps(d[0]["universe"][:1]), json.dumps(d[1][:1])))
            else:
                r.log("%s: %s" % (k, pick(d)))
        r.section("closes bank")
        try:
            pag = s3.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix="asset-performance-bank/")
            keys = [(o["Key"], o["Size"]) for p in pag for o in p.get("Contents", [])]
            r.log("%d keys %s" % (len(keys), json.dumps(keys[:12])))
            for k in [k for k, _ in keys if any(x in k for x in ("GSPC", "IXIC", "GCUSD", "SIUSD", "HGUSD", "BZUSD", "CLUSD", "RUT", "DX-Y", "XLY", "XLP", "NVDA", "NDX"))][:20]:
                d = doc(k)
                r.log("%s: %s" % (k, json.dumps(d)[:300]))
        except Exception as e:  # noqa: BLE001
            r.log("bank %s" % e)
        r.section("ISM from the FMP economic calendar")
        fk = managed_secret(("FMP_KEY", "FMP_API_KEY"), ("/justhodl/fmp/api-key",))
        for a, b in (("2026-09-01", "2026-12-20"), ("2016-01-01", "2016-03-30"), ("2025-12-01", "2026-02-20")):
            d = get("https://financialmodelingprep.com/stable/economic-calendar?from=%s&to=%s&apikey=%s" % (a, b, fk))
            rows = [x for x in d if isinstance(x, dict) and "ISM Manufacturing PMI" in str(x.get("event"))] if isinstance(d, list) else str(d)[:100]
            r.log("%s: %s of %s" % (a, json.dumps(rows)[:900], len(d)))
        r.section("CoinMarketCap row")
        L = doc("data/warm/provider-bank/cmc/listings-latest/latest.json.gz") if True else None
        rows = L.get("data") if isinstance(L, dict) else L
        r.log("%d rows; first %s" % (len(rows), json.dumps(rows[0])[:1800]))
        q = doc("data/warm/coinmetrics/a/btc.json.gz")
        r.log("coin metrics btc metrics %s last %s" % (sorted(q["m"])[:60], q["m"]["PriceUSD"][-1]))


if __name__ == "__main__":
    main()
