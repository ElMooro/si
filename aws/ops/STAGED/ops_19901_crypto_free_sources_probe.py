"""Crypto tools, step 2: which free public sources answer our cloud, without a key. Reads each once and prints its size and first characters."""
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import json
import sys
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

HL = "https://api.hyperliquid.xyz/info"
U = [(HL, {"type": "metaAndAssetCtxs"}), (HL, {"type": "predictedFundings"}), (HL, {"type": "fundingHistory", "coin": "BTC", "startTime": 1683849600000})] + [(u, None) for u in """
https://www.deribit.com/api/v2/public/get_book_summary_by_currency?currency=BTC&kind=option
https://www.deribit.com/api/v2/public/get_last_trades_by_currency?currency=BTC&kind=option&count=1000
https://history.deribit.com/api/v2/public/get_last_trades_by_currency_and_time?currency=BTC&kind=option&count=10&start_timestamp=1546300800000&end_timestamp=1546387200000
https://www.deribit.com/api/v2/public/get_book_summary_by_currency?currency=USDC&kind=option
https://www.deribit.com/api/v2/public/get_funding_rate_history?instrument_name=BTC-PERPETUAL&start_timestamp=1600000000000&end_timestamp=1602000000000
https://www.okx.com/api/v5/rubik/stat/option/open-interest-volume-ratio?ccy=BTC&period=1D
https://www.okx.com/api/v5/public/liquidation-orders?instType=SWAP&uly=BTC-USDT&state=filled
https://www.okx.com/api/v5/rubik/stat/contracts/open-interest-volume?ccy=BTC&period=1D
https://data-api.binance.vision/api/v3/klines?symbol=BTCUSDT&interval=1d&limit=2
https://data.binance.vision/data/futures/um/daily/metrics/BTCUSDT/BTCUSDT-metrics-2026-12-29.zip
https://s3-ap-northeast-1.amazonaws.com/data.binance.vision?delimiter=/&prefix=data/futures/um/daily/
https://community-api.coinmetrics.io/v4/catalog-v2/asset-metrics?assets=btc&page_size=1000
https://bitcoin-data.com/v1/sopr/last
https://bitcoin-data.com/v1/sth-realized-price/last
https://api.blockchain.info/charts/hash-rate?timespan=all&format=json&sampled=true
https://mempool.space/api/v1/mining/pools/1y
https://mempool.space/api/v1/difficulty-adjustment
https://mempool.space/api/v1/fees/recommended
https://mempool.space/api/v1/lightning/statistics/3y
https://api.llama.fi/overview/fees?excludeTotalDataChart=true&excludeTotalDataChartBreakdown=true&dataType=dailyRevenue
https://api.llama.fi/overview/fees?excludeTotalDataChart=true&excludeTotalDataChartBreakdown=true
https://api.llama.fi/overview/fees?excludeTotalDataChart=true&excludeTotalDataChartBreakdown=true&dataType=dailyHoldersRevenue
https://api.llama.fi/protocols
https://api.llama.fi/hacks
https://api.llama.fi/raises
https://api.llama.fi/treasuries
https://api.llama.fi/emissions
https://api.llama.fi/overview/options
https://api.llama.fi/overview/open-interest
https://api.llama.fi/v2/chains
https://yields.llama.fi/pools
https://stablecoins.llama.fi/stablecoins?includePrices=true
https://bridges.llama.fi/bridges?includeChains=true
https://api.llama.fi/lsd
https://api.coingecko.com/api/v3/search/trending
https://api.coingecko.com/api/v3/coins/categories
https://api.coingecko.com/api/v3/derivatives/exchanges
https://api.alternative.me/fng/?limit=0
https://ultrasound.money/api/v2/fees/supply-over-time
https://ultrasound.money/api/v2/fees/supply-parts
https://raw.githubusercontent.com/etheralpha/validatorqueue-com/main/historical_data.json
https://api.growthepie.com/v1/master.json
https://api.growthepie.com/v1/fundamentals.json
https://l2beat.com/api/scaling/summary
https://api.geckoterminal.com/api/v2/networks/trending_pools
https://wikimedia.org/api/rest_v1/metrics/pageviews/per-article/en.wikipedia/all-access/user/Bitcoin/monthly/2015070100/2026123100
https://api.kraken.com/0/public/OHLC?pair=XBTUSD&interval=1440
https://futures.kraken.com/derivatives/api/v3/tickers
https://api.gateio.ws/api/v4/futures/usdt/contract_stats?contract=BTC_USDT&interval=1d&limit=5
https://api.bitfinex.com/v2/liquidations/hist?limit=10
https://api-pub.bitfinex.com/v2/liquidations/hist?limit=10
https://indexer.dydx.trade/v4/perpetualMarkets
https://gamma-api.polymarket.com/events?limit=5&tag_slug=crypto&closed=false
https://api.elections.kalshi.com/trade-api/v2/markets?series_ticker=KXBTCMAXY&limit=20
https://api.blockchair.com/bitcoin/stats""".split()]


def one(x):
    u, body = x
    try:
        q = urllib.request.Request(u, data=json.dumps(body).encode() if body else None,
                                   headers={"User-Agent": "Mozilla/5.0 (compatible; research reader)", "Accept": "*/*", **({"Content-Type": "application/json"} if body else {})})
        with urllib.request.urlopen(q, timeout=60) as z:
            b = z.read()
        t = b[:260].decode("utf-8", "replace").replace("\n", " ")
        if "asset-metrics" in u:
            t = " ".join(sorted(m["metric"] for m in json.loads(b)["data"][0]["metrics"] if any(f.get("community") for f in m["frequencies"])))
        return "OK %d | %s %s | %s" % (len(b), u, (body or {}).get("type", ""), t)
    except Exception as e:  # noqa: BLE001
        m = ""
        try:
            m = e.read()[:140].decode("utf-8", "replace").replace("\n", " ")
        except Exception:  # noqa: BLE001
            pass
        return "NO | %s %s | %s %s" % (u, (body or {}).get("type", ""), str(e)[:80], m)


with report("ops_19901_crypto_free_sources_probe") as r:
    with ThreadPoolExecutor(8) as ex:
        for line in ex.map(one, U):
            r.log(line)
    r.ok("probe done")
sys.exit(0)
