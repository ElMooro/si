#!/usr/bin/env python3
"""ops 19914 - what the free crypto sources of the second pass answer: shapes, sizes and starts only (Khalid, Dec 31 22:52 UTC: "Add all the popular crypto
tools and all the crypto data from all the top crypto paltforms that my system dont have"). Each is asked a handful of times, by its open address."""
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor
import json
import sys
import time
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws/ops"))
from ops_report import report  # noqa: E402

BV = "https://bitview.space"
U = {
    "bv.tree": BV + "/api/series", "bv.catalog": BV + "/api/catalog", "bv.openapi": BV + "/openapi.json",
    "bci.hash": "https://api.blockchain.info/charts/hash-rate?timespan=all&format=json&sampled=true", "bci.pools": "https://api.blockchain.info/pools?timespan=7days",
    "mem.pools": "https://mempool.space/api/v1/mining/pools/1w", "mem.adj": "https://mempool.space/api/v1/difficulty-adjustment", "mem.fees": "https://mempool.space/api/v1/fees/recommended", "mem.ln": "https://mempool.space/api/v1/lightning/statistics/3y",
    "mem.pool": "https://mempool.space/api/mempool", "bfx.long": "https://api-pub.bitfinex.com/v2/stats1/pos.size:1d:tBTCUSD:long/hist?limit=5&sort=1", "bfx.short": "https://api-pub.bitfinex.com/v2/stats1/pos.size:1d:tETHUSD:short/hist?limit=5",
    "hl.board": "https://stats-data.hyperliquid.xyz/Mainnet/leaderboard", "ape": "https://apewisdom.io/api/v1.0/filter/all-crypto/page/1", "gdelt": "https://api.gdeltproject.org/api/v2/doc/doc?query=bitcoin&mode=timelinetone&format=json&startdatetime=20170101000000&enddatetime=20261231000000",
    "cg.trend": "https://api.coingecko.com/api/v3/search/trending", "cg.ex": "https://api.coingecko.com/api/v3/exchanges?per_page=20", "cg.der": "https://api.coingecko.com/api/v3/derivatives/exchanges?per_page=20", "cg.nft": "https://api.coingecko.com/api/v3/nfts/list?per_page=5",
    "ll.prot": "https://api.llama.fi/protocols", "ll.chains": "https://api.llama.fi/v2/chains", "ll.binance": "https://api.llama.fi/protocol/binance-cex", "ll.bridges": "https://bridges.llama.fi/bridges?includeChains=true", "ll.perps": "https://api.llama.fi/overview/derivatives?excludeTotalDataChart=true&excludeTotalDataChartBreakdown=true",
    "ll.raises": "https://api.llama.fi/raises", "ll.treas": "https://api.llama.fi/treasuries", "ll.dexs": "https://api.llama.fi/overview/dexs?excludeTotalDataChart=true&excludeTotalDataChartBreakdown=true", "ll.oi": "https://api.llama.fi/overview/open-interest?excludeTotalDataChart=true&excludeTotalDataChartBreakdown=true",
    "drb.trades": "https://www.deribit.com/api/v2/public/get_last_trades_by_currency?currency=BTC&kind=option&count=5", "drb.blocks": "https://www.deribit.com/api/v2/public/get_last_block_trades_by_currency?currency=BTC&count=3",
    "upbit": "https://api.upbit.com/v1/candles/days?market=KRW-BTC&count=2", "gecko.pools": "https://api.geckoterminal.com/api/v2/networks/trending_pools?page=1", "snap": "https://hub.snapshot.org/graphql?query=%7Bspaces(first%3A2%2CorderBy%3A%22followersCount%22%2CorderDirection%3Adesc)%7Bid%20name%20followersCount%7D%7D",
    "gp.master": "https://api.growthepie.com/v1/master.json", "fng": "https://api.alternative.me/fng/?limit=2",
}
Q = ["sopr", "sth realized price", "lth supply", "hodl waves", "coindays destroyed", "reserve risk", "rhodl", "supply in profit", "nupl", "stock to flow", "liveliness", "hash price", "cointime", "thermocap", "net unrealized", "address count over 1k btc", "miner", "pool", "realized price", "mvrv", "puell", "nvt", "vaulted", "cost basis", "pi cycle", "mayer", "200 week"]


def ask(u):
    t = time.time()
    try:
        with urllib.request.urlopen(urllib.request.Request(u, headers={"User-Agent": "Mozilla/5.0 (research)", "Accept": "application/json"}), timeout=60) as f:
            b = f.read()
        try:
            return json.loads(b), len(b), time.time() - t
        except ValueError:
            return b[:200].decode("utf8", "replace"), len(b), time.time() - t
    except Exception as e:  # noqa: BLE001
        body = ""
        try:
            body = e.read()[:160].decode("utf8", "replace")
        except Exception:  # noqa: BLE001
            pass
        return "ERR %s %s" % (str(e)[:80], body), 0, time.time() - t


def shape(x, d=0):
    if isinstance(x, dict):
        ks = list(x)
        return "{%s%s}" % (", ".join("%s: %s" % (k, shape(x[k], d + 1)) for k in ks[:14 if d < 2 else 6]), " +%d" % (len(ks) - 14) if len(ks) > 14 else "") if d < 4 else "{%d}" % len(ks)
    if isinstance(x, list):
        return "[%d x %s]" % (len(x), shape(x[0], d + 1) if x else "")
    return repr(x)[:46]


def leaves(t, out, at=""):
    if isinstance(t, dict):
        for k, v in t.items():
            leaves(v, out, at + "/" + k)
    elif isinstance(t, list):
        for v in t:
            leaves(v, out, at)
    elif isinstance(t, str):
        out.append(at + "=" + t)


with report("ops_19914_crypto_sources_shapes") as r:
    with ThreadPoolExecutor(10) as ex:
        got = dict(zip(U, ex.map(ask, U.values())))
        found = list(ex.map(lambda q: ask(BV + "/api/series/search/latest?limit=12&q=" + q.replace(" ", "%20")), Q))
    for k, (x, n, s) in got.items():
        r.log("%s %d KB %.1f s %s" % (k, n // 1024, s, shape(x)[:900]))
    o = got["bv.openapi"][0]
    if isinstance(o, dict):
        r.log("bv paths %s" % list(o["paths"])[:80])
        r.log("bv limits %s" % json.dumps(o.get("x-limits") or (o.get("info") or {}).get("x-limits"))[:900])
    L = []
    leaves(got["bv.tree"][0], L)
    r.log("bv tree leaves %d; first %s" % (len(L), L[:30]))
    for q, (x, n, s) in zip(Q, found):
        r.log("bv? %s -> %s" % (q, json.dumps(x)[:1100]))
