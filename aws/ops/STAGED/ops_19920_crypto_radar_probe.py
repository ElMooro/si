#!/usr/bin/env python3
"""ops 19920 - read-only look at the shapes of the open pages the next crypto tools need: top traders' positions, chains, exchanges' balances, mentions, developers, CME futures."""
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import gzip
import json
import sys
import time
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws/ops"))
from ops_report import report  # noqa: E402

UA = {"User-Agent": "research-client/1.0", "Accept-Encoding": "gzip"}


def ask(u, body=None):
    try:
        q = urllib.request.Request(u, data=json.dumps(body).encode() if body else None, headers=dict(UA, **({"Content-Type": "application/json"} if body else {})))
        with urllib.request.urlopen(q, timeout=50) as f:
            b = f.read()
        b = gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b
        return json.loads(b)
    except Exception as e:  # noqa: BLE001
        return "ERR %s" % str(e)[:160]


def sh(x, d=0):
    if isinstance(x, dict):
        ks = list(x)
        return "{" + ", ".join("%s: %s" % (k, sh(x[k], d + 1)) for k in ks[:16 if d < 3 else 5]) + (" +%d" % (len(ks) - 16) if len(ks) > 16 else "") + "}" if d < 5 else "{%d}" % len(ks)
    if isinstance(x, list):
        return "[%d x %s%s]" % (len(x), sh(x[0], d + 1) if x else "", " .. " + sh(x[-1], d + 1) if len(x) > 1 and d < 3 else "")
    return repr(x)[:60]


HL = "https://api.hyperliquid.xyz/info"
with report("ops_19920_crypto_radar_probe") as r:
    b = ask("https://stats-data.hyperliquid.xyz/Mainnet/leaderboard")
    rows = b.get("leaderboardRows") if isinstance(b, dict) else []
    r.log("board row %s" % json.dumps(rows[0])[:900] if rows else str(b))
    top = sorted(rows, key=lambda x: -float(x["accountValue"]))[:4]
    J = {"hl.state%d" % i: (HL, {"type": "clearinghouseState", "user": t["ethAddress"]}) for i, t in enumerate(top)}
    J.update({"hl.meta": (HL, {"type": "metaAndAssetCtxs"}), "ll.hist": ("https://api.llama.fi/v2/historicalChainTvl", None), "ll.histeth": ("https://api.llama.fi/v2/historicalChainTvl/Ethereum", None),
              "ll.stch": ("https://stablecoins.llama.fi/stablecoinchains", None), "ll.dexch": ("https://api.llama.fi/overview/dexs?excludeTotalDataChart=false&excludeTotalDataChartBreakdown=true", None),
              "ll.fees": ("https://api.llama.fi/overview/fees?excludeTotalDataChart=false&excludeTotalDataChartBreakdown=true", None),
              "ll.dexsol": ("https://api.llama.fi/overview/dexs/Solana?excludeTotalDataChart=true&excludeTotalDataChartBreakdown=true", None),
              "ll.oi": ("https://api.llama.fi/overview/open-interest?excludeTotalDataChart=false&excludeTotalDataChartBreakdown=true", None),
              "ll.okx": ("https://api.llama.fi/protocol/okx", None), "ll.cats": ("https://api.llama.fi/categories", None),
              "cg.vol": ("https://api.coingecko.com/api/v3/exchanges/binance/volume_chart?days=365", None), "cg.global": ("https://api.coingecko.com/api/v3/global/decentralized_finance_defi", None),
              "ape": ("https://apewisdom.io/api/v1.0/filter/all-crypto/page/1", None), "gh": ("https://api.github.com/repos/bitcoin/bitcoin/stats/commit_activity", None), "gh2": ("https://api.github.com/repos/ethereum/go-ethereum/stats/participation", None),
              "gh3": ("https://api.github.com/rate_limit", None), "yh": ("https://query1.finance.yahoo.com/v8/finance/chart/BTC%3DF?period1=1513000000&period2=1800000000&interval=1d", None),
              "cg.mk": ("https://api.coingecko.com/api/v3/coins/markets?vs_currency=usd&per_page=250&page=1", None), "dl.unl": ("https://api.llama.fi/emissions", None)})
    with ThreadPoolExecutor(8) as ex:
        for k, v in zip(J, ex.map(lambda a: ask(*a), J.values())):
            r.log("%s %s" % (k, sh(v)[:1500]))
    from collections import Counter
    p = ask("https://api.llama.fi/protocols")
    c = Counter()
    for x in p if isinstance(p, list) else []:
        c[x.get("category")] += x.get("tvl") or 0
    r.log("cats %s" % [(k, round(v / 1e9, 2)) for k, v in c.most_common(40)])
    r.log("cex %s" % [(x["name"], x["slug"], round((x.get("tvl") or 0) / 1e9, 2)) for x in sorted((x for x in p if x.get("category") == "CEX"), key=lambda x: -(x.get("tvl") or 0))[:30]])
    r.log("rwa %s" % [(x["name"], x.get("chain"), round((x.get("tvl") or 0) / 1e9, 2)) for x in sorted((x for x in p if x.get("category") == "RWA"), key=lambda x: -(x.get("tvl") or 0))[:20]])
