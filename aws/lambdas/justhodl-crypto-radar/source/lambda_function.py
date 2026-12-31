"""justhodl-crypto-radar - what the big crypto platforms show and this system lacked: the top traders' open bets and where they are wiped out, chains and DeFi, what exchanges
hold, talk and builders, crypto stocks, drip buying and CME gaps.

Khalid, 2026-12-31 22:52 UTC: "Add all the popular crypto tools and all the crypto data from all the top crypto paltforms that my system dont have". Once a day, no key, open
sources only: Hyperliquid's public market data, DefiLlama's open pages, CoinGecko's public pages, ApeWisdom, GitHub's public counts, Yahoo's CME futures, and prices the system holds.

  data/crypto-traders.json     positions of about 850 of the richest and best accounts, real liquidation prices, a daily record
  data/crypto-chains.json      value locked, trading, fees, stablecoins by chain; categories; protocols; tested
  data/crypto-exchanges.json   coins on exchanges since 2022, exchange by exchange; volume; tested
  data/crypto-buzz.json        Reddit mentions, searches, code written
  data/crypto-stocks.json      26 listed companies against Bitcoin
  data/crypto-tools.json       weekly prices for the drip calculator, CME gaps
event {"dry": true} writes nothing and returns the documents; {"only": ["traders"]} makes one."""
from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import gzip
import json
import os
import threading
import time
import urllib.error
import urllib.request

import crypto_study as S
import polygon_bankfirst as PB
import rd_build as B

ENGINE, VERSION = "justhodl-crypto-radar", "1.0.0"
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
KEYS = {k: "data/crypto-%s.json" % k for k in ("traders", "chains", "exchanges", "buzz", "stocks", "tools")}
CREDIT = {"traders": "Hyperliquid public market data.", "chains": "DefiLlama (defillama.com).", "exchanges": "DefiLlama (defillama.com), from wallets the exchanges publish; volumes: CoinGecko.",
          "buzz": "Mentions: ApeWisdom. Searches: CoinGecko. Code: GitHub's public counts.", "stocks": "Daily closes: Yahoo Finance, checked against the system's own; Bitcoin: Coin Metrics community data.", "tools": "Coin Metrics community data, the system's own histories, CME futures from Yahoo Finance."}
UA = {"User-Agent": "research-client/1.0", "Accept-Encoding": "gzip"}
LL, HL, CG = "https://api.llama.fi/", "https://api.hyperliquid.xyz/info", "https://api.coingecko.com/api/v3/"
NC = "excludeTotalDataChart=%s&excludeTotalDataChartBreakdown=true"
REPOS = [("BTC", "Bitcoin", "bitcoin/bitcoin"), ("ETH", "Ether", "ethereum/go-ethereum"), ("SOL", "Solana", "anza-xyz/agave"), ("XRP", "XRP", "XRPLF/rippled"), ("BNB", "BNB", "bnb-chain/bsc"), ("ADA", "Cardano", "IntersectMBO/cardano-node"), ("DOGE", "Dogecoin", "dogecoin/dogecoin"), ("TRX", "Tron", "tronprotocol/java-tron"),
         ("LINK", "Chainlink", "smartcontractkit/chainlink"), ("AVAX", "Avalanche", "ava-labs/avalanchego"), ("DOT", "Polkadot", "paritytech/polkadot-sdk"), ("ATOM", "Cosmos", "cosmos/cosmos-sdk"), ("NEAR", "Near", "near/nearcore"), ("APT", "Aptos", "aptos-labs/aptos-core"), ("SUI", "Sui", "MystenLabs/sui"), ("ARB", "Arbitrum", "OffchainLabs/nitro"),
         ("OP", "Optimism", "ethereum-optimism/optimism"), ("LTC", "Litecoin", "litecoin-project/litecoin"), ("BCH", "Bitcoin Cash", "bitcoin-cash-node/bitcoin-cash-node"), ("XMR", "Monero", "monero-project/monero"), ("ZEC", "Zcash", "zcash/zcash"), ("XTZ", "Tezos", "tezos/tezos"), ("ALGO", "Algorand", "algorand/go-algorand"), ("FIL", "Filecoin", "filecoin-project/lotus"),
         ("ICP", "Internet Computer", "dfinity/ic"), ("HBAR", "Hedera", "hiero-ledger/hiero-consensus-node"), ("XLM", "Stellar", "stellar/stellar-core"), ("TON", "Toncoin", "ton-blockchain/ton"), ("UNI", "Uniswap", "Uniswap/v4-core"), ("AAVE", "Aave", "aave-dao/aave-v3-origin"), ("INJ", "Injective", "InjectiveLabs/injective-core"), ("STX", "Stacks", "stacks-network/stacks-core"),
         ("SEI", "Sei", "sei-protocol/sei-chain"), ("TIA", "Celestia", "celestiaorg/celestia-app"), ("KAS", "Kaspa", "kaspanet/rusty-kaspa"), ("STRK", "Starknet", "starkware-libs/sequencer"), ("GRT", "The Graph", "graphprotocol/graph-node"), ("RENDER", "Render", ""), ("ETC", "Ethereum Classic", "etclabscore/core-geth"), ("VET", "VeChain", "vechain/thor")]


def s3():
    import boto3
    return boto3.client("s3")


def load(client, key):
    raw = client.get_object(Bucket=BUCKET, Key=key)["Body"].read()
    return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)


def put(client, key, obj):
    body = gzip.compress(json.dumps(obj, separators=(",", ":"), allow_nan=False).encode(), 6)
    client.put_object(Bucket=BUCKET, Key=key, Body=body, ContentType="application/json", ContentEncoding="gzip", CacheControl="max-age=1800")
    return len(body)


def ask(url, body=None, tries=3, wait=50):
    err = None
    for k in range(tries):
        try:
            q = urllib.request.Request(url, data=json.dumps(body).encode() if body else None, headers=dict(UA, **({"Content-Type": "application/json"} if body else {})))
            with urllib.request.urlopen(q, timeout=wait) as r:
                b = r.read()
            return json.loads(gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b)
        except urllib.error.HTTPError as e:
            err = e
            if e.code not in (429, 500, 502, 503, 504):
                raise
            time.sleep(4 * (k + 1) if e.code == 429 else 1 + k)
        except Exception as e:  # noqa: BLE001
            err = e
            time.sleep(1 + k)
    raise err


def soft(notes, what, url, body=None, tries=2, wait=40):
    try:
        return ask(url, body, tries, wait)
    except Exception as e:  # noqa: BLE001
        notes.append("%s not read (%s)" % (what, str(e)[:60]))
        return None


class Pace:
    """no more than n starts a second"""
    def __init__(self, n):
        self.gap, self.at, self.lock = 1.0 / n, 0.0, threading.Lock()

    def wait(self):
        with self.lock:
            t = max(time.time(), self.at)
            self.at = t + self.gap
        time.sleep(max(0, t - time.time()))


def do_traders(cx):
    rows = ask("https://stats-data.hyperliquid.xyz/Mainnet/leaderboard", wait=90)["leaderboardRows"]
    T, board = B.pick_traders(rows)
    del rows
    meta = ask(HL, {"type": "metaAndAssetCtxs"})
    pace, got = Pace(8), {}   # the open limit is 600 of these a minute

    def one(t):
        pace.wait()
        try:
            got[t["a"]] = ask(HL, {"type": "clearinghouseState", "user": t["a"]}, 3, 20)
        except Exception:  # noqa: BLE001
            pass
    with ThreadPoolExecutor(12) as ex:
        list(ex.map(one, T))
    if len(got) < len(T) * .6:
        raise RuntimeError("only %d of %d accounts answered" % (len(got), len(T)))
    return B.traders(T, got, meta, board, cx["own"]("traders"), cx["today"])


def do_chains(cx):
    n = cx["notes"]
    J = {"hist": LL + "v2/historicalChainTvl", "chains": LL + "v2/chains", "dex": LL + "overview/dexs?" + NC % "false", "fee": LL + "overview/fees?" + NC % "false", "oi": LL + "overview/open-interest?" + NC % "false", "stables": "https://stablecoins.llama.fi/stablecoinchains", "protocols": LL + "protocols"}
    with ThreadPoolExecutor(4) as ex:
        R = dict(zip(J, ex.map(ask, J.values())))
    for k in ("dex", "fee", "oi"):
        R[k] = R[k]["totalDataChart"]
    R["chains"] = sorted((c for c in R["chains"] if c.get("tvl")), key=lambda c: -c["tvl"])[:45]
    names = [c["name"] for c in R["chains"]]
    q = lambda x: urllib.request.quote(x)
    with ThreadPoolExecutor(6) as ex:
        R["by"] = dict(zip(names, ex.map(lambda x: soft(n, x + " history", LL + "v2/historicalChainTvl/" + q(x)), names)))
        def vol(kind):
            def g(x):
                d = soft([], x, LL + "overview/%s/%s?%s" % (kind, q(x), NC % "true"), None, 2, 25)
                return [d["total30d"], d.get("total60dto30d")] if d and d.get("total30d") else None
            return g
        R["dexby"] = dict(zip(names, ex.map(vol("dexs"), names)))
        R["feeby"] = dict(zip(names, ex.map(vol("fees"), names)))
    cx["cex"] = R["protocols"]
    return B.chains(R, cx["btc"], cx["days"], cx["market"])


def do_exchanges(cx):
    n = cx["notes"]
    P = cx.get("cex") or ask(LL + "protocols")
    top = sorted((p for p in P if p.get("category") == "CEX" and (p.get("tvl") or 0) > 2e8), key=lambda p: -p["tvl"])
    res, meta = {}, {p["name"].replace(" CEX", ""): p["tvl"] for p in top}
    for p in top[:16]:   # one at a time: some of these files are 50 MB
        d = soft(n, p["name"], LL + "protocol/" + p["slug"], None, 2, 80)
        if d:
            r = B.reserve(d, cx["days"])
            if any(r["btc"]) or any(r["st"]):
                res[p["name"].replace(" CEX", "")] = r
        del d
    ex, der = soft(n, "exchange volumes", CG + "exchanges?per_page=40"), soft(n, "futures volumes", CG + "derivatives/exchanges?per_page=20&order=open_interest_btc_desc")
    px = cx["btc"][-1]
    spot = [{"id": x["name"], "vol": round((x.get("trade_volume_24h_btc") or 0) * px), "trust": x.get("trust_score"), "year": x.get("year_established"), "land": x.get("country")} for x in ex or []]
    fut = [{"id": x["name"].replace(" (Futures)", ""), "oi": round((x.get("open_interest_btc") or 0) * px), "vol": round((B.f(x.get("trade_volume_24h_btc")) or 0) * px)} for x in der or []]
    return B.exchanges(res, meta, sorted(spot, key=lambda x: -x["vol"])[:25], sorted(fut, key=lambda x: -x["oi"])[:15], cx["btc"], cx["days"])


def do_buzz(cx):
    n, own = cx["notes"], cx["own"]("buzz") or {}
    ape = (soft(n, "mentions", "https://apewisdom.io/api/v1.0/filter/all-crypto/page/1") or {}).get("results") or []
    trend = soft(n, "searches", CG + "search/trending")
    old, dev = {r["repo"]: r for r in own.get("dev") or []}, []
    for s, nm, repo in REPOS:
        if not repo:
            continue
        w = None
        for k in range(2):   # the first ask of a repo makes GitHub count, the second reads it
            try:
                x = ask("https://api.github.com/repos/%s/stats/participation" % repo, None, 1, 20)
                w = x.get("all") if isinstance(x, dict) else None
            except Exception:  # noqa: BLE001
                break
            if w:
                break
            time.sleep(2)
        if w and sum(w):
            dev.append({"id": s, "n": nm, "repo": repo, "w": w})
        elif repo in old:
            dev.append({"id": s, "n": nm, "repo": repo, "w": old[repo]["w"]})
    if not ape and not dev:
        raise RuntimeError("neither mentions nor code answered")
    return B.buzz(ape, trend, dev, cx["market"], own, cx["today"])


def do_stocks(cx):
    px = {}
    for t in ["SPY"] + [x[0] for x in B.STOCKS]:
        y = soft(cx["notes"], t, "https://query1.finance.yahoo.com/v8/finance/chart/%s?period1=1514764800&period2=%d&interval=1d" % (t, time.time()), None, 2, 20)
        try:
            y = y["chart"]["result"][0]
            old = {datetime.fromtimestamp(a, timezone.utc).date().isoformat(): c for a, c in zip(y["timestamp"], y["indicators"]["adjclose"][0]["adjclose"]) if c}
        except (TypeError, KeyError, IndexError):
            old = {}
        own = dict(PB.closes(t, 2100, False))
        same = [d for d in sorted(own)[-30:] if d in old]
        if old and same and max(abs(old[d] / own[d] - 1) for d in same[-5:]) > .03:   # two sources that disagree: the system's own, which is shorter
            cx["notes"].append("%s: two price sources disagree, the shorter one is used" % t)
            old = {}
        if old or own:
            px[t] = old or own
        time.sleep(.15)
    if len(px) < 15:
        raise RuntimeError("only %d stocks have prices" % len(px))
    return B.stocks(px, cx["btc"], None, cx["days"])


def do_tools(cx):
    P = {"BTC": cx["btc"]}
    for k in ("eth", "sol"):
        m = load(cx["client"], "data/warm/coinmetrics/a/%s.json.gz" % k)["m"]
        P[k.upper()] = S.fill(m.get("PriceUSD") or m.get("ReferenceRateUSD"), cx["days"])
    for k, t in (("SPX", "SPY"), ("GLD", "GLD")):
        P[k] = S.fill(load(cx["client"], "asset-returns-bank/%s.json.gz" % t)["rows"], cx["days"])
    out = {"as_of": cx["days"][-1], "drip": B.drip(P, cx["days"])}
    y = soft(cx["notes"], "CME futures", "https://query1.finance.yahoo.com/v8/finance/chart/BTC%%3DF?period1=1513000000&period2=%d&interval=1d" % time.time())
    if y:
        r = y["chart"]["result"][0]
        q = r["indicators"]["quote"][0]
        bars = [(datetime.fromtimestamp(t, timezone.utc).date().isoformat(), *v) for t, *v in zip(r["timestamp"], q["open"], q["high"], q["low"], q["close"]) if all(v)]
        out["gaps"] = B.gaps(sorted(set(bars)), cx["btc"], cx["days"])
    return out


def run(event=None, context=None, log=print):
    event = event or {}
    t0, notes, client = time.time(), [], s3()
    now = datetime.now(timezone.utc)
    btc = load(client, "data/warm/coinmetrics/a/btc.json.gz")["m"]["PriceUSD"]
    days = S.days_between(btc[0][0], btc[-1][0])
    market = {}
    try:
        for r in load(client, "data/crypto-screener.json")["rows"]:
            k = "sym:" + r["s"]
            if k not in market or (r.get("mc") or 0) > (market[k]["cap"] or 0):
                market[k] = {"cap": r.get("mc"), "d": r.get("d1"), "w": r.get("d7"), "y": r.get("y1")}
    except Exception as e:  # noqa: BLE001
        notes.append("coin prices not read (%s)" % type(e).__name__)

    def own(k):
        try:
            return load(client, KEYS[k])
        except Exception:  # noqa: BLE001
            return None
    cx = {"client": client, "notes": notes, "btc": S.fill(btc, days), "days": days, "market": market, "own": own, "today": now.date().isoformat()}
    out, size, bad = {}, {}, []
    for k, fn in (("traders", do_traders), ("chains", do_chains), ("exchanges", do_exchanges), ("buzz", do_buzz), ("stocks", do_stocks), ("tools", do_tools)):
        if event.get("only") and k not in event["only"]:
            continue
        try:
            d = fn(cx)
            d.update(engine=ENGINE, version=VERSION, generated_at=datetime.now(timezone.utc).isoformat(timespec="seconds"), credit=CREDIT[k], notes=list(notes))
            out[k] = d
            if not event.get("dry"):
                size[k] = put(client, KEYS[k], d)
            log("%s %.0f s" % (k, time.time() - t0))
        except Exception as e:  # noqa: BLE001
            bad.append("%s: %s" % (k, repr(e)[:200]))
            if event.get("dry"):
                import traceback
                log(traceback.format_exc()[-1200:])
    if event.get("dry"):
        return {"docs": out, "notes": notes, "bad": bad, "seconds": round(time.time() - t0)}
    log("done %.0f s %s %s" % (time.time() - t0, bad, notes))
    if len(bad) > 1 or not out:
        raise RuntimeError("; ".join(bad))
    return {"ok": True, "as_of": days[-1], "bytes": size, "bad": bad, "notes": notes, "seconds": round(time.time() - t0)}


def lambda_handler(event, context):
    return run(event, context)
