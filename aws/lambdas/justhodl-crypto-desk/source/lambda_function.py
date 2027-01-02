"""justhodl-crypto-desk - the crypto home page: every crypto tool with what it says today, the coin screener, and fees and revenue by protocol
and chain.

Khalid, 2026-12-31 21:14 UTC: "My system barely have any crypto tool". Once a day after the other crypto engines. New reads: DefiLlama's public
fees, revenue, holders' revenue, protocols and chains (free, no key). Everything else comes from documents the system already writes.

  data/crypto-desk.json       tools by group with today's line, prices, the week's movers
  data/crypto-screener.json   about 1,000 coins: returns, risk, trend, funding, buying, dilution, what the coin costs against its fees
  data/crypto-fees.json       protocols and chains by fees, revenue and what holders are paid
"""
from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import gzip
import json
import os
import time
import urllib.request

import cd_build as B
import cd_series as SR
import crypto_bank as K

ENGINE, VERSION = "justhodl-crypto-desk", "1.0.0"
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
LLAMA = "https://api.llama.fi/"
OV = LLAMA + "overview/fees?excludeTotalDataChart=true&excludeTotalDataChartBreakdown=true&dataType="
CREDIT = "Fees, revenue, value locked: DefiLlama. Prices and market values: CoinMarketCap. Bars: Binance public market data. Funding and open bets: eleven exchanges' public pages. S&P 500: the system's own dividend-adjusted history."
DOCS = {"strategies": "data/crypto-strategies.json", "dominance": "data/crypto-dominance.json", "miners": "data/crypto-miners-desk.json", "transfers": "data/crypto-transfers.json", "seasons": "data/crypto-seasons.json", "together": "data/crypto-together.json",
        "liquidity": "data/crypto-liquidity.json", "positioning": "data/crypto-positioning.json", "pressure": "data/crypto-pressure.json", "venues": "data/crypto-venues.json", "narratives": "data/crypto-narratives.json", "treasuries": "data/crypto-treasuries.json",
        "etf": "data/crypto-etf-flows.json", "ratios": "data/onchain-ratios.json", "alts": "data/alts-vs-btc.json", "altseason": "data/altseason.json", "map": "data/crypto-map.json", "risk": "data/crypto-cycle-risk.json", "opps": "data/crypto-opportunities.json",
        "options": "data/crypto-options-desk.json", "ether": "data/ether-desk.json", "mood": "data/crypto-mood.json", "funds": "data/crypto-funds.json", "funding": "data/crypto-funding-map.json", "yields": "data/crypto-yields.json", "cycle": "data/bitcoin-cycle.json", "holders": "data/bitcoin-holders.json", "network": "data/bitcoin-network.json", "cexs": "data/crypto-exchanges.json", "whales": "data/crypto-traders.json", "chains": "data/crypto-chains.json", "stocks": "data/crypto-stocks.json", "tools": "data/crypto-tools.json", "buzz": "data/crypto-buzz.json", "dump": "data/crypto-dump.json", "board": "data/alts-vs-btc/board.json"}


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


def ask(url):
    return json.loads(K.get(url, tries=3, timeout=90))


def run(event=None, context=None, log=print):
    event = event or {}
    t0 = time.time()
    client, notes = s3(), []
    today = datetime.now(timezone.utc).date().isoformat()

    def doc(kv):
        try:
            return kv[0], load(client, kv[1])
        except Exception as e:  # noqa: BLE001
            return kv[0], None
    with ThreadPoolExecutor(8) as ex:
        D = {k: v for k, v in ex.map(doc, DOCS.items()) if v}
        bank = ex.submit(load, client, "crypto-lab-bank/v1/binance.json.gz")
        spy = ex.submit(load, client, "asset-returns-bank/SPY.json.gz")
        warm = ex.submit(load, client, "data/warm/defillama/series.json.gz")
        q = {k: ex.submit(ask, u) for k, u in (("f", OV + "dailyFees"), ("r", OV + "dailyRevenue"), ("h", OV + "dailyHoldersRevenue"), ("p", LLAMA + "protocols"), ("c", LLAMA + "v2/chains"))}
    bank, spy = bank.result(), B.spy_row(spy.result()["rows"])
    miss = [k for k in DOCS if k not in D]
    log("documents %d, missing %s, %.0f s" % (len(D), miss, time.time() - t0))
    groups = []
    try:
        L = {k: v.result() for k, v in q.items()}
        groups = B.fee_groups(L["f"].get("protocols") or [], L["r"].get("protocols") or [], L["h"].get("protocols") or [], L["p"], L["c"])
        del L
    except Exception as e:  # noqa: BLE001
        notes.append("DefiLlama did not answer (%s)" % type(e).__name__)
    first = B.screener(D["board"], D.get("venues") or {}, D.get("pressure") or {}, bank, K.is_share, [], spy, today)
    coins = {x["id"]: x for x in first["rows"]}
    head = {"engine": ENGINE, "version": VERSION, "generated_at": datetime.now(timezone.utc).isoformat(timespec="seconds"), "credit": CREDIT, "notes": notes}
    if groups:
        fees = B.fees_doc(groups, coins, today)
        try:
            hist = {s["id"]: s for s in warm.result()["series"] if s["id"].startswith("activity.")}
            fees["history"] = {k: {"n": s["name"], "d": [o[0] for o in s["obs"]][::7], "v": [B.sig(o[1]) for o in s["obs"]][::7]} for k, s in hist.items()}
        except Exception as e:  # noqa: BLE001
            notes.append("the fee history did not load (%s)" % type(e).__name__)
        fees.update(head)
    else:
        fees = load(client, "data/crypto-fees.json")   # the last good one stays
    D["fees"] = fees
    scr = B.screener(D["board"], D.get("venues") or {}, D.get("pressure") or {}, bank, K.is_share, fees["apps"] + fees["chains"], spy, today)
    scr.update(head)
    D["screener"] = scr
    tools = B.lines(D)
    top = [x for x in scr["rows"] if x["r"] <= 130][:100]
    mv = sorted((x for x in top if x.get("d7") is not None), key=lambda x: -x["d7"])
    keep = lambda x: {k: x.get(k) for k in ("s", "n", "p", "d1", "d7", "m1", "y1", "hi", "mc")}  # noqa: E731
    desk = dict(head, as_of=scr["as_of"], tools=tools, spy=spy, big=[keep(x) for x in scr["rows"][:10]], up=[keep(x) for x in mv[:8]], down=[keep(x) for x in mv[::-1][:8]], sum=scr["sum"],
                read=[t for t in (B.g(D, "strategies.read"), B.g(D, "dominance.season")) if t], season=B.g(D, "dominance.season"), vote=B.g(D, "strategies.vote"), sure=B.g(D, "strategies.sure"), stress=B.g(D, "miners.now.cap"), fg=B.g(D, "strategies.inputs.fear_greed"),
                dom=B.g(D, "dominance.now"), missing=miss)
    log("fees %d rows, screener %d, tools %d (%d silent), %.0f s" % (fees["n"], scr["n"], len(tools), sum(1 for t in tools if not t["now"]), time.time() - t0))
    if event.get("dry"):
        return {"desk": desk, "screener": scr, "fees": fees}
    size = [put(client, "data/crypto-desk.json", desk), put(client, "data/crypto-screener.json", scr), put(client, "data/crypto-fees.json", fees)]
    lib = SR.build(D, "Worked out on JustHodl's crypto pages from open data: Coin Metrics, CoinMarketCap, DefiLlama, Farside, Deribit, Binance, Hyperliquid, Alternative.me, Bitview, mempool.space, Wikimedia", head["generated_at"])
    body = gzip.compress(json.dumps(lib, separators=(",", ":"), allow_nan=False).encode(), 6)
    client.put_object(Bucket=BUCKET, Key=SR.KEY, Body=body, ContentType="application/gzip")
    return {"ok": True, "library": len(lib["series"]), "bytes": size, "seconds": round(time.time() - t0), "notes": notes, "silent": [t["href"] for t in tools if not t["now"]], "missing": miss}


def lambda_handler(event, context):
    return run(event, context)
