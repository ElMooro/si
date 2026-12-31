#!/usr/bin/env python3
"""ops 19909 - shapes for the crypto desk's second batch (options, funds, funding map, Ether, mood, yields and hacks): public free addresses and our own
documents, field names with one sample each. Read only; prints no licensed table."""
from pathlib import Path
import concurrent.futures as cf
import gzip
import json
import sys
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
for p in ("aws/ops", "aws/shared"):
    sys.path.insert(0, str(ROOT / p))
NAME, B = "ops_19909_crypto_second_batch_shapes", "justhodl-dashboard-live"
URLS = {
    "ultrasound": "https://ultrasound.money/api/v2/fees/supply-over-time", "gtp_master": "https://api.growthepie.com/v1/master.json", "gtp_fund": "https://api.growthepie.com/v1/fundamentals.json", "hacks": "https://api.llama.fi/hacks", "pools": "https://yields.llama.fi/pools",
    "kalshi_series": "https://api.elections.kalshi.com/trade-api/v2/series?category=Crypto", "kalshi_max": "https://api.elections.kalshi.com/trade-api/v2/markets?series_ticker=KXBTCMAXY&limit=20", "kalshi_min": "https://api.elections.kalshi.com/trade-api/v2/markets?series_ticker=KXBTCMINY&limit=20",
    "poly": "https://gamma-api.polymarket.com/events?limit=40&tag_slug=crypto&closed=false&order=volume24hr&ascending=false", "poly_btc": "https://gamma-api.polymarket.com/events?limit=40&tag_slug=bitcoin&closed=false&order=liquidity&ascending=false", "wiki": "https://wikimedia.org/api/rest_v1/metrics/pageviews/per-article/en.wikipedia/all-access/user/Bitcoin/daily/2015070100/2026123100",
    "fng": "https://api.alternative.me/fng/?limit=0", "deribit": "https://www.deribit.com/api/v2/public/get_book_summary_by_currency?currency=BTC&kind=option", "deribit_fut": "https://www.deribit.com/api/v2/public/get_book_summary_by_currency?currency=BTC&kind=future",
    "hl": "POST https://api.hyperliquid.xyz/info predictedFundings"}
DOCS = ["data/crypto-options.json", "data/crypto-options-surface.json", "data/crypto-gex.json", "data/crypto-dvol.json", "data/crypto-basis.json", "data/crypto-etf-arb.json", "data/coinbase-premium.json", "data/coinbase-premium-history.json", "data/crypto-treasuries.json", "data/crypto-etf-flows.json", "data/crypto-cot.json",
        "data/crypto-etf-flows/funds.json", "data/crypto-positioning.json", "data/crypto-funding.json", "data/warm/crypto-venues/series.json.gz", "data/crypto-options-history.json"]


def shape(x, d=0):
    if isinstance(x, dict):
        ks = list(x)
        if len(ks) > 45:
            return "{%d keys like %r: %s}" % (len(ks), ks[0], shape(x[ks[0]], d + 1))
        return "{" + ", ".join("%s: %s" % (k, shape(x[k], d + 1)) for k in ks) + "}" if d < 6 else "{..}"
    if isinstance(x, list):
        return "[%d x %s .. %s]" % (len(x), shape(x[0], d + 1), shape(x[-1], d + 1) if len(x) > 1 and not isinstance(x[-1], (dict, list)) else "") if x else "[]"
    return json.dumps(x)[:46]


def web(u):
    try:
        data = None
        if u.startswith("POST "):
            _, u, t = u.split()
            data = json.dumps({"type": t}).encode()
        rq = urllib.request.Request(u, data=data, headers={"User-Agent": "Mozilla/5.0 (compatible; research)", "Content-Type": "application/json", "Accept": "application/json"})
        with urllib.request.urlopen(rq, timeout=50) as z:
            return json.loads(z.read())
    except Exception as e:  # noqa: BLE001
        return {"error": str(e)[:200]}


def main():
    from ops_report import report
    import boto3
    s3 = boto3.client("s3", region_name="us-east-1")

    def doc(k):
        try:
            raw = s3.get_object(Bucket=B, Key=k)["Body"].read()
            return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)
        except Exception as e:  # noqa: BLE001
            return {"error": str(e)[:100]}
    with report(NAME) as r, cf.ThreadPoolExecutor(8) as ex:
        W = dict(zip(URLS, ex.map(web, URLS.values())))
        D = dict(zip(DOCS, ex.map(doc, DOCS)))
        for k, v in list(W.items()) + list(D.items()):
            if k == "gtp_fund" and isinstance(v, list):
                r.log("gtp_fund %d rows, metrics %s, origins %s" % (len(v), sorted({x["metric_key"] for x in v})[:80], sorted({x["origin_key"] for x in v})))
                continue
            if k == "pools" and "data" in v:
                v = v["data"]
                r.log("pools %d %s" % (len(v), json.dumps(sorted(v, key=lambda x: -(x.get("tvlUsd") or 0))[1])[:1500]))
                continue
            if k == "kalshi_series" and "series" in v:
                r.log("kalshi series %s" % [(x.get("ticker"), x.get("title")) for x in v["series"]][:120])
                continue
            if k.startswith("poly") and isinstance(v, list):
                for e in v:
                    r.log("%s | %s | end %s vol %s liq %s | %s" % (k, e.get("title"), (e.get("endDate") or "")[:10], e.get("volume"), e.get("liquidity"), [(m.get("groupItemTitle") or m.get("question"), m.get("outcomePrices"), m.get("closed")) for m in e.get("markets") or []][:6]))
                continue
            r.log(("%s | %s" % (k, shape(v)))[:3800])


if __name__ == "__main__":
    main()
