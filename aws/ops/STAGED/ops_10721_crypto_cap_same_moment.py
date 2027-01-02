"""ops 10721 (watchlist task, read only): bitcoin and ether market value against TradingView's CRYPTOCAP:BTC / CRYPTOCAP:ETH,
read at the same moment. Three rounds a minute apart; each round reads TradingView's scanner (market value and its own price
in one call), CoinMarketCap's latest quote, CoinGecko's market value and Coin Metrics' daily market value + supply. Also
TradingView's previous daily close (close - change_abs) and week-ago close (from Perf.W) against Coin Metrics' daily values
for the same days. No key is printed; nothing is written."""
import json
import pathlib
import sys
import time
import urllib.parse
import urllib.request
from datetime import datetime, timedelta, timezone

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

TV_IDS = ["CRYPTOCAP:BTC", "CRYPTOCAP:ETH", "CRYPTO:BTCUSD", "CRYPTO:ETHUSD", "COINBASE:BTCUSD", "COINBASE:ETHUSD"]
COLS = ["close", "change_abs", "change", "Perf.W", "description", "update_mode"]


def http(url, data=None, headers=None, timeout=40):
    h = {"User-Agent": "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 Chrome/126.0 Safari/537.36"}
    h.update(headers or {})
    try:
        with urllib.request.urlopen(urllib.request.Request(url, data=data, headers=h), timeout=timeout) as r:
            return r.status, r.read()
    except urllib.error.HTTPError as e:
        return e.code, b""
    except Exception as e:  # noqa: BLE001
        return None, repr(e).encode()[:200]


def tv():
    out = {}
    body = json.dumps({"symbols": {"tickers": TV_IDS, "query": {"types": []}}, "columns": COLS}).encode()
    for mk in ("crypto", "global", "coin"):
        st, raw = http("https://scanner.tradingview.com/%s/scan" % mk, data=body, headers={
            "Origin": "https://www.tradingview.com", "Referer": "https://www.tradingview.com/", "Content-Type": "application/json"})
        if st == 200:
            for row in json.loads(raw).get("data") or []:
                if row["d"] and row["d"][0] is not None:
                    out.setdefault(row["s"], dict(zip(COLS, row["d"])))
    return out


def cmc(key):
    st, raw = http("https://pro-api.coinmarketcap.com/v2/cryptocurrency/quotes/latest?id=1,1027", headers={"X-CMC_PRO_API_KEY": key, "Accept": "application/json"})
    out = {}
    if st == 200:
        for cid, v in (json.loads(raw).get("data") or {}).items():
            v = v[0] if isinstance(v, list) else v
            q = v["quote"]["USD"]
            out[v["symbol"]] = {"cap": q["market_cap"], "price": q["price"], "supply": v.get("circulating_supply"), "at": q.get("last_updated")}
    return st, out


def gecko():
    st, raw = http("https://api.coingecko.com/api/v3/simple/price?ids=bitcoin,ethereum&vs_currencies=usd&include_market_cap=true&include_last_updated_at=true")
    if st != 200:
        return st, {}
    j = json.loads(raw)
    return st, {s: {"cap": j[i]["usd_market_cap"], "price": j[i]["usd"], "at": j[i].get("last_updated_at")} for s, i in (("BTC", "bitcoin"), ("ETH", "ethereum")) if i in j}


def coinmetrics():
    start = (datetime.now(timezone.utc) - timedelta(days=12)).strftime("%Y-%m-%d")
    out = {}
    for a in ("btc", "eth"):
        st, raw = http("https://community-api.coinmetrics.io/v4/timeseries/asset-metrics?" + urllib.parse.urlencode(
            {"assets": a, "metrics": "CapMrktCurUSD,SplyCur,PriceUSD", "frequency": "1d", "start_time": start, "page_size": 100}))
        if st == 200:
            out[a.upper()] = {r["time"][:10]: {k: float(r[k]) for k in ("CapMrktCurUSD", "SplyCur", "PriceUSD") if r.get(k)} for r in json.loads(raw).get("data") or []}
    return out


def pct(a, b):
    return round(100.0 * (a - b) / b, 3) if a and b else None


def main():
    import boto3
    key = boto3.client("ssm").get_parameter(Name="/justhodl/cmc/api-key", WithDecryption=True)["Parameter"]["Value"]
    with report("ops_10721_crypto_cap_same_moment") as r:
        cm = coinmetrics()
        for a in ("BTC", "ETH"):
            days = sorted(cm.get(a, {}))
            r.log("coinmetrics %s days %s..%s last %s" % (a, days[:1], days[-1:], cm.get(a, {}).get(days[-1]) if days else None))
        summary = {}
        for rnd in range(3):
            t0 = datetime.now(timezone.utc).strftime("%H:%M:%S")
            tvv = tv()
            st, cq = cmc(key)
            gst, gq = gecko()
            for a, coin in (("BTC", "CRYPTO:%sUSD"), ("ETH", "CRYPTO:%sUSD")):
                cap = (tvv.get("CRYPTOCAP:" + a) or {}).get("close")
                px = (tvv.get(coin % a) or {}).get("close") or (tvv.get("COINBASE:%sUSD" % a) or {}).get("close")
                tv_supply = cap / px if cap and px else None
                c = cq.get(a) or {}
                g = gq.get(a) or {}
                cml = cm.get(a, {})
                last = cml[max(cml)] if cml else {}
                cm_now = (last.get("SplyCur") or 0) * px if px else None     # Coin Metrics supply x TradingView's own price, same moment
                row = {"round": rnd + 1, "utc": t0, "tv_cap": cap, "tv_price": px, "tv_implied_supply": tv_supply,
                       "cmc_cap": c.get("cap"), "cmc_supply": c.get("supply"), "cmc_vs_tv_pct": pct(c.get("cap"), cap),
                       "cmc_supply_x_tv_price_vs_tv_pct": pct((c.get("supply") or 0) * px if px else None, cap),
                       "gecko_cap": g.get("cap"), "gecko_vs_tv_pct": pct(g.get("cap"), cap),
                       "cm_supply": last.get("SplyCur"), "cm_supply_x_tv_price_vs_tv_pct": pct(cm_now, cap),
                       "cmc_status": st, "gecko_status": gst}
                summary.setdefault(a, []).append(row)
                r.log("round %d %s %s" % (rnd + 1, a, json.dumps(row)))
            # daily closes: TradingView's previous close and week-ago close against Coin Metrics' days
            for a in ("BTC", "ETH"):
                d = tvv.get("CRYPTOCAP:" + a) or {}
                if d.get("close") is not None and d.get("change_abs") is not None and rnd == 0:
                    prev = d["close"] - d["change_abs"]
                    wk = d["close"] / (1 + d["Perf.W"] / 100.0) if d.get("Perf.W") is not None else None
                    cml = cm.get(a, {})
                    today = datetime.now(timezone.utc).date()
                    for label, val, back in (("prev_close", prev, 1), ("week_ago", wk, 7)):
                        for off in (back - 1, back, back + 1):
                            day = (today - timedelta(days=off)).isoformat()
                            v = (cml.get(day) or {}).get("CapMrktCurUSD")
                            r.log("daily %s %s tv=%s coinmetrics[%s]=%s diff=%s%%" % (a, label, val, day, v, pct(v, val)))
            if rnd < 2:
                time.sleep(60)
        r.kv(btc_cmc_vs_tv=[x["cmc_vs_tv_pct"] for x in summary.get("BTC", [])], eth_cmc_vs_tv=[x["cmc_vs_tv_pct"] for x in summary.get("ETH", [])],
             btc_gecko_vs_tv=[x["gecko_vs_tv_pct"] for x in summary.get("BTC", [])], eth_gecko_vs_tv=[x["gecko_vs_tv_pct"] for x in summary.get("ETH", [])])
        r.ok("compared %d rounds" % len(summary.get("BTC", [])))


if __name__ == "__main__":
    main()
