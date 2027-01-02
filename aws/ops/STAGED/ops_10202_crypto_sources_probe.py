#!/usr/bin/env python3
"""ops 10202 - read-only probe for the crypto data plan (Khalid, 2026-12-17: "give me best crypto plan to improve crypto data in my
system exponentially").

What the system already has was read from its documents (Dec 17). This asks the free sources that would fill the gaps found there:
  - spot bitcoin / ether fund flows (data/crypto-etf-flows.json answers "no flow data": Polygon's fund-flows endpoint is gone):
    Farside's daily tables, FMP's fund info and market value history (shares outstanding x price gives creations and redemptions);
  - exchange futures positioning beyond Hyperliquid: OKX public statistics (open interest, long/short accounts, taker volume,
    funding history, liquidations), Deribit futures, Bybit and Binance (both may refuse US addresses);
  - Korea premium (Upbit, free public candles).
Prints status, first and last day and size of each answer; no keys or presigned links are printed. Changes nothing.
"""
import json
import re
import sys
import time
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
from ops_report import report  # noqa: E402

NAME = "ops_10202_crypto_sources_probe"
UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0 Safari/537.36"


def get(url, headers=None, timeout=45, raw=False):
    h = {"User-Agent": UA, "Accept": "application/json,text/html;q=0.9,*/*;q=0.8"}
    h.update(headers or {})
    try:
        with urllib.request.urlopen(urllib.request.Request(url, headers=h), timeout=timeout) as resp:
            body = resp.read()
            if raw:
                return resp.status, body.decode("utf-8", "replace")
            try:
                return resp.status, json.loads(body)
            except Exception:  # noqa: BLE001
                return resp.status, body.decode("utf-8", "replace")[:400]
    except urllib.error.HTTPError as e:
        return e.code, e.read()[:300].decode("utf-8", "replace")
    except Exception as e:  # noqa: BLE001
        return 0, str(e)[:200]


def day(ms):
    v = float(ms)
    if v > 1e11:
        v /= 1000
    return datetime.fromtimestamp(v, timezone.utc).strftime("%Y-%m-%d")


def clean(text, key):
    return str(text).replace(key, "<key>") if key else str(text)


def main():
    with report(NAME) as r:
        out = {}

        r.section("Farside spot fund flows")
        for name, url in (("btc", "https://farside.co.uk/bitcoin-etf-flow-all-data/"), ("eth", "https://farside.co.uk/ethereum-etf-flow-all-data/"),
                          ("btc-plain", "https://farside.co.uk/btc/")):
            st, html = get(url, raw=True, timeout=60)
            html = html if isinstance(html, str) else ""
            dates = re.findall(r">\s*(\d{1,2} [A-Z][a-z]{2} 20\d\d)\s*<", html)
            tick = [t for t in ("IBIT", "FBTC", "GBTC", "ETHA", "ETHE", "ARKB", "BITB") if t in html]
            out["farside_" + name] = {"status": st, "bytes": len(html), "dates": len(dates), "first": dates[:1], "last": dates[-2:], "tickers": tick,
                                      "cloudflare": "cf-chl" in html or "Just a moment" in html}
            r.log("%s: %s" % (name, json.dumps(out["farside_" + name])))
            time.sleep(2)

        r.section("FMP fund data (key held)")
        try:
            from managed_secret import managed_secret
            fk = managed_secret(("FMP_KEY", "FMP_API_KEY"), ("/justhodl/fmp/api-key",))
        except Exception as e:  # noqa: BLE001
            fk = None
            r.warn("FMP key not read: %s" % str(e)[:80])
        if fk:
            for label, path in (("etf-info", "stable/etf/info?symbol=IBIT"),
                                ("mcap-hist", "stable/historical-market-capitalization?symbol=IBIT&from=2024-01-01&limit=5000"),
                                ("shares-float", "stable/shares-float?symbol=IBIT"),
                                ("quote", "stable/quote?symbol=IBIT"),
                                ("etf-info-ETHA", "stable/etf/info?symbol=ETHA"),
                                ("mcap-hist-GBTC", "stable/historical-market-capitalization?symbol=GBTC&from=2023-12-01&limit=5000"),
                                ("v4-etf-flows", "api/v4/etf-fund-flows?symbol=IBIT")):
                st, j = get("https://financialmodelingprep.com/%s&apikey=%s" % (path, fk), timeout=60)
                if isinstance(j, list) and j and isinstance(j[0], dict):
                    ds = sorted(str(x.get("date", ""))[:10] for x in j if x.get("date"))
                    info = {"status": st, "n": len(j), "first": ds[:1], "last": ds[-1:], "keys": list(j[0].keys())[:25], "sample": {k: j[0][k] for k in list(j[0].keys())[:12]}}
                else:
                    info = {"status": st, "body": clean(json.dumps(j) if not isinstance(j, str) else j, fk)[:300]}
                out["fmp_" + label] = info
                r.log("FMP %s: %s" % (label, clean(json.dumps(info), fk)[:900]))
                time.sleep(0.5)

        r.section("Exchange futures positioning")
        asks = [
            ("okx-oi-vol", "https://www.okx.com/api/v5/rubik/stat/contracts/open-interest-volume?ccy=BTC&period=1D"),
            ("okx-ls", "https://www.okx.com/api/v5/rubik/stat/contracts/long-short-account-ratio?ccy=BTC&period=1D"),
            ("okx-taker", "https://www.okx.com/api/v5/rubik/stat/taker-volume?ccy=BTC&instType=CONTRACTS&period=1D"),
            ("okx-oi-hist", "https://www.okx.com/api/v5/rubik/stat/contracts/open-interest-history?instId=BTC-USDT-SWAP&period=1D&limit=100"),
            ("okx-funding-hist", "https://www.okx.com/api/v5/public/funding-rate-history?instId=BTC-USDT-SWAP&limit=100"),
            ("okx-liq", "https://www.okx.com/api/v5/public/liquidation-orders?instType=SWAP&uly=BTC-USDT&state=filled&limit=100"),
            ("okx-oi-now", "https://www.okx.com/api/v5/public/open-interest?instType=SWAP"),
            ("deribit-fut", "https://www.deribit.com/api/v2/public/get_book_summary_by_currency?currency=BTC&kind=future"),
            ("bybit-oi", "https://api.bybit.com/v5/market/open-interest?category=linear&symbol=BTCUSDT&intervalTime=1d&limit=200"),
            ("bybit-ls", "https://api.bybit.com/v5/market/account-ratio?category=linear&symbol=BTCUSDT&period=1d&limit=500"),
            ("binance-oi", "https://fapi.binance.com/futures/data/openInterestHist?symbol=BTCUSDT&period=1d&limit=30"),
            ("binance-vision-fut", "https://data.binance.vision/?prefix=data/futures/um/daily/metrics/BTCUSDT/"),
            ("coinbase-intl", "https://api.international.coinbase.com/api/v1/instruments/BTC-PERP/quote"),
            ("bitmex-oi", "https://www.bitmex.com/api/v1/instrument?symbol=XBTUSD&columns=openInterest,openValue,fundingRate"),
            ("kraken-fut", "https://futures.kraken.com/derivatives/api/v3/tickers"),
            ("upbit-btc", "https://api.upbit.com/v1/candles/days?market=KRW-BTC&count=200"),
            ("upbit-markets", "https://api.upbit.com/v1/market/all"),
        ]
        for label, url in asks:
            st, j = get(url, raw=label == "binance-vision-fut")
            info = {"status": st}
            data = j.get("data") if isinstance(j, dict) and "data" in j else (j.get("result") if isinstance(j, dict) and "result" in j else j)
            if isinstance(data, dict) and "list" in data:
                data = data["list"]
            if isinstance(data, list) and data:
                first = data[0]
                info["n"] = len(data)
                ts = []
                for x in data:
                    v = x[0] if isinstance(x, list) else (x.get("ts") or x.get("timestamp") or x.get("fundingTime") or x.get("candle_date_time_utc") if isinstance(x, dict) else None)
                    if isinstance(x, dict) and x.get("details"):
                        info["details"] = len(x["details"])
                        v = x["details"][0].get("ts") if x["details"] else v
                    try:
                        ts.append(day(v) if str(v).isdigit() else str(v)[:10])
                    except Exception:  # noqa: BLE001
                        pass
                ts = sorted(t for t in ts if t)
                info.update(first=ts[:1], last=ts[-1:], sample=json.dumps(first)[:240])
            else:
                info["body"] = (json.dumps(j) if not isinstance(j, str) else j)[:300]
            out[label] = info
            r.log("%s: %s" % (label, json.dumps(info)[:700]))
            time.sleep(0.4)
        (ROOT / "aws" / "ops" / "reports").mkdir(parents=True, exist_ok=True)
        (ROOT / "aws" / "ops" / "reports" / "10202-crypto-sources-probe.json").write_text(json.dumps(out, indent=1))
        r.ok("probe done; answers in aws/ops/reports/10202-crypto-sources-probe.json")
    if False:
        sys.exit(1)


if __name__ == "__main__":
    main()
