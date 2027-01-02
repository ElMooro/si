#!/usr/bin/env python3
"""ops 10203 - read-only check of the new spot fund flow parser before it ships (Khalid, 2026-12-17: "give me best crypto plan
to improve crypto data in my system exponentially"; data/crypto-etf-flows.json has been blank since Polygon's endpoint stopped).

Runs justhodl-crypto-etf-flows 2.0's pure parser (ef_build.parse_farside) on Farside's live all-data pages and prints the funds,
row count, first and last day, totals check and the last rows; compares IBIT against FMP's market value x price estimate;
looks at Upbit day candle paging (Korea premium) and the Binance public futures metrics archive. Changes nothing; prints no keys.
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

NAME = "ops_10203_etf_flow_parse_probe"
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
    sys.path.insert(0, str(ROOT / "aws" / "lambdas" / "justhodl-crypto-etf-flows" / "source"))
    import ef_build as B
    with report(NAME) as r:
        out = {}
        r.section("Farside parse")
        tables = {}
        for coin, url in (("BTC", "https://farside.co.uk/bitcoin-etf-flow-all-data/"), ("ETH", "https://farside.co.uk/ethereum-etf-flow-all-data/")):
            st, page = get(url, raw=True, timeout=60)
            t = B.parse_farside(page if isinstance(page, str) else "")
            tables[coin] = t
            rows = t["rows"]
            info = {"status": st, "funds": t["funds"], "rows": len(rows), "first": rows[0]["date"] if rows else None,
                    "last": rows[-1]["date"] if rows else None, "checked": t["checked"], "off": t["mismatch"],
                    "since_launch_musd": round(sum(B.day_total(x) or 0 for x in rows) / 1e6, 1)}
            out[coin] = info
            r.log("%s: %s" % (coin, json.dumps(info)))
            for x in rows[:2] + rows[-4:]:
                r.log("  %s %s total=%s" % (x["date"], json.dumps(x["f"]), x["total"]))
            off = [x for x in rows if x["total"] is not None and abs(sum(v for v in x["f"].values() if v is not None) - x["total"]) > max(1.0, 0.02 * abs(x["total"]))]
            for x in off[:5]:
                r.log("  off: %s %s total=%s" % (x["date"], json.dumps(x["f"]), x["total"]))
            if len(rows) < 100:
                r.warn("%s: fewer than 100 rows parsed" % coin)
            time.sleep(2)
        r.section("FMP estimate vs Farside (IBIT, ETHA)")
        try:
            from managed_secret import managed_secret
            fk = managed_secret(("FMP_KEY", "FMP_API_KEY"), ("/justhodl/fmp/api-key",))
        except Exception as e:  # noqa: BLE001
            fk = None
            r.warn("FMP key not read: %s" % str(e)[:80])
        if fk:
            for coin, etf in (("BTC", "IBIT"), ("ETH", "ETHA")):
                st, mc = get("https://financialmodelingprep.com/stable/historical-market-capitalization?symbol=%s&from=2023-12-01&limit=5000&apikey=%s" % (etf, fk))
                st2, pxs = get("https://financialmodelingprep.com/stable/historical-price-eod/light?symbol=%s&from=2023-12-01&apikey=%s" % (etf, fk))
                mcap = {x["date"][:10]: float(x["marketCap"]) for x in (mc if isinstance(mc, list) else []) if x.get("marketCap")}
                px = {x["date"][:10]: float(x["price"]) for x in (pxs if isinstance(pxs, list) else []) if x.get("price")}
                est = B.fmp_flows(mcap, px)
                fs = {x["date"]: x["f"][etf] * 1e6 for x in tables[coin]["rows"] if x["f"].get(etf) is not None}
                cmp_ = B.compare(fs, est)
                shares = [round(mcap[d] / px[d]) for d in sorted(mcap)[-8:] if d in px]
                r.log("%s %s: %s; last shares %s" % (coin, etf, json.dumps(cmp_), shares))
                out["fmp_" + etf] = cmp_
        r.section("Upbit paging and Binance metrics archive")
        st, j = get("https://api.upbit.com/v1/candles/days?market=KRW-BTC&count=200&to=2017-12-01T00:00:00Z")
        r.log("upbit KRW-BTC to 2017-12-01: status %s n=%s first=%s last=%s" % (st, len(j) if isinstance(j, list) else 0,
              (j[-1].get("candle_date_time_utc") if isinstance(j, list) and j else None), (j[0].get("candle_date_time_utc") if isinstance(j, list) and j else None)))
        st, j = get("https://api.upbit.com/v1/candles/days?market=USDT-BTC&count=5")
        r.log("upbit USDT-BTC: status %s %s" % (st, (json.dumps(j[0])[:200] if isinstance(j, list) and j else str(j)[:200])))
        st, page = get("https://s3-ap-northeast-1.amazonaws.com/data.binance.vision?delimiter=/&prefix=data/futures/um/daily/metrics/BTCUSDT/", raw=True)
        keys = re.findall(r"<Key>([^<]+)</Key>", page if isinstance(page, str) else "")
        r.log("binance metrics archive: status %s keys %d first %s last %s" % (st, len(keys), keys[:1], keys[-1:]))
        st, page = get("https://s3-ap-northeast-1.amazonaws.com/data.binance.vision?prefix=data/futures/um/daily/metrics/BTCUSDT/BTCUSDT-metrics-2021-12&max-keys=3", raw=True)
        r.log("binance metrics 2021-12: %s" % re.findall(r"<Key>([^<]+)</Key>", page if isinstance(page, str) else "")[:3])
        r.ok("probe done")
    if False:
        sys.exit(1)


if __name__ == "__main__":
    main()
