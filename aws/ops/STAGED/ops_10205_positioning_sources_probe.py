#!/usr/bin/env python3
"""ops 10205 - read-only probe for the crypto positioning engine (Khalid, 2026-12-17: "give me best crypto plan to improve crypto
data in my system exponentially"): Binance's public futures archive (daily metrics file layout, newest day, funding and premium
index archives), Upbit KRW history start for BTC and ETH, FMP's USD/KRW history, Binance spot klines from data-api.
Changes nothing; prints no keys.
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

NAME = "ops_10205_positioning_sources_probe"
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


def listing(prefix, marker=None, maxk=1000):
    q = "https://s3-ap-northeast-1.amazonaws.com/data.binance.vision?delimiter=/&prefix=" + prefix + ("&marker=" + marker if marker else "") + "&max-keys=%d" % maxk
    st, page = get(q, raw=True)
    return st, re.findall(r"<Key>([^<]+)</Key>", page if isinstance(page, str) else ""), re.findall(r"<Prefix>([^<]+)</Prefix>", page if isinstance(page, str) else "")


def main():
    import io
    import zipfile
    with report(NAME) as r:
        r.section("Binance archive")
        for pre in ("data/futures/um/daily/metrics/BTCUSDT/", "data/futures/um/monthly/fundingRate/BTCUSDT/",
                    "data/futures/um/monthly/premiumIndexKlines/BTCUSDT/1d/", "data/futures/um/daily/premiumIndexKlines/BTCUSDT/1d/",
                    "data/futures/um/daily/metrics/ETHUSDT/", "data/futures/um/daily/metrics/SOLUSDT/", "data/futures/um/daily/liquidationSnapshot/BTCUSDT/"):
            st, keys, pres = listing(pre)
            zips = [k for k in keys if k.endswith(".zip")]
            r.log("%s: status %s zips %d first %s last %s prefixes %s" % (pre, st, len(zips), zips[:1], zips[-1:], pres[:3]))
        st, keys, _ = listing("data/futures/um/daily/metrics/BTCUSDT/", marker="data/futures/um/daily/metrics/BTCUSDT/BTCUSDT-metrics-2026-12-01")
        zips = [k for k in keys if k.endswith(".zip")]
        r.log("metrics newest: %s (n since Dec 1: %d)" % (zips[-1:], len(zips)))
        t = time.time()
        st, raw = None, None
        try:
            with urllib.request.urlopen(urllib.request.Request("https://data.binance.vision/" + zips[-1], headers={"User-Agent": UA}), timeout=40) as resp:
                raw = resp.read(); st = resp.status
        except Exception as e:  # noqa: BLE001
            r.log("data.binance.vision host: %s" % str(e)[:150])
        if raw is None:
            with urllib.request.urlopen(urllib.request.Request("https://s3-ap-northeast-1.amazonaws.com/data.binance.vision/" + zips[-1], headers={"User-Agent": UA}), timeout=40) as resp:
                raw = resp.read(); st = resp.status
        z = zipfile.ZipFile(io.BytesIO(raw))
        txt = z.read(z.namelist()[0]).decode()
        lines = txt.splitlines()
        r.log("metrics file: status %s bytes %d secs %.2f rows %d head %s first %s last %s" % (st, len(raw), time.time() - t, len(lines), lines[0], lines[1], lines[-1]))
        for pre in ("data/futures/um/monthly/fundingRate/BTCUSDT/", "data/futures/um/monthly/premiumIndexKlines/BTCUSDT/1d/"):
            st, keys, _ = listing(pre)
            zips = [k for k in keys if k.endswith(".zip")]
            if zips:
                with urllib.request.urlopen(urllib.request.Request("https://s3-ap-northeast-1.amazonaws.com/data.binance.vision/" + zips[-1], headers={"User-Agent": UA}), timeout=40) as resp:
                    z = zipfile.ZipFile(io.BytesIO(resp.read()))
                ls = z.read(z.namelist()[0]).decode().splitlines()
                r.log("%s newest %s rows %d: %s | %s" % (pre, zips[-1].rsplit("/", 1)[-1], len(ls), ls[0], ls[-1]))
        r.section("Upbit, FMP, Binance spot, Coinbase")
        for m in ("KRW-BTC", "KRW-ETH"):
            st, j = get("https://api.upbit.com/v1/candles/days?market=%s&count=200&to=2017-11-01T00:00:00Z" % m)
            r.log("%s oldest page: n=%s oldest=%s" % (m, len(j) if isinstance(j, list) else j, j[-1].get("candle_date_time_utc") if isinstance(j, list) and j else None))
            st, j = get("https://api.upbit.com/v1/candles/days?market=%s&count=2" % m)
            r.log("%s now: %s" % (m, json.dumps(j[0])[:260] if isinstance(j, list) and j else j))
        try:
            from managed_secret import managed_secret
            fk = managed_secret(("FMP_KEY", "FMP_API_KEY"), ("/justhodl/fmp/api-key",))
        except Exception:  # noqa: BLE001
            fk = None
        if fk:
            st, j = get("https://financialmodelingprep.com/stable/historical-price-eod/light?symbol=USDKRW&from=2017-01-01&apikey=" + fk)
            r.log("FMP USDKRW: status %s n=%s first=%s last=%s" % (st, len(j) if isinstance(j, list) else 0, j[-1] if isinstance(j, list) and j else str(j)[:150], j[0] if isinstance(j, list) and j else None))
        st, j = get("https://data-api.binance.vision/api/v3/klines?symbol=BTCUSDT&interval=1d&startTime=1502928000000&limit=3")
        r.log("binance spot klines: %s %s" % (st, json.dumps(j)[:200]))
        st, j = get("https://api.exchange.coinbase.com/products/BTC-USD/candles?granularity=86400&start=2017-08-17T00:00:00Z&end=2017-08-20T00:00:00Z")
        r.log("coinbase candles 2017: %s %s" % (st, json.dumps(j)[:200]))
        st, j = get("https://www.okx.com/api/v5/rubik/stat/contracts/open-interest-volume?ccy=BTC&period=1D")
        r.log("okx oi/volume BTC: %s n=%s" % (st, len((j or {}).get("data") or []) if isinstance(j, dict) else j))
        r.ok("probe done")
    if False:
        sys.exit(1)


if __name__ == "__main__":
    main()
