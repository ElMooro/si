"""justhodl-crypto-positioning 1.0.0 - how crowded crypto leverage is, with history (Khalid, 2026-12-17: "give me best
crypto plan to improve crypto data in my system exponentially").

The system had live leverage reads (Hyperliquid open interest and funding, Deribit basis) but almost no history, so it could
not say whether today's leverage is high for the coin. This engine banks Binance's public futures archive (data.binance.vision,
free, every day since September 2020): open interest, top traders' and all accounts' long/short ratios, taker ratio, perpetual
premium and realized funding; and two spot demand gauges since 2017: the Korea premium (Upbit) and the Coinbase premium
(Coinbase BTC-USD vs Binance BTC-USDT). Coin prices and market values come from the Coin Metrics bank already in the system.

Writes data/crypto-positioning.json (BTC first), data/crypto-positioning/<SYM>.json (full daily history) and its bank under
data/warm/crypto-positioning/. Event {"symbols": ["BTC"]} limits a run; the daily run only fetches new days.
"""
try:  # FRED first, the publisher's own number when FRED is missing or late (aws/shared/direct_stand_in)
    import direct_stand_in  # noqa: F401
except Exception:  # noqa: BLE001 - it never blocks the engine
    pass
import gzip
import io
import json
import os
import re
import time
import urllib.error
import urllib.request
import zipfile
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone

import boto3

import cpos_build as B
import fmp_guard; fmp_guard.install()                   # every FMP request of this engine: one refusal is enough, the last good documents stay (aws/shared/fmp_guard.py)

VERSION = "1.0.1"
s3 = boto3.client("s3", region_name="us-east-1")
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
BUDGET = float(os.environ.get("CPOS_BUDGET_S", "780"))
OUT, PER, BANK = "data/crypto-positioning.json", "data/crypto-positioning/%s.json", "data/warm/crypto-positioning/%s.json.gz"
LIST = "https://s3-ap-northeast-1.amazonaws.com/data.binance.vision"
FILES = ("https://data.binance.vision/", "https://s3-ap-northeast-1.amazonaws.com/data.binance.vision/")
UA = "Mozilla/5.0 (compatible; JustHodl-positioning/1.0)"
# coin, Coin Metrics asset, Binance futures symbol, Upbit market, Coinbase product (premium only for the two majors)
COINS = [("BTC", "btc", "BTCUSDT", "KRW-BTC", "BTC-USD"), ("ETH", "eth", "ETHUSDT", "KRW-ETH", "ETH-USD"),
         ("SOL", "sol", "SOLUSDT", "KRW-SOL", None), ("XRP", "xrp", "XRPUSDT", "KRW-XRP", None),
         ("DOGE", "doge", "DOGEUSDT", "KRW-DOGE", None)]
CREDIT = ("Futures positioning: Binance public data archive (data.binance.vision). Korea premium: Upbit. Coinbase premium: Coinbase "
          "Exchange vs Binance spot. Prices and market values: Coin Metrics community data (CC BY-NC 4.0).")


def http(url, timeout=30, raw=False):
    req = urllib.request.Request(url, headers={"User-Agent": UA, "Accept": "*/*"})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        b = r.read()
    return b if raw else json.loads(b)


def listing(prefix, after=None):
    """Every key under a Binance archive prefix (S3 listing, 1,000 a page), optionally after a key."""
    keys, marker = [], after
    for _ in range(20):
        q = LIST + "?prefix=" + prefix + "&max-keys=1000" + ("&marker=" + marker if marker else "")
        page = http(q, raw=True).decode("utf-8", "replace")
        got = re.findall(r"<Key>([^<]+)</Key>", page)
        keys += [k for k in got if k.endswith(".zip")]
        if "<IsTruncated>true</IsTruncated>" not in page or not got:
            break
        marker = got[-1]
    return keys


def zip_text(key):
    for base in FILES:
        try:
            z = zipfile.ZipFile(io.BytesIO(http(base + key, timeout=40, raw=True)))
            return z.read(z.namelist()[0]).decode("utf-8", "replace")
        except urllib.error.HTTPError as e:
            if e.code == 404:
                return None
        except Exception:  # noqa: BLE001 - try the other host
            continue
    return None


def key_day(k):
    m = re.search(r"(\d{4}-\d{2}-\d{2})\.zip$", k)
    return m.group(1) if m else None


def key_month(k):
    m = re.search(r"(\d{4}-\d{2})\.zip$", k)
    return m.group(1) if m else None


def s3_json(key, gz=False):
    try:
        b = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
        return json.loads(gzip.decompress(b) if gz else b)
    except Exception:  # noqa: BLE001
        return None


def put(key, obj, gz=False, cache=3600):
    body = json.dumps(obj, separators=(",", ":"), default=str).encode()
    kw = {"ContentType": "application/json", "CacheControl": "public, max-age=%d" % cache}
    if gz:
        body = gzip.compress(body)
        kw["ContentEncoding"] = "gzip"
    s3.put_object(Bucket=BUCKET, Key=key, Body=body, **kw)


def pool_map(fn, items, deadline, workers=16):
    out = {}
    items = list(items)
    with ThreadPoolExecutor(max_workers=workers) as ex:
        for i in range(0, len(items), workers * 4):
            if time.time() > deadline:
                break
            chunk = items[i:i + workers * 4]
            for it, res in zip(chunk, ex.map(fn, chunk)):
                out[it] = res
    return out


def bank_futures(sym, bank, deadline, log):
    """New daily metrics, monthly funding and daily/monthly premium index files since the bank's last day."""
    met = bank.setdefault("metrics", {})
    last = max(met) if met else None
    after = "data/futures/um/daily/metrics/%s/%s-metrics-%s.zip" % (sym, sym, last) if last else None
    keys = [k for k in listing("data/futures/um/daily/metrics/%s/" % sym, after) if key_day(k)]
    got = pool_map(zip_text, keys, deadline)
    n = 0
    for k, txt in got.items():
        row = B.metrics_day(txt) if txt else None
        if row:
            met[key_day(k)] = {a: round(b, 6) for a, b in row.items()}
            n += 1
    log.append("%s metrics +%d days (%d listed)" % (sym, n, len(keys)))
    fund = bank.setdefault("funding", {})
    fmon = bank.setdefault("funding_months", [])
    mkeys = [k for k in listing("data/futures/um/monthly/fundingRate/%s/" % sym) if key_month(k)]
    want = [k for k in mkeys if key_month(k) not in fmon or k == mkeys[-1]]
    for k, txt in pool_map(zip_text, want, deadline, 8).items():
        if txt:
            fund.update({d: round(v, 8) for d, v in B.funding_days(txt).items()})
            if key_month(k) not in fmon:
                fmon.append(key_month(k))
    prem = bank.setdefault("premium", {})
    pmon = bank.setdefault("premium_months", [])
    pk = [k for k in listing("data/futures/um/monthly/premiumIndexKlines/%s/1d/" % sym) if key_month(k)]
    want = [k for k in pk if key_month(k) not in pmon]
    for k, txt in pool_map(zip_text, want, deadline, 8).items():
        if txt:
            prem.update(B.kline_close(txt))
            pmon.append(key_month(k))
    start = (datetime.now(timezone.utc).date().replace(day=1) - timedelta(days=40)).isoformat()
    dk = [k for k in listing("data/futures/um/daily/premiumIndexKlines/%s/1d/" % sym,
                             "data/futures/um/daily/premiumIndexKlines/%s/1d/%s-1d-%s.zip" % (sym, sym, start)) if key_day(k)]
    dk = [k for k in dk if key_day(k) not in prem]
    for k, txt in pool_map(zip_text, dk, deadline, 8).items():
        if txt:
            prem.update(B.kline_close(txt))
    log.append("%s funding %d days, premium %d days" % (sym, len(fund), len(prem)))


def upbit_days(market, bank, deadline):
    """Upbit KRW daily closes, paged backwards 200 at a time until the market's first day (once), then the newest 200."""
    have = bank.setdefault("upbit", {})
    to = None
    for _ in range(40):
        if time.time() > deadline:
            break
        url = "https://api.upbit.com/v1/candles/days?market=%s&count=200" % market + ("&to=%s" % to if to else "")
        try:
            rows = http(url)
        except Exception:  # noqa: BLE001
            break
        if not isinstance(rows, list) or not rows:
            bank["upbit_done"] = True
            break
        new = 0
        for r in rows:
            d = (r.get("candle_date_time_utc") or "")[:10]
            if d and r.get("trade_price") is not None:
                new += d not in have
                have[d] = float(r["trade_price"])
        oldest = min((r.get("candle_date_time_utc") or "9")[:19] for r in rows)
        if bank.get("upbit_done") and new < 200:
            break
        if len(rows) < 200:
            bank["upbit_done"] = True
            break
        to = oldest + "Z"
        time.sleep(0.12)


def coinbase_days(product, bank, deadline):
    have = bank.setdefault("coinbase", {})
    start = datetime.fromisoformat(max(have)).date() - timedelta(days=3) if have else datetime(2017, 8, 17).date()
    end = datetime.now(timezone.utc).date()
    while start < end and time.time() < deadline:
        stop = min(end, start + timedelta(days=299))
        try:
            rows = http("https://api.exchange.coinbase.com/products/%s/candles?granularity=86400&start=%sT00:00:00Z&end=%sT00:00:00Z"
                        % (product, start, stop))
        except Exception:  # noqa: BLE001
            break
        for r in rows if isinstance(rows, list) else []:
            have[datetime.fromtimestamp(r[0], timezone.utc).date().isoformat()] = float(r[4])
        start = stop
        time.sleep(0.35)


def binance_spot(sym, bank, deadline):
    have = bank.setdefault("spot", {})
    start = int(datetime.fromisoformat(max(have)).replace(tzinfo=timezone.utc).timestamp() * 1000) if have else 1502928000000
    for _ in range(10):
        if time.time() > deadline:
            break
        try:
            rows = http("https://data-api.binance.vision/api/v3/klines?symbol=%s&interval=1d&startTime=%d&limit=1000" % (sym, start))
        except Exception:  # noqa: BLE001
            break
        if not rows:
            break
        for r in rows:
            have[datetime.fromtimestamp(r[0] / 1000, timezone.utc).date().isoformat()] = float(r[4])
        if len(rows) < 1000:
            break
        start = rows[-1][0] + 86400000


def usdkrw():
    try:
        from managed_secret import managed_secret
        key = managed_secret(("FMP_KEY", "FMP_API_KEY"), ("/justhodl/fmp/api-key",))
        rows = http("https://financialmodelingprep.com/stable/historical-price-eod/light?symbol=USDKRW&from=2017-01-01&apikey=" + key, timeout=40)
        out = {r["date"][:10]: float(r["price"]) for r in rows if r.get("price")}
        if len(out) > 1000:
            return out, "FMP USDKRW"
    except Exception:  # noqa: BLE001
        pass
    txt = http("https://fred.stlouisfed.org/graph/fredgraph.csv?id=DEXKOUS", timeout=40, raw=True).decode()
    out = {}
    for line in txt.splitlines()[1:]:
        p = line.split(",")
        if len(p) == 2 and p[1] not in (".", "") and p[0] >= "2017":
            out[p[0]] = float(p[1])
    return out, "FRED DEXKOUS"


def cm_series(asset):
    d = s3_json("data/warm/coinmetrics/a/%s.json.gz" % asset, gz=True) or {}
    m = d.get("m") or {}
    return ({r[0]: r[1] for r in m.get("PriceUSD") or [] if r[1]}, {r[0]: r[1] for r in m.get("CapMrktCurUSD") or [] if r[1]})


def lambda_handler(event, context):
    t0 = time.time()
    deadline = t0 + BUDGET
    event = event or {}
    only = set(event.get("symbols") or [])
    now = datetime.now(timezone.utc)
    log, coins, fx_src = [], [], None
    try:
        fx, fx_src = usdkrw()
    except Exception as e:  # noqa: BLE001
        fx = {}
        log.append("usdkrw: %s" % str(e)[:80])
    prev = s3_json(OUT) or {}
    prev_by = {c.get("coin"): c for c in prev.get("coins") or []}
    for coin, asset, sym, upbit, cb in COINS:
        if only and coin not in only:
            if coin in prev_by:
                coins.append(prev_by[coin])
            continue
        bank = s3_json(BANK % coin, gz=True) or {}
        try:
            bank_futures(sym, bank, deadline - 60, log)
            upbit_days(upbit, bank, deadline - 40)
            if cb:
                coinbase_days(cb, bank, deadline - 30)
                binance_spot(coin + "USDT", bank, deadline - 30)
        except Exception as e:  # noqa: BLE001
            log.append("%s fetch: %s" % (coin, str(e)[:100]))
        bank["at"] = now.isoformat(timespec="seconds")
        put(BANK % coin, bank, gz=True, cache=600)
        px, mcap = cm_series(asset)
        kimchi = B.premium(bank.get("upbit") or {}, px, fx) if fx else None
        cbp = B.premium(bank.get("coinbase") or {}, bank.get("spot") or {}) if cb else None
        block = B.build_coin(coin, px, mcap, bank.get("metrics") or {}, bank.get("premium") or {}, bank.get("funding") or {}, kimchi, cbp)
        hist = {k: block.pop(k) for k in ("history",) if k in block}
        for k in ("korea_premium", "coinbase_premium"):
            if block.get(k):
                hist[k] = block[k].pop("history")
        put(PER % coin, {"generated_at": now.strftime("%Y-%m-%dT%H:%M:%SZ"), "coin": coin, "credit": CREDIT, **hist})
        block["history_file"] = PER % coin
        coins.append(block)
        log.append("%s built from %s, %d metric days" % (coin, block.get("first_date"), len(bank.get("metrics") or {})))
    order = [c[0] for c in COINS]
    coins.sort(key=lambda c: order.index(c["coin"]) if c.get("coin") in order else 99)
    b = next((c for c in coins if c.get("coin") == "BTC"), {}).get("latest") or {}
    kp = (next((c for c in coins if c.get("coin") == "BTC"), {}).get("korea_premium") or {})
    out = {"generated_at": now.strftime("%Y-%m-%dT%H:%M:%SZ"), "version": VERSION, "credit": CREDIT, "coins": coins,
           "interpretation": ("BTC leverage %s (crowding %s/100): open interest %s of market value (%sth pct of its record), "
                              "top traders long/short %s, funding %s%% a year; Korea premium %s%%."
                              % (b.get("crowding_label"), b.get("crowding"), "%s%%" % b.get("oi_to_mcap_pct"), b.get("oi_to_mcap_pctile"),
                                 b.get("top_ls_pos"), b.get("funding_7d_ann_pct"), kp.get("pct"))) if b else None,
           "fx_source": fx_src, "log": log, "duration_s": round(time.time() - t0, 1),
           "method": ("Crowding = average of point-in-time percentiles (only days already seen) of open interest / market value, "
                      "top traders' long/short position ratio, 7-day perpetual premium and 7-day realized funding; >=75 crowded long, "
                      "<=25 washed out. Forward 30-day test uses Coin Metrics closes.")}
    put(OUT, out)
    return {"statusCode": 200, "body": json.dumps({"coins": [c.get("coin") for c in coins], "log": log[-12:], "s": out["duration_s"]})}
