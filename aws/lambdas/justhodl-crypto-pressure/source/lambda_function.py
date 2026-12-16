"""justhodl-crypto-pressure - crypto buy and sell pressure: which coins are bought most, sold most, and where volume flows.

Khalid, 2026-12-16: "i want to add an engine to spot different crypto buying and selling and to measure that pressure ...
Also i want to know which crypto is volume into and flowing out of. Which is bought most which is sold most".

Source (free, no key): Binance's public market-data host (data-api.binance.vision). Its daily bars carry, for every
coin's USDT pair, the dollars traded and the dollars traded by takers who BOUGHT (crossed the spread to buy). The
rest were takers who sold. The exchange stamps the aggressor side on each trade, so buy and sell are counted, not
estimated. Binance is the largest spot exchange; other venues are not in these numbers (said on the page).
Names and market values: CoinMarketCap listings (the key already in the system, about 3 credits a day).

Writes
  data/crypto-pressure.json            every coin: buy / sell / net for 1d 7d 30d 90d 1y, buy share and its rank in the
                                       coin's own history, volume flowing in or out, state; boards; months; years
  data/crypto-pressure/history.json    daily totals since August 2017: Bitcoin, Ether and altcoins (not BTC, ETH,
                                       stablecoins), with rolling 30-day and 365-day buy-minus-sell
  data/crypto-pressure/c/<SYM>.json    a coin's daily rows since its USDT pair opened (the second chart's buy/sell volume)
  crypto-pressure-bank/v1/<SYM>.json.gz  the bank the run tops up (private)
"""
from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import gzip
import json
import os
import time
import urllib.parse
import urllib.request

import cp_build as B

ENGINE = "justhodl-crypto-pressure"
VERSION = "1.0.1"
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
DOC = "data/crypto-pressure.json"
HIST = "data/crypto-pressure/history.json"
COIN = "data/crypto-pressure/c/%s.json"
STATE = "data/crypto-pressure/_state.json"
BANK = "crypto-pressure-bank/v1/"
HOST = "https://data-api.binance.vision"
FIRST_MS = 1500000000000          # 2017-07-14, before Binance opened
N_COINS = 150
N_KEEP = 250                      # a banked coin stays while it ranks inside the top 250 by volume
UA = "JustHodl-CryptoPressure/1.0"
SOURCE = [
    {"name": "Binance spot market data", "url": "https://developers.binance.com/docs/binance-spot-api-docs/rest-api/market-data-endpoints",
     "note": "Daily bars of every coin's USDT pair: dollars traded and dollars bought by takers (the exchange marks the aggressor on each trade). Binance only."},
    {"name": "CoinMarketCap", "url": "https://coinmarketcap.com/", "note": "Coin names, market values and ranks."},
]
METHOD = [
    "Buy volume = dollars traded where the buyer crossed the spread (a market buy). Sell volume = the rest of the day's dollars, where the seller crossed. Binance stamps the side on every trade, so these are counts, not an estimate.",
    "Net = buy minus sell. Buy share = buy / all dollars traded; 50% is balanced. The rank compares the last 7 days' buy share with every 7-day stretch in the coin's own history (100 = the most buying it has ever shown).",
    "Volume flowing in or out = average daily dollars of the last 30 days against the 90 days before them.",
    "State (30 days): buyers in control (net buying, price up), absorption (net buying, price down: supply met the buyers), sellers in control (net selling, price down), rising on thin supply (net selling, price up). Within half a point of 50% is balanced.",
    "Altcoins = every coin in the set except Bitcoin, Ether, stablecoins and wrapped coins. The set is today's 150 most traded USDT pairs (plus any banked coin still in the top 250); coins delisted before today are not in the history, so older years leave some selling or buying out.",
    "Dollars are USDT on Binance's USDT pairs; a coin's other pairs (USDC, FDUSD, BTC, EUR) and other exchanges are not counted.",
]


def s3():
    import boto3
    return boto3.client("s3")


def http_json(url, timeout=30, tries=3, headers=None):
    last = None
    for k in range(tries):
        try:
            h = {"User-Agent": UA, "Accept": "application/json"}
            h.update(headers or {})
            with urllib.request.urlopen(urllib.request.Request(url, headers=h), timeout=timeout) as r:
                return json.loads(r.read())
        except Exception as e:  # noqa: BLE001
            last = e
            code = getattr(e, "code", None)
            if code in (400, 401, 403, 404, 451):
                break
            time.sleep(2.0 * (k + 1) if code != 429 else 20)
    raise last


def get_json(client, key):
    try:
        raw = client.get_object(Bucket=BUCKET, Key=key)["Body"].read()
    except Exception:  # noqa: BLE001
        return None
    if raw[:2] == b"\x1f\x8b":
        raw = gzip.decompress(raw)
    return json.loads(raw)


def put_json(client, key, obj, gz=False, max_age=300):
    body = json.dumps(obj, separators=(",", ":"), allow_nan=False).encode()
    extra = {"ContentType": "application/json", "CacheControl": "max-age=%d" % max_age}
    if gz:
        body = gzip.compress(body, 6)
        extra["ContentEncoding"] = "gzip"
    client.put_object(Bucket=BUCKET, Key=key, Body=body, **extra)


def cmc_key():
    from managed_secret import managed_secret
    return managed_secret(("CMC_KEY", "CMC_API_KEY", "COINMARKETCAP_API_KEY"), ("/justhodl/cmc/api-key",))


def cmc_listing(notes):
    """symbol -> {name, mc, rank, tags} for the 1,000 largest coins (one call, about 5 credits)"""
    key = cmc_key()
    if not key:
        notes["_cmc"] = "no CoinMarketCap key: names are the symbols"
        return {}
    try:
        data = http_json("https://pro-api.coinmarketcap.com/v1/cryptocurrency/listings/latest?limit=1000&convert=USD",
                         headers={"X-CMC_PRO_API_KEY": key})
    except Exception as e:  # noqa: BLE001
        notes["_cmc"] = "CoinMarketCap not read (%s)" % type(e).__name__
        return {}
    out = {}
    for c in (data or {}).get("data") or []:
        s = str(c.get("symbol") or "").upper()
        if not s or s in out:
            continue
        q = ((c.get("quote") or {}).get("USD") or {})
        out[s] = {"name": c.get("name") or s, "mc": q.get("market_cap"), "rank": c.get("cmc_rank"), "tags": c.get("tags") or []}
    return out


def universe(held: list, notes, cmc=None) -> list:
    """today's most traded USDT pairs on Binance spot. Stablecoins and wrapped coins are left out, and when CoinMarketCap
    answered, so is anything it does not list as a coin of its own (tokenized stocks like NVDAB, gold, dollar products)"""
    data = http_json(HOST + "/api/v3/ticker/24hr?type=MINI", timeout=40)
    now_ms = time.time() * 1000
    vols, dropped = [], []
    for t in data if isinstance(data, list) else []:
        sym = str(t.get("symbol") or "")
        if not sym.endswith("USDT"):
            continue
        base = sym[:-4]
        try:
            qv, ct = float(t.get("quoteVolume") or 0), float(t.get("closeTime") or 0)
        except ValueError:
            continue
        if B.excluded(base) or qv <= 0 or now_ms - ct > 3 * 86400000:
            continue
        if cmc and base not in B.MAJORS and not B.crypto_listing(cmc.get(base)):
            dropped.append(base)
            continue
        vols.append((base, qv))
    vols.sort(key=lambda x: -x[1])
    order = [b for b, _ in vols]
    pick = order[:N_COINS]
    keep = set(order[:N_KEEP])
    for b in held or []:
        if b in keep and b not in pick:
            pick.append(b)
    for m in B.MAJORS:
        if m not in pick and m in order:
            pick.insert(0, m)
    notes["_universe"] = "%d USDT pairs traded, %d followed" % (len(order), len(pick))
    if dropped:
        notes["_not_coins"] = "%d pairs left out as not a coin of their own or not on CoinMarketCap's top 1,000" % len(dropped)
    return pick


def klines(base, start_ms):
    rows, t = [], start_ms
    for _ in range(12):
        url = HOST + "/api/v3/klines?symbol=%sUSDT&interval=1d&limit=1000&startTime=%d" % (urllib.parse.quote(base), t)
        data = http_json(url)
        if not isinstance(data, list) or not data:
            break
        for k in data:
            r = B.row_from_kline(k)
            if r:
                rows.append(r)
        if len(data) < 1000:
            break
        t = int(data[-1][0]) + 86400000
    return rows


def refresh(client, base, today):
    held = get_json(client, BANK + base + ".json.gz")
    rows = held.get("rows") if isinstance(held, dict) else []
    try:
        since = B.since_for(rows, today)
        start = FIRST_MS if not since else int(datetime.fromisoformat(since).replace(tzinfo=timezone.utc).timestamp() * 1000)
        new = klines(base, start)
    except Exception as e:  # noqa: BLE001
        return base, rows or [], "kept the bank (%s %s)" % (type(e).__name__, getattr(e, "code", ""))
    merged = B.merge(rows, new)
    if new:
        put_json(client, BANK + base + ".json.gz", {"sym": base, "rows": merged, "at": today}, gz=True)
    return base, merged, "ok"


def compact(rows):
    out = []
    for r in rows:
        c = r[B.CL]
        out.append([r[B.D], float("%.6g" % c), round(r[B.QV]), round(r[B.TBQ]), float("%.6g" % r[B.BV]), float("%.6g" % r[B.TBB]), r[B.N]])
    return out


def run(event=None):
    event = event or {}
    t0 = time.time()
    client = s3()
    now = datetime.now(timezone.utc)
    today = now.date().isoformat()
    notes = {}
    st = get_json(client, STATE) or {}
    cmc = cmc_listing(notes)
    coins = universe(st.get("coins") or [], notes, cmc)
    if event.get("limit"):
        coins = coins[:int(event["limit"])]
    series, errs = {}, {}
    with ThreadPoolExecutor(max_workers=6) as pool:
        for base, rows, note in pool.map(lambda b: refresh(client, b, today), coins):
            rows = B.closed(rows, today)
            if rows:
                series[base] = rows
            if note != "ok":
                errs[base] = note
    if "BTC" not in series:
        raise RuntimeError("no Bitcoin rows: %s" % (errs.get("BTC") or "not served"))
    as_of = series["BTC"][-1][B.D]
    summaries = []
    for base in coins:
        rows = series.get(base)
        if not rows:
            continue
        sm = B.coin_summary(base, rows)
        meta = cmc.get(base) or {}
        sm["name"] = meta.get("name") or base
        sm["mc"] = round(meta["mc"]) if isinstance(meta.get("mc"), (int, float)) else None
        sm["rank"] = meta.get("rank")
        sm["months"] = B.months(rows, 24)
        sm["stale"] = sm["last"] < as_of
        summaries.append(sm)
        yrs = B.years(rows)
        put_json(client, COIN % base, {"engine": ENGINE, "s": base, "name": sm["name"], "as_of": sm["last"],
                                       "cols": ["date", "close", "usd_vol", "usd_buy", "coin_vol", "coin_buy", "trades"],
                                       "rows": compact(rows), "years": yrs, "source": "Binance %sUSDT, daily, UTC" % base}, max_age=1800)
    agg = B.aggregate(series, today)
    cols = {"btc": (1, 2), "eth": (3, 4), "alt": (5, 6)}
    roll = {}
    last = {}
    for g, (cv, cb) in cols.items():
        r30, r365 = dict(B.rolling_net(agg, cv, cb, 30)), dict(B.rolling_net(agg, cv, cb, 365))
        roll[g] = (r30, r365)
        tail = agg[-30:]
        v30, b30 = sum(r[cv] for r in tail), sum(r[cb] for r in tail)
        year_ago = agg[-366][0] if len(agg) > 366 else None
        last[g] = {"net30": r30.get(as_of), "net365": r365.get(as_of), "share30": round(b30 / v30, 5) if v30 else None, "vol30": v30,
                   "net365_year_ago": r365.get(year_ago) if year_ago else None}
    hist_rows = []
    for r in agg:
        d = r[0]
        hist_rows.append(r + [round(roll["btc"][0].get(d)) if d in roll["btc"][0] else None, round(roll["eth"][0].get(d)) if d in roll["eth"][0] else None,
                              round(roll["alt"][0].get(d)) if d in roll["alt"][0] else None,
                              round(roll["btc"][1].get(d)) if d in roll["btc"][1] else None, round(roll["eth"][1].get(d)) if d in roll["eth"][1] else None,
                              round(roll["alt"][1].get(d)) if d in roll["alt"][1] else None])
    agg_years = {}
    for g, (cv, cb) in cols.items():
        pseudo = [[r[0], 1.0, r[cv], r[cb], 0, 0, 0] for r in agg]
        agg_years[g] = [y[:6] + [y[7]] for y in B.years(pseudo)]
    put_json(client, HIST, {"engine": ENGINE, "version": VERSION, "as_of": as_of,
                            "cols": ["date", "btc_vol", "btc_buy", "eth_vol", "eth_buy", "alt_vol", "alt_buy", "alt_coins",
                                     "btc_net30", "eth_net30", "alt_net30", "btc_net365", "eth_net365", "alt_net365"],
                            "rows": hist_rows}, max_age=1800)
    top_by_vol = sorted(summaries, key=lambda c: -((c.get("30d") or {}).get("vol") or 0))
    years_grid = {}
    for sm in top_by_vol[:60]:
        yrs = B.years(series[sm["s"]])
        years_grid[sm["s"]] = [[y[0], y[3], y[4], y[7]] for y in yrs]
    doc = {
        "engine": ENGINE, "version": VERSION, "generated_at": now.isoformat(timespec="seconds"), "as_of": as_of,
        "read": B.read_line(last), "agg": last, "agg_years": agg_years,
        "coins": summaries, "boards": {k: B.boards(summaries, k) for k in ("7d", "30d", "90d")},
        "years": years_grid, "windows": [k for k, _ in B.WINDOWS], "min_vol_30d": B.MIN_VOL_30D,
        "source": SOURCE, "method": METHOD, "notes": dict(notes, **{k: v for k, v in list(errs.items())[:40]}),
        "first_day": agg[0][0] if agg else None,
    }
    put_json(client, DOC, doc, max_age=600)
    put_json(client, STATE, {"coins": [c["s"] for c in summaries], "at": now.isoformat(timespec="seconds"), "as_of": as_of,
                             "errors": errs, "seconds": round(time.time() - t0, 1), "version": VERSION}, max_age=60)
    return {"ok": True, "as_of": as_of, "coins": len(summaries), "errors": len(errs), "seconds": round(time.time() - t0, 1),
            "read": doc["read"], "first_day": doc["first_day"]}


def lambda_handler(event, context):
    out = run(event)
    print(json.dumps(out)[:2000])
    return out
