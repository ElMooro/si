"""justhodl-crypto-venues 1.0.0 - every coin across eleven exchanges: price, volume, open interest, funding and liquidations.

Khalid, 2026-12-22: "i should have all the crypto data in my system that altvsbtc.com have."  Their coin page lists each exchange's
price, 24-hour volume, open interest and yearly funding, liquidations, and futures against spot volume.  Same exchanges, asked directly
(public market data, no key): Binance, Coinbase, OKX, Kraken, Bitstamp, Bitfinex, Bitget, Gate, MEXC, KuCoin, Hyperliquid.
Binance's futures come from its public daily archive (one day old); its live futures feed and Bybit do not serve the United States and
are not asked.  Liquidations are Gate's own daily record, the one exchange that publishes it by day.

  WRITES  data/crypto-venues.json                       every coin's totals and its markets
          data/crypto-venues/history.json               market totals by day, liquidations by day
          data/warm/crypto-venues/series.json.gz        the same for search and charts (provider "cryptovenues")
          crypto-venues-bank/v1/days.json.gz            private: daily totals and liquidations per coin
  Runs once a day, starts nothing, logs no signal.
"""
import gzip
import io
import json
import os
import time
import urllib.error
import urllib.request
import zipfile
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone

import cv_build as B

ENGINE, VERSION = "justhodl-crypto-venues", "1.0.0"
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
LISTING = "data/warm/provider-bank/cmc/listings-latest/latest.json.gz"
DOC, HIST, LIB = "data/crypto-venues.json", "data/crypto-venues/history.json", "data/warm/crypto-venues/series.json.gz"
BANK = "crypto-venues-bank/v1/days.json.gz"
UA = "Mozilla/5.0 (compatible; JustHodl-research/1.0)"
N_BINANCE, N_LIQ, N_LIB = 80, 120, 40
OKX, GATE, MEXC, BITGET = "https://www.okx.com/api/v5/", "https://api.gateio.ws/api/v4/", "https://contract.mexc.com/api/v1/contract/", "https://api.bitget.com/api/v2/"
FEEDS = {
    "binance": "https://data-api.binance.vision/api/v3/ticker/24hr?type=MINI",
    "okx_spot": OKX + "market/tickers?instType=SPOT", "okx_swap": OKX + "market/tickers?instType=SWAP",
    "okx_oi": OKX + "public/open-interest?instType=SWAP", "okx_fund": OKX + "public/funding-rate?instId=ANY",
    "coinbase": "https://api.exchange.coinbase.com/products/stats",
    "kraken": "https://api.kraken.com/0/public/Ticker", "kraken_pairs": "https://api.kraken.com/0/public/AssetPairs",
    "kraken_fut": "https://futures.kraken.com/derivatives/api/v3/tickers",
    "bitstamp": "https://www.bitstamp.net/api/v2/ticker/",
    "bitfinex": "https://api-pub.bitfinex.com/v2/tickers?symbols=ALL", "bitfinex_deriv": "https://api-pub.bitfinex.com/v2/status/deriv?keys=ALL",
    "bitget_spot": BITGET + "spot/market/tickers", "bitget_perp": BITGET + "mix/market/tickers?productType=USDT-FUTURES",
    "bitget_fund": BITGET + "mix/market/current-fund-rate?productType=usdt-futures",
    "gate_spot": GATE + "spot/tickers", "gate_perp": GATE + "futures/usdt/tickers", "gate_contracts": GATE + "futures/usdt/contracts",
    "mexc_spot": "https://api.mexc.com/api/v3/ticker/24hr", "mexc_perp": MEXC + "ticker", "mexc_detail": MEXC + "detail", "mexc_fund": MEXC + "funding_rate",
    "kucoin_spot": "https://api.kucoin.com/api/v1/market/allTickers", "kucoin_perp": "https://api-futures.kucoin.com/api/v1/contracts/active",
    "hyperliquid": "https://api.hyperliquid.xyz/info",
}
_s3 = [None]


def s3():
    if _s3[0] is None:
        import boto3
        _s3[0] = boto3.client("s3", region_name="us-east-1")
    return _s3[0]


def jget(key):
    try:
        raw = s3().get_object(Bucket=BUCKET, Key=key)["Body"].read()
    except Exception:  # noqa: BLE001
        return None
    return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)


def jput(key, obj, age=1800):
    body = json.dumps(obj, separators=(",", ":"), allow_nan=False).encode()
    kw = {"ContentType": "application/json", "CacheControl": "public, max-age=%d" % age}
    if key.endswith(".gz"):
        body, kw = gzip.compress(body, 6), {"ContentType": "application/gzip", "CacheControl": "no-cache"}
    s3().put_object(Bucket=BUCKET, Key=key, Body=body, **kw)
    return len(body)


def raw(url, data=None, timeout=30, tries=2):
    last = "no answer"
    for k in range(tries):
        try:
            h = {"User-Agent": UA, "Accept": "*/*"}
            if data:
                h["Content-Type"] = "application/json"
            with urllib.request.urlopen(urllib.request.Request(url, headers=h, data=data), timeout=timeout) as r:
                b = r.read()
                return gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b
        except urllib.error.HTTPError as e:
            last = "HTTP %s" % e.code
            if e.code not in (429, 500, 502, 503, 504):
                break
        except Exception as e:  # noqa: BLE001
            last = type(e).__name__
        time.sleep(2 * (k + 1))
    raise RuntimeError(last)


def feeds():
    def one(k):
        try:
            return k, json.loads(raw(FEEDS[k], b'{"type":"metaAndAssetCtxs"}' if k == "hyperliquid" else None)), None
        except Exception as e:  # noqa: BLE001
            return k, None, str(e)[:80]
    with ThreadPoolExecutor(12) as ex:
        got = list(ex.map(one, FEEDS))
    return {k: v for k, v, _ in got}, {k: e for k, _, e in got if e}


def archive_day(symbols, errors):
    """Binance's public files for the newest day it has posted (asks one or two days back)."""
    base = "https://data.binance.vision/data/futures/um/daily/"
    today = datetime.now(timezone.utc).date()

    def text(url):
        try:
            z = zipfile.ZipFile(io.BytesIO(raw(url, tries=1)))
            return z.read(z.namelist()[0]).decode("utf-8", "replace")
        except Exception:  # noqa: BLE001
            return None
    for back in (1, 2):
        d = (today - timedelta(days=back)).isoformat()
        if text(base + "klines/BTCUSDT/1d/BTCUSDT-1d-%s.zip" % d):
            break
    else:
        errors["binance_archive"] = "no file for the last two days"
        return [], None

    def one(s):
        return B.binance_archive(s, text(base + "metrics/%s/%s-metrics-%s.zip" % (s, s, d)), text(base + "klines/%s/1d/%s-1d-%s.zip" % (s, s, d)))
    with ThreadPoolExecutor(12) as ex:
        rows = [r for r in ex.map(one, symbols) if r]
    return rows, d


def parse(g, errors):
    out = []
    for name, fn in (("Binance", lambda: B.rows_binance_spot(g["binance"])), ("OKX", lambda: B.rows_okx(g["okx_spot"], g["okx_swap"], g["okx_oi"], g["okx_fund"])),
                     ("Coinbase", lambda: B.rows_coinbase(g["coinbase"])), ("Kraken", lambda: B.rows_kraken(g["kraken"], g["kraken_pairs"])),
                     ("Kraken futures", lambda: B.rows_kraken_futures(g["kraken_fut"])), ("Bitstamp", lambda: B.rows_bitstamp(g["bitstamp"])),
                     ("Bitfinex", lambda: B.rows_bitfinex(g["bitfinex"], g["bitfinex_deriv"])), ("Bitget", lambda: B.rows_bitget(g["bitget_spot"], g["bitget_perp"], g["bitget_fund"])),
                     ("Gate", lambda: B.rows_gate(g["gate_spot"], g["gate_perp"], g["gate_contracts"])),
                     ("MEXC", lambda: B.rows_mexc(g["mexc_spot"], g["mexc_perp"], g["mexc_detail"], g["mexc_fund"])),
                     ("KuCoin", lambda: B.rows_kucoin(g["kucoin_spot"], g["kucoin_perp"])), ("Hyperliquid", lambda: B.rows_hyperliquid(g["hyperliquid"]))):
        try:
            out += list(fn())
        except Exception as e:  # noqa: BLE001
            errors[name] = "not read: %s" % str(e)[:80]
    return out


def sig(x, n=5):
    return None if x is None or x != x else float(("%." + str(n) + "g") % x)


def run(event=None):
    event = event or {}
    t0, errors = time.time(), {}
    now = datetime.now(timezone.utc)
    today = now.strftime("%Y-%m-%d")
    lst = jget(LISTING) or {}
    listing = [(str(c["id"]), c["symbol"], ((c.get("quote") or {}).get("USD") or {}).get("price"), c.get("name"), c.get("cmc_rank"),
                ((c.get("quote") or {}).get("USD") or {}).get("volume_24h")) for c in lst.get("data") or []]
    if len(listing) < 500:
        raise RuntimeError("CoinMarketCap listing missing")
    g, errors = feeds()
    rows = parse(g, errors)
    top = [x[1] for x in listing[:400]]
    gate = {t["contract"] for t in g.get("gate_perp") or []}
    want, seen = [], set()
    for s in top:                                                   # Binance lists small-priced coins by the thousand
        if s.isascii() and s.isalnum() and s not in seen and (s + "_USDT") in gate:
            seen.add(s)
            want.append(("1000" + s if s in ("SHIB", "PEPE", "FLOKI", "BONK", "SATS", "LUNC", "XEC", "RATS", "CAT", "WHY", "CHEEMS") else s) + "USDT")
    bin_rows, bin_day = archive_day(want[:N_BINANCE], errors)
    per, lost = B.coins(rows + bin_rows, [(x[0], x[1], x[2], x[5]) for x in listing])
    info = {x[0]: (x[1], x[3], x[4]) for x in listing}
    # liquidations: Gate's daily record per contract, largest contracts first, kept and topped up
    bank = jget(BANK) or {"liq": {}, "tot": {}, "coin": {}}
    size = {}
    for v, t, b, q, p, vol, oi, _, _ in rows:
        if v == "Gate" and t == "perp" and p and oi:
            size[b] = (oi * p, p)
    by = {}
    for a, s, p, *_ in listing:
        by.setdefault(str(s).upper(), []).append((a, p))
    jobs = []
    for b, (_, p) in sorted(size.items(), key=lambda kv: -kv[1][0]):
        hit = B.identify(b, p, by)
        if hit and len(jobs) < N_LIQ:
            jobs.append((b, hit[0]))

    def liq(job):
        b, cid = job
        have = bank["liq"].get(cid) or {}
        out = {}
        for frm in ([None] if len(have) > 60 else [int(time.time()) - 178 * 86400, None]):
            try:
                out.update(B.liq_rows(json.loads(raw(GATE + "futures/usdt/contract_stats?contract=%s_USDT&interval=1d&limit=100%s" % (b, "&from=%d" % frm if frm else "")))))
            except Exception as e:  # noqa: BLE001
                errors.setdefault("gate_liq", "%s: %s" % (b, str(e)[:60]))
        return cid, out
    with ThreadPoolExecutor(6) as ex:
        for cid, d in ex.map(liq, jobs):
            if d:
                bank["liq"].setdefault(cid, {}).update(d)
    done = [d for d in sorted((bank["liq"].get("1") or {})) if d < today]
    last_day = done[-1] if done else None
    good = sum(1 for v in {r[0] for r in rows})
    tot = {"spot": sum(c["spot"] for c in per.values()), "perp": sum(c["perp"] for c in per.values()), "oi": sum(c["oi"] or 0 for c in per.values()), "venues": good}
    w = [(c["oi"], c["fund"]) for c in per.values() if c["oi"] and c["fund"] is not None]
    tot["fund"] = sum(a * b for a, b in w) / sum(a for a, _ in w) if w else None
    if good >= 9:                                                   # a day with exchanges missing would read as a fall in volume
        bank["tot"][today] = [sig(tot["spot"]), sig(tot["perp"]), sig(tot["oi"]), sig(tot["fund"]), good]
        for cid in [c for c, _ in sorted(per.items(), key=lambda kv: -(kv[1]["oi"] or 0))[:150]]:
            c = per[cid]
            bank["coin"].setdefault(cid, {})[today] = [sig(c["spot"]), sig(c["perp"]), sig(c["oi"]), sig(c["fund"])]
    out = []
    for cid, c in per.items():
        s, name, rank = info[cid]
        L = bank["liq"].get(cid) or {}
        d1 = L.get(last_day) if last_day else None
        wk = [L[d] for d in done[-7:] if d in L]
        out.append({"id": cid, "s": s, "n": name, "r": rank, "spot": sig(c["spot"]), "perp": sig(c["perp"]), "oi": sig(c["oi"]), "fund": sig(c["fund"], 4),
                    "x": sig(c["perp"] / c["spot"], 3) if c["spot"] else None, "nv": c["n"], "gap": sig(c["gap"], 3),
                    "liq": [sig(d1[0], 4), sig(d1[1], 4)] if d1 else None, "liq7": [sig(sum(x[0] for x in wk), 4), sig(sum(x[1] for x in wk), 4)] if wk else None,
                    "ls": sig(d1[3], 3) if d1 else None, "top": sig(d1[4], 3) if d1 else None,
                    "m": [[m[0], m[1], m[2], sig(m[3], 6), sig(m[4], 4), sig(m[5], 4), sig(m[6], 4)] for m in c["m"][:28]]})
    lead = {"1": 0, "1027": 1}
    out.sort(key=lambda r: (lead.get(r["id"], 2), r["r"] or 1e9))
    # history
    days = sorted({d for L in bank["liq"].values() for d in L if d < today})
    liq_tot = [[d, sum(L[d][0] for L in bank["liq"].values() if d in L), sum(L[d][1] for L in bank["liq"].values() if d in L),
                sum(L[d][2] or 0 for L in bank["liq"].values() if d in L), sum(1 for L in bank["liq"].values() if d in L)] for d in days]
    liq_tot = [r for r in liq_tot if r[4] >= 20]
    gen = now.isoformat(timespec="seconds")
    ser = []

    def add(sid, name, unit, cat, cn, obs):
        if len(obs) >= 2:
            ser.append({"id": sid, "name": name, "unit": unit, "freq": "D", "cat": cat, "cat_name": cn, "obs": obs})
    for i, (k, nm) in enumerate((("liq.long", "Long positions liquidated on Gate, all coins, a day"), ("liq.short", "Short positions liquidated on Gate, all coins, a day"),
                                 ("gate.oi", "Open interest on Gate, all coins"))):
        add(k, nm, "$", "liquidations", "Liquidations", [[r[0], sig(r[i + 1])] for r in liq_tot])
    for i, (k, nm, u) in enumerate((("spot", "Spot volume across exchanges, 24 hours", "$"), ("perp", "Futures volume across exchanges, 24 hours", "$"),
                                    ("oi", "Futures open interest across exchanges", "$"), ("fund", "Funding rate across exchanges, a year", "%"))):
        add("all." + k, nm, u, "venues", "All exchanges", [[d, v[i]] for d, v in sorted(bank["tot"].items()) if v[i] is not None])
    for r in [x for x in out if x["id"] in bank["liq"]][:N_LIB]:
        L, s = bank["liq"][r["id"]], r["s"].lower()
        for i, (k, nm, u) in enumerate((("long", "long positions liquidated on Gate, a day", "$"), ("short", "short positions liquidated on Gate, a day", "$"),
                                        ("oi", "open interest on Gate", "$"), ("ls", "accounts long against short on Gate", "ratio"), ("top", "top traders long against short on Gate", "ratio"))):
            add("liq.%s.%s" % (k, s) if i < 2 else "gate.%s.%s" % (k, s), "%s: %s" % (r["n"], nm), u, "liquidations", "Liquidations", [[d, sig(L[d][i])] for d in sorted(L) if d < today and L[d][i] is not None])
    markets = {}
    for c in per.values():
        for m in c["m"]:
            x = markets.setdefault(m[0], {"spot": [0, 0], "perp": [0, 0], "oi": 0})
            x[m[1]][0] += 1
            x[m[1]][1] += m[4]
            x["oi"] += m[5] or 0
    venues = [{"v": v, "spot_markets": markets[v]["spot"][0], "spot": sig(markets[v]["spot"][1]), "perp_markets": markets[v]["perp"][0], "perp": sig(markets[v]["perp"][1]),
               "oi": sig(markets[v]["oi"]), "left_out": lost.get(v, 0)} for v in B.VENUES if v in markets]
    doc = {"engine": ENGINE, "version": VERSION, "generated_at": gen, "as_of": today, "liq_day": last_day, "binance_futures_day": bin_day,
           "totals": {k: sig(v) for k, v in tot.items()}, "venues": venues, "coins": out, "errors": errors, "seconds": round(time.time() - t0, 1),
           "notes": ["Volumes are what each exchange reports; some exchanges are known to report inflated volume, so compare a coin with itself.",
                     "Binance futures: its public archive for %s, open interest and volume, no funding. Binance's live futures feed and Bybit do not serve US connections and are left out." % bin_day,
                     "Liquidations: Gate's own daily record, one exchange, %d contracts." % len(jobs),
                     "A market counts only when its price agrees with CoinMarketCap's for a coin of that symbol."]}
    hist = {"generated_at": gen, "liq": [[r[0], sig(r[1]), sig(r[2]), sig(r[3])] for r in liq_tot], "tot": [[d] + v for d, v in sorted(bank["tot"].items())]}
    lib = {"provider": "cryptovenues", "source": "Exchanges' public market data: " + ", ".join(B.VENUES), "link": "https://justhodl.ai/alts-vs-btc.html", "generated_at": gen, "series": ser}
    if event.get("dry"):
        return {DOC: doc, HIST: hist, LIB: lib}
    sizes = {k: jput(k, v) for k, v in ((BANK, bank), (DOC, doc), (HIST, hist), (LIB, lib))}
    return {"ok": True, "coins": len(out), "totals": doc["totals"], "errors": errors, "seconds": round(time.time() - t0, 1), "sizes": sizes}


def lambda_handler(event=None, context=None):
    return run(event)
