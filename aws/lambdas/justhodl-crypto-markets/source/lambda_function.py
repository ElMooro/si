"""justhodl-crypto-markets - the second set of the crypto desk: options, funds and treasury companies, funding across exchanges, Ether and its
layer 2s, mood and betting odds, yields and hacks; every reading that is said to tell what comes next is tested early and late.

Khalid, 2026-12-31 21:14 UTC: "The next big gap i think my system need coverage on is crypto tool. My system barely have any crypto tool".
Once a day, free public addresses without a key, and documents the system already writes.

  data/crypto-options-desk.json   Deribit's book: expected moves, insurance, open bets by expiry and strike, dear or cheap since 2021
  data/crypto-funds.json          US Bitcoin and Ether funds day by day (Farside), companies that hold coins, futures positions
  data/crypto-funding-map.json    yearly cost of staying long, coin by exchange, history since 2020
  data/ether-desk.json            supply, staking and its queues, use, exchanges, layer 2s, Ether against Bitcoin
  data/crypto-mood.json           fear and greed since 2018, Wikipedia readers since 2015, what bettors pay
  data/crypto-yields.json         what dollars and coins earn when lent or staked, against Treasury bills; hacks since 2011
"""
from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import gzip
import json
import os
import time

import cm_build as B
import cm_dump as P
import cm_options as O
import crypto_bank as K
import crypto_study as S

ENGINE, VERSION = "justhodl-crypto-markets", "1.0.0"
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
CM, KS = "data/warm/coinmetrics/a/%s.json.gz", "https://api.elections.kalshi.com/trade-api/v2/markets?series_ticker=%s&limit=100"
BEACON = "https://ethereum-beacon-api.publicnode.com/eth/v1/beacon/states/head/"
DER = "https://www.deribit.com/api/v2/public/get_book_summary_by_currency?currency=%s&kind=option"
PM = "https://gamma-api.polymarket.com/events?limit=100&tag_slug=%s&closed=false&order=volume&ascending=false"
DOCS = {"flows": "data/crypto-etf-flows/funds.json", "flowsum": "data/crypto-etf-flows.json", "gaps": "data/crypto-etf-arb.json", "treas": "data/crypto-treasuries.json", "cot": "data/crypto-cot.json", "venues": "data/crypto-venues.json", "venser": "data/warm/crypto-venues/series.json.gz",
        "gex": "data/crypto-gex.json", "skews": "data/crypto-options-history.json", "deribit": "data/warm/deribit/series.json.gz", "btc": CM % "btc", "eth": CM % "eth", "bills": "asset-returns-bank/BIL.json.gz"}
WEB = {"obtc": DER % "BTC", "oeth": DER % "ETH", "supply": "https://ultrasound.money/api/v2/fees/supply-over-time", "queue": "https://raw.githubusercontent.com/etheralpha/validatorqueue-com/main/historical_data.json", "l2": "https://api.growthepie.com/v1/fundamentals.json", "l2names": "https://api.growthepie.com/v1/master.json",
       "stake": "https://ultrasound.money/api/v2/fees/effective-balance-sum", "reward": "https://ultrasound.money/api/v2/fees/validator-rewards", "enter": BEACON + "pending_deposits",
       "fng": "https://api.alternative.me/fng/?limit=0", "pmc": PM % "crypto", "pmb": PM % "bitcoin", "kmax": KS % "KXBTCMAXY", "kmin": KS % "KXBTCMINY", "pools": "https://yields.llama.fi/pools", "hacks": "https://api.llama.fi/hacks"}
CREDIT = {"options": "Options: Deribit public market data. Prices: Coin Metrics community data.", "funds": "Fund flows: Farside Investors (farside.co.uk). Companies: CoinGecko public treasury list, as companies report. Futures: CFTC.",
          "funding": "Funding and open bets: eleven exchanges' public pages. History: Binance public data, Hyperliquid.", "ether": "Coin Metrics community data (CC BY-NC 4.0). Supply: ultrasound.money. Staking: validatorqueue.com. Layer 2s: growthepie.com (CC BY-NC 4.0).",
          "dump": "Prices, holders' cost, transfers and mining power: Coin Metrics community data (CC BY-NC 4.0). Options: Deribit.",
          "mood": "Fear and greed: alternative.me. Readers: Wikimedia. Odds: Polymarket, Kalshi.", "yields": "Yields and hacks: DefiLlama. Treasury bills: the BIL fund with dividends."}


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
    import urllib.request
    err = None
    for _ in range(3):
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": K.UA, "Accept": "application/json, text/plain, */*"}), timeout=70) as r:
                return json.loads(r.read())
        except Exception as e:  # noqa: BLE001
            err = e
            if getattr(e, "code", 0) == 406:   # Polymarket refuses some ways of asking from the cloud: ask once more, plainly
                try:
                    with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": "research-client/1.0"}), timeout=70) as r:
                        return json.loads(r.read())
                except Exception as e2:  # noqa: BLE001
                    raise e2
    raise err


def hyper(coin, since, notes):
    """hourly funding of Hyperliquid by day, as an 8-hour average, from a day on: {day: rate}"""
    import urllib.request
    t = int(datetime.fromisoformat(since + "T00:00:00+00:00").timestamp() * 1000)
    day = {}
    try:
        for _ in range(8):
            rq = urllib.request.Request("https://api.hyperliquid.xyz/info", data=json.dumps({"type": "fundingHistory", "coin": coin, "startTime": t}).encode(), headers={"Content-Type": "application/json", "User-Agent": "Mozilla/5.0"})
            with urllib.request.urlopen(rq, timeout=30) as z:
                rows = json.loads(z.read())
            for r in rows:
                d = datetime.fromtimestamp(r["time"] / 1000, timezone.utc).date().isoformat()
                day.setdefault(d, []).append(float(r["fundingRate"]))
            if len(rows) < 400:
                break
            t = rows[-1]["time"] + 1
    except Exception as e:  # noqa: BLE001
        notes.append("%s funding of the last weeks missing (%s)" % (coin, type(e).__name__))
    return {d: 8 * sum(v) / len(v) for d, v in day.items() if len(v) >= 20}


def day_trades(coin, now, notes, pages=14):
    """Deribit's option trades of the last 24 hours, newest first, a thousand at a time"""
    end = int(now.timestamp() * 1000)
    start, out = end - 86400000, []
    try:
        for _ in range(pages):
            r = ask("https://www.deribit.com/api/v2/public/get_last_trades_by_currency_and_time?currency=%s&kind=option&start_timestamp=%d&end_timestamp=%d&count=1000&sorting=desc" % (coin, start, end))["result"]
            t = r.get("trades") or []
            out += t
            if not r.get("has_more") or not t:
                break
            end = t[-1]["timestamp"] - 1
            time.sleep(.2)
    except Exception as e:  # noqa: BLE001
        notes.append("%s option trades: %d read, then %s" % (coin, len(out), str(e)[:60]))
    return out


def staking(D, supply_now, day, notes):
    """what the chain itself says today: Ether staked, waiting to get in and on its way out"""
    try:
        eth = D["stake"]["sum"] / 1e9
        x = {"date": day, "own": 1, "staked_percent": round(100 * eth / supply_now, 2)}
    except (TypeError, KeyError, ZeroDivisionError):
        return None
    r = D.get("reward") or {}
    if (r.get("issuance") or {}).get("apr"):
        x["apr"] = round(100 * sum((r.get(k) or {}).get("apr") or 0 for k in ("issuance", "mev", "tips")), 2)
    if (D.get("enter") or {}).get("data") is not None:
        x["entry_queue"] = round(sum(int(v["amount"]) for v in D["enter"]["data"]) / 1e9)
    try:   # 34 MB: read once a day, only its sum is kept
        v = ask(BEACON + "validators?status=active_exiting")["data"]
        x["exit_queue"] = round(sum(int(q["validator"]["effective_balance"]) for q in v) / 1e9)
    except Exception as e:  # noqa: BLE001
        notes.append("exits not read (%s)" % str(e)[:60])
    return x


def run(event=None, context=None, log=print):
    event = event or {}
    t0 = time.time()
    client, notes = s3(), []
    now = datetime.now(timezone.utc)
    today = now.date().isoformat()
    WEB["wiki"] = "https://wikimedia.org/api/rest_v1/metrics/pageviews/per-article/en.wikipedia/all-access/user/Bitcoin/daily/2015070100/%s00" % today.replace("-", "")

    def one(kv):
        k, v = kv
        try:
            return k, ask(v) if v.startswith("http") else load(client, v)
        except Exception as e:  # noqa: BLE001
            notes.append("%s not read (%s)" % (k, str(e)[:80]))
            return k, None
    with ThreadPoolExecutor(8) as ex:
        D = dict(ex.map(one, list(DOCS.items()) + list(WEB.items())))
        warm = dict(zip(("BTC", "ETH", "SOL", "XRP", "DOGE"), ex.map(lambda c: one((c, "data/warm/crypto-positioning/%s.json.gz" % c))[1], ("BTC", "ETH", "SOL", "XRP", "DOGE"))))
    log("inputs %.0f s, missing %s" % (time.time() - t0, [k for k, v in D.items() if v is None]))
    bm, em = D["btc"]["m"], D["eth"]["m"]
    last = min(bm["PriceUSD"][-1][0], em["PriceUSD"][-1][0])
    days = S.days_between("2012-01-01", last)
    px = {"BTC": S.fill(bm["PriceUSD"], days), "ETH": S.fill(em["PriceUSD"], days)}
    out, gen = {}, now.isoformat(timespec="seconds")

    def make(k, fn):
        try:
            d = fn()
            d.update(engine=ENGINE, version=VERSION, generated_at=gen, credit=CREDIT[k])
            out[k] = d
            log("%s %.0f s" % (k, time.time() - t0))
        except Exception as e:  # noqa: BLE001
            notes.append("%s not made: %s" % (k, repr(e)[:160]))
            if event.get("dry"):
                import traceback
                log(traceback.format_exc()[-900:])

    def options():
        dv = {}
        for s in D["deribit"]["series"]:
            for c in ("btc", "eth"):
                if s["id"] == "dvol.%s.close" % c:
                    dv[c.upper()] = S.fill(s["obs"], days)
        books = {c: ((D[k] or {}).get("result")) for c, k in (("BTC", "obtc"), ("ETH", "oeth")) if D[k]}
        d = O.doc(days, books, px, dv, D["skews"], D["gex"], now)
        try:
            was = load(client, "data/crypto-options-desk.json")["coins"]
        except Exception:  # noqa: BLE001
            was = {}
        for c, x in d["coins"].items():
            t = O.tape(day_trades(c, now, notes), x["spot"], now, ((was.get(c) or {}).get("tape") or {}).get("keep"))
            if t:
                x["tape"] = t
        return d

    def funding():
        hist = {}
        for c, w in warm.items():
            h = dict((w or {}).get("funding") or {})
            if h:
                h.update({d: v for d, v in hyper(c, max(h), notes).items() if d not in h})
                hist[c] = h
        liq = {s["id"].split(".")[-1]: s["obs"] for s in (D["venser"] or {}).get("series") or [] if s["id"] in ("liq.long", "liq.short")}
        return B.funding_doc(days, D["venues"], hist, px, liq)

    def ether():
        m = {k: S.fill(em[k], days) for k in ("AdrActCnt", "FeeTotNtv", "SplyExNtv", "SplyCur", "CapMVRVCur")}
        names = {k: v.get("name_short") or v.get("name") for k, v in ((D["l2names"] or {}).get("chains") or {}).items()}
        try:
            own = load(client, "data/ether-desk.json").get("own")
        except Exception:  # noqa: BLE001
            own = None
        t = staking(D, ((D["supply"] or {}).get("d1") or [{}])[-1].get("supply"), today, notes)
        return B.ether_doc(days, m, px, D["supply"], D["queue"], D["l2"], names, (((D["flowsum"] or {}).get("eth_etf")) or {}).get("cum_30d_usd"), t, own)

    def mood():
        fg = {datetime.fromtimestamp(int(x["timestamp"]), timezone.utc).date().isoformat(): int(x["value"]) for x in D["fng"]["data"]}
        wiki = {"%s-%s-%s" % (x["timestamp"][:4], x["timestamp"][4:6], x["timestamp"][6:8]): x["views"] for x in (D["wiki"] or {}).get("items") or []}
        ev = ((D["pmb"] or []) + (D["pmc"] or []))
        spot = px["BTC"][-1]
        return B.mood_doc(days, fg, wiki, px["BTC"], ev, {"up": B.kalshi((D["kmax"] or {}).get("markets"), spot), "down": B.kalshi((D["kmin"] or {}).get("markets"), spot)}, today)

    def yields():
        r = D["bills"]["rows"] if D["bills"] else []
        bill = round(((r[-1][1] / r[-64][1]) ** 4 - 1) * 100, 2) if len(r) > 64 else None   # the last quarter, a year
        return B.yields_doc((D["pools"] or {}).get("data"), D["hacks"], bill, today)
    make("options", options)
    make("funds", lambda: B.funds_doc(days, D["flows"], D["flowsum"], D["gaps"], D["treas"], D["cot"], px))
    make("funding", funding)
    make("ether", ether)
    make("mood", mood)
    make("yields", yields)

    def dump():
        x = ((out.get("options") or {}).get("coins") or {}).get("BTC") or {}
        o = (x.get("insure") or [None])[0]
        return P.doc(days, px["BTC"], {k: S.fill(bm[v], days) for k, v in (("mvrv", "CapMVRVCur"), ("in", "FlowInExNtv"), ("out", "FlowOutExNtv"), ("supply", "SplyCur"), ("hash", "HashRate"))}, o and {k: o[k] for k in ("e", "days", "dn20")})
    make("dump", dump)
    if event.get("dry"):
        return {"docs": out, "notes": notes, "seconds": round(time.time() - t0)}
    keys = {"options": "data/crypto-options-desk.json", "funds": "data/crypto-funds.json", "funding": "data/crypto-funding-map.json", "ether": "data/ether-desk.json", "mood": "data/crypto-mood.json", "yields": "data/crypto-yields.json", "dump": "data/crypto-dump.json"}
    size = {}
    for k, d in out.items():   # a part that failed keeps yesterday's file
        d["notes"] = notes
        size[k] = put(client, keys[k], d)
    if not out:
        raise RuntimeError("nothing was made: %s" % notes)
    log("wrote %s, %.0f s, notes %s" % (size, time.time() - t0, notes))
    return {"ok": True, "bytes": size, "notes": notes, "seconds": round(time.time() - t0)}


def lambda_handler(event, context):
    return run(event, context)
