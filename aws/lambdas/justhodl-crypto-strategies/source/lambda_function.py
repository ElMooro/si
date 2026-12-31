"""justhodl-crypto-strategies - the crypto desk's tested part: which trading rules really earned more or fell less, how to pick coins, how
much Bitcoin beside the S&P 500, how coins move together, and Bitcoin's seasons and halvings.

Khalid, 2026-12-31 21:14 UTC: "The next big gap i think my system need coverage on is crypto tool. My system barely have any crypto tool".
Once a day after the Coin Metrics run. Free sources only: Coin Metrics community (Bitcoin since Jul 2010, network value), Binance's public
archive and market data (every coin ever listed, the dead ones in; private bank crypto-lab-bank/v1/), Alternative.me fear and greed,
Hyperliquid's funding for the weeks Binance's monthly files don't cover yet, the system's own S&P 500, gold, bond and bill histories.

  data/crypto-strategies.json          rules, today's position of each, both periods, picks, mixes
  data/crypto-strategies/curves.json   growth of $1 by rule
  data/crypto-together.json            correlation, beta, bad weeks
  data/crypto-seasons.json             months, weekdays, halvings, falls
  data/crypto-dominance.json           Bitcoin and stablecoin dominance, altseason, tested
  data/crypto-miners-desk.json         miners' income, giving up, what the listed ones hold, tested
  data/crypto-transfers.json           coins moved into exchanges, huge days, tested
"""
from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
import gzip
import json
import os
import time
import urllib.request

import cs_bank as K
import cs_build as U
import cs_core as C
import cs_signals as S

ENGINE, VERSION = "justhodl-crypto-strategies", "1.0.0"
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
BANK = "crypto-lab-bank/v1/binance.json.gz"
CM = "data/warm/coinmetrics/a/%s.json.gz"
AR = "asset-returns-bank/%s.json.gz"
CREDIT = ("Prices and network data: Coin Metrics community (CC BY-NC 4.0). Coins: Binance public market data. Fear and greed: Alternative.me. "
          "Funding: Binance archive, Hyperliquid. Stablecoins: DefiLlama. S&P 500, gold, bills: the system's own dividend-adjusted histories.")
BIG = (("ETH", "eth", "Ether"), ("BNB", "bnb", "BNB"), ("SOL", "sol", "Solana"), ("XRP", "xrp", "XRP"), ("DOGE", "doge", "Dogecoin"), ("ADA", "ada", "Cardano"), ("LTC", "ltc", "Litecoin"), ("LINK", "link", "Chainlink"))


def s3():
    import boto3
    return boto3.client("s3")


def load(client, key):
    raw = client.get_object(Bucket=BUCKET, Key=key)["Body"].read()
    return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)


def put(client, key, obj, private=False):
    body = gzip.compress(json.dumps(obj, separators=(",", ":"), allow_nan=False).encode(), 6)
    extra = {"ContentType": "application/gzip", "CacheControl": "no-cache"} if private else {"ContentType": "application/json", "ContentEncoding": "gzip", "CacheControl": "max-age=1800"}
    client.put_object(Bucket=BUCKET, Key=key, Body=body, **extra)
    return len(body)


def fear_greed(notes):
    try:
        with urllib.request.urlopen(urllib.request.Request("https://api.alternative.me/fng/?limit=0", headers={"User-Agent": K.UA}), timeout=40) as r:
            d = json.loads(r.read())["data"]
        return sorted((datetime.fromtimestamp(int(x["timestamp"]), timezone.utc).date().isoformat(), int(x["value"])) for x in d)
    except Exception as e:  # noqa: BLE001
        notes.append("fear and greed did not answer (%s)" % type(e).__name__)
        return []


def hyper_funding(since, notes):
    """{day: average 8-hour rate} from Hyperliquid's hourly rates"""
    acc, t = {}, int(datetime.fromisoformat(since + "T00:00:00+00:00").timestamp() * 1000)
    try:
        for _ in range(8):
            q = urllib.request.Request("https://api.hyperliquid.xyz/info", data=json.dumps({"type": "fundingHistory", "coin": "BTC", "startTime": t}).encode(), headers={"Content-Type": "application/json", "User-Agent": K.UA})
            with urllib.request.urlopen(q, timeout=30) as r:
                rows = json.loads(r.read())
            for x in rows:
                acc.setdefault(K.day_of(x["time"]).isoformat(), []).append(float(x["fundingRate"]) * 8)
            if len(rows) < 500:
                break
            t = rows[-1]["time"] + 1
    except Exception as e:  # noqa: BLE001
        notes.append("Hyperliquid funding did not answer (%s)" % type(e).__name__)
    return {d: sum(v) / len(v) for d, v in acc.items()}


CAPS = ("btc", "ltc", "xrp", "doge", "dash", "eth", "xmr", "etc", "bch", "xlm", "zec", "ada", "xem", "neo", "bsv", "trx", "bnb", "dgb", "vtc", "dcr")
HOLD = "crypto-lab-bank/v1/miners-hold.json.gz"


def biggest(notes, day):
    """the ten largest Bitcoin transactions of a day (Blockchair's public address); who sent them is not known"""
    try:
        u = "https://api.blockchair.com/bitcoin/transactions?q=time(%s),is_coinbase(false)&s=output_total(desc)&limit=10" % day
        with urllib.request.urlopen(urllib.request.Request(u, headers={"User-Agent": K.UA}), timeout=40) as r:
            d = json.loads(r.read())["data"]
        return {"day": day, "rows": [[x["time"][:16], round(x["output_total"] / 1e8), round(x["output_total_usd"]), x["input_count"], x["output_count"]] for x in d]}
    except Exception as e:  # noqa: BLE001
        notes.append("the largest transactions did not load (%s)" % type(e).__name__)
        return None


def signals(client, days, btc, px, picks_run, B, now, notes, dry):
    """dominance and altseason, miners, transfers into exchanges"""
    h = load(client, "data/alts-vs-btc/history.json")["s"]

    def ser(k):
        x = h.get(k)
        if not x:
            return None
        rows = [r for r in (x.get("w") or []) if r[1] is not None]
        if x.get("d0"):
            a = date.fromisoformat(x["d0"])
            rows += [[(a + timedelta(i)).isoformat(), v] for i, v in enumerate(x.get("d") or []) if v is not None]
        return C.fill(rows, days)
    hist = {k: ser(k) for k in ("btc.d", "eth.d", "stable.d", "usdt.d", "usdc.d", "others.d", "breadth.90d.50")}
    caps = {}
    for k in CAPS:
        try:
            c = load(client, CM % k)["m"].get("CapMrktCurUSD")
            if c:
                caps[k] = C.fill(c, days)
        except Exception:  # noqa: BLE001
            pass
    G, i0 = picks_run
    dom = S.dominance_doc(days, hist, caps, B, G[("field", 0)], i0, px["BTC"])

    def m(d, k):
        return C.fill(d.get(k) or [], days)
    try:
        old = load(client, HOLD)
    except Exception:  # noqa: BLE001
        old = {}
    mine, hold = S.miners_doc(days, {"hash": m(btc, "HashRate"), "iss_usd": m(btc, "IssTotUSD"), "iss_ntv": m(btc, "IssTotNtv"), "fee_ntv": m(btc, "FeeTotNtv")}, px["BTC"], load(client, "data/crypto-treasuries.json"), old, now.date().isoformat())
    if not dry:
        put(client, HOLD, hold, private=True)
    eth = load(client, CM % "eth")["m"]
    tra = S.transfers_doc(days, {a: {"in": m(d, "FlowInExNtv"), "out": m(d, "FlowOutExNtv"), "held": m(d, "SplyExNtv"), "supply": m(d, "SplyCur"), "px": px[a]} for a, d in (("BTC", btc), ("ETH", eth)) if a in px}, biggest(notes, days[-1]))
    return dom, mine, tra


def run(event=None, context=None, log=print):
    event = event or {}
    t0 = time.time()
    client, notes = s3(), []
    now = datetime.now(timezone.utc)
    bank = load(client, BANK)
    bank, n = K.top_up(bank, now.date(), log=log)
    if n and not event.get("dry"):
        put(client, BANK, bank, private=True)
    skip = [k for k, x in bank["coins"].items() if K.is_share(k, x["s"]) or not K.is_coin(k.split("#")[0])]
    btc = load(client, CM % "btc")["m"]
    last = min(btc["PriceUSD"][-1][0], bank["last"])
    days = C.days_between(btc["PriceUSD"][0][0], last)
    px = {"BTC": C.fill(btc["PriceUSD"], days)}
    names = {"BTC": "Bitcoin"}
    for sym, k, nm in BIG:
        try:
            m = load(client, CM % k)["m"]
            p = m.get("PriceUSD") or m.get("ReferenceRateUSD") or []
            if p and p[-1][0] >= (date.fromisoformat(last) - timedelta(7)).isoformat():
                px[sym] = C.fill(p, days)
                names[sym] = nm
        except Exception as e:  # noqa: BLE001
            notes.append("%s history missing (%s)" % (sym, type(e).__name__))

    def own(sym):
        return C.fill(load(client, AR % sym)["rows"], days)
    spy, gold, bills = own("SPY"), own("GLD"), own("BIL")
    spx_day = load(client, AR % "SPY")["rows"][-1][0]
    fund = dict(load(client, "data/warm/crypto-positioning/BTC.json.gz").get("funding") or {})
    if fund:
        fund.update({d: v for d, v in hyper_funding(max(fund), notes).items() if d not in fund})
    fd = [fund.get(d) for d in days]
    f7 = [None if i < 6 or any(v is None for v in fd[i - 6:i + 1]) else sum(fd[i - 6:i + 1]) / 7 * 3 * 365 for i in range(len(days))]
    for i in range(1, len(f7)):   # a missing day keeps the last reading
        if f7[i] is None and f7[i - 1] is not None:
            f7[i] = f7[i - 1]
    st = next((s["obs"] for s in load(client, "data/warm/defillama/series.json.gz")["series"] if s["id"] == "stablecoins.total"), [])
    x = {"mvrv": C.fill(btc["CapMVRVCur"], days), "hash": C.fill(btc["HashRate"], days), "fg": C.fill(fear_greed(notes), days), "fund": f7, "stable": C.fill(st, days), "spx": spy}
    if not any(v is not None for v in x["fg"]):
        x.pop("fg")
    log("inputs %.0f s; days %s to %s; funding from %s; stablecoins from %s" % (time.time() - t0, days[0], last, min(fund or ["-"]), st[0][0] if st else "-"))
    doc, curves, R = U.rules_doc(days, px, x, spy, gold, bills)
    U.vote(doc)
    log("rules %.0f s" % (time.time() - t0))
    doc["picks"], pcurves, B, picks_run = U.picks_doc(bank, skip, px["BTC"], days, log)
    log("picks %.0f s" % (time.time() - t0))
    coins = [k for k, _ in B.field(B.n - 1, 25)]
    if "BTC" in coins:
        coins.remove("BTC")
    coins = ["BTC"] + coins
    assets = {"btc": ("Bitcoin", px["BTC"]), "spy": ("S&P 500", spy)}
    for k, sym, nm in (("qqq", "QQQ", "Nasdaq 100"), ("gold", "GLD", "Gold"), ("tlt", "TLT", "Long Treasury bonds"), ("dxy", "DX-Y.NYB", "The dollar"), ("hyg", "HYG", "Junk bonds"), ("iwm", "IWM", "Small US companies")):
        try:
            assets[k] = (nm, own(sym))
        except Exception:  # noqa: BLE001
            notes.append("%s history missing" % nm)
    if "ETH" in px:
        assets["eth"] = ("Ether", px["ETH"])
    tog = U.together_doc(days, assets, coins, B)
    sea = U.seasons_doc(days, {k: v for k, v in (("btc", assets["btc"]), ("eth", assets.get("eth")), ("spy", ("S&P 500", spy)), ("gold", assets.get("gold"))) if v})
    dom, mine, tra = signals(client, days, btc, px, picks_run, B, now, notes, event.get("dry"))
    log("signals %.0f s" % (time.time() - t0))
    gen = now.isoformat(timespec="seconds")
    head = {"engine": ENGINE, "version": VERSION, "generated_at": gen, "credit": CREDIT, "notes": notes, "spx_day": spx_day}
    doc.update(head, names=names, inputs={"mvrv": x["mvrv"][-1], "fear_greed": (x.get("fg") or [None])[-1], "funding": f7[-1], "stable": x["stable"][-1]})
    curves = dict(head, rules=curves, picks=pcurves)
    tog.update(head)
    for q in (sea, dom, mine, tra):
        q.update(head)
    if event.get("dry"):
        return {"doc": doc, "curves": curves, "together": tog, "seasons": sea, "dominance": dom, "miners": mine, "transfers": tra, "seconds": round(time.time() - t0)}
    size = [put(client, k, v) for k, v in (("data/crypto-strategies.json", doc), ("data/crypto-strategies/curves.json", curves), ("data/crypto-together.json", tog), ("data/crypto-seasons.json", sea),
                                             ("data/crypto-dominance.json", dom), ("data/crypto-miners-desk.json", mine), ("data/crypto-transfers.json", tra))]
    log("wrote %s bytes, %.0f s" % (size, time.time() - t0))
    return {"ok": True, "as_of": last, "read": doc["read"], "bytes": size, "seconds": round(time.time() - t0), "notes": notes}


def lambda_handler(event, context):
    return run(event, context)
