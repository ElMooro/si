"""Pure parsing and arithmetic for justhodl-crypto-venues: each exchange's own ticker format -> one row per market, then one record
per coin.  A market row is
  (venue, "spot" | "perp", base, quote, last price in quote, 24h volume in quote, open interest in base units or None, funding rate per
   interval or None, hours in the interval or None).
A market counts for a coin only when its price in dollars agrees with CoinMarketCap's price for a coin of that symbol, so two coins
that share a ticker, or a tokenized stock with a coin's letters, never mix."""
import csv
import io
import re

QUOTES = ("FDUSD", "USDT", "USDC", "TUSD", "USDE", "USD1", "RLUSD", "PYUSD", "USDG", "BUSD", "EUR", "TRY", "BRL", "GBP", "JPY", "KRW", "ARS", "MXN", "COP",
          "UAH", "PLN", "ZAR", "RON", "CZK", "CHF", "CAD", "AUD", "USD", "BTC", "ETH", "BNB", "SOL", "BGB", "MX", "KCS", "DAI", "UST")
DOLLARS = {"USD", "USDT", "USDC", "FDUSD", "TUSD", "USDE", "USD1", "RLUSD", "PYUSD", "USDG", "BUSD", "DAI", "UST"}
ALIAS = {"XBT": "BTC", "XDG": "DOGE", "UST": "USDT", "XXBT": "BTC"}
VENUES = ("Binance", "Coinbase", "OKX", "Kraken", "Bitstamp", "Bitfinex", "Bitget", "Gate", "MEXC", "KuCoin", "Hyperliquid")


def f(x):
    try:
        v = float(x)
    except (TypeError, ValueError):
        return None
    return v if v == v and abs(v) != float("inf") else None


def fix(a):
    return ALIAS.get(str(a).upper(), str(a).upper())


def split(sym):
    s = str(sym).upper()
    for q in QUOTES:
        if s.endswith(q) and len(s) > len(q):
            return s[:-len(q)], q
    return None, None


def rows_binance_spot(d):
    for t in d:
        b, q = split(t["symbol"])
        if b:
            yield ("Binance", "spot", b, q, f(t["lastPrice"]), f(t["quoteVolume"]), None, None, None)


def rows_okx(spot, swap, oi, fund):
    for t in (spot or {}).get("data") or []:
        b, q = t["instId"].split("-")[:2]
        yield ("OKX", "spot", b, q, f(t["last"]), f(t["volCcy24h"]), None, None, None)
    O = {x["instId"]: f(x.get("oiCcy")) for x in (oi or {}).get("data") or []}
    F = {}
    for x in (fund or {}).get("data") or []:
        a, z = f(x.get("fundingTime")), f(x.get("nextFundingTime"))
        F[x["instId"]] = (f(x.get("fundingRate")), (z - a) / 3.6e6 if a and z and z > a else 8.0)
    for t in (swap or {}).get("data") or []:
        p = t["instId"].split("-")
        last, vol = f(t["last"]), f(t["volCcy24h"])                 # swap volume is in the coin itself
        fr = F.get(t["instId"], (None, None))
        if last and vol is not None:
            yield ("OKX", "perp", p[0], p[1], last, vol * last, O.get(t["instId"]), fr[0], fr[1])


def rows_coinbase(d):
    for k, v in (d or {}).items():
        s = v.get("stats_24hour") or {}
        if "-" in k and f(s.get("last")) and f(s.get("volume")) is not None:
            b, q = k.split("-")[:2]
            yield ("Coinbase", "spot", b, q, f(s["last"]), f(s["volume"]) * f(s["last"]), None, None, None)


def rows_kraken(tick, pairs):
    P = (pairs or {}).get("result") or {}
    for k, t in ((tick or {}).get("result") or {}).items():
        ws = (P.get(k) or {}).get("wsname")
        if ws and "/" in ws:
            b, q = ws.split("/")
            last, vol, vw = f(t["c"][0]), f(t["v"][1]), f(t["p"][1])
            if last and vol is not None:
                yield ("Kraken", "spot", fix(b), fix(q) if q != "USD" else "USD", last, vol * (vw or last), None, None, None)


def rows_kraken_futures(d):
    for t in (d or {}).get("tickers") or []:
        if t.get("tag") != "perpetual" or not str(t.get("symbol", "")).startswith("PF_") or t.get("suspended"):
            continue
        b, q = str(t.get("pair") or ":").split(":")
        m, fr = f(t.get("markPrice")), f(t.get("fundingRate"))
        if b and m:
            yield ("Kraken", "perp", fix(b), q or "USD", f(t.get("last")) or m, f(t.get("volumeQuote")) or 0.0, f(t.get("openInterest")),
                   fr / m if fr is not None else None, 1.0)         # Kraken quotes funding in dollars per coin per hour


def rows_bitstamp(d):
    for t in d or []:
        if t.get("market_type") == "SPOT" and "/" in str(t.get("market")):
            b, q = t["market"].split("/")
            last, vol = f(t["last"]), f(t["volume"])
            if last and vol is not None:
                yield ("Bitstamp", "spot", b, q, last, vol * (f(t.get("vwap")) or last), None, None, None)


def bfx(sym):
    s = sym[1:]
    if ":" in s:
        b, q = s.split(":")
    else:
        b, q = s[:-3], s[-3:]
    perp = b.endswith("F0")
    return (fix(b[:-2]) if perp else fix(b)), fix(q[:-2] if perp and q.endswith("F0") else q), perp


def rows_bitfinex(tick, deriv):
    D = {x[0]: x for x in deriv or [] if isinstance(x, list) and len(x) > 18}
    for t in tick or []:
        if not str(t[0]).startswith("t") or len(t) < 9:
            continue
        b, q, perp = bfx(t[0])
        last, vol = f(t[7]), f(t[8])
        if not last or vol is None:
            continue
        if not perp:
            yield ("Bitfinex", "spot", b, q, last, vol * last, None, None, None)
        else:
            x = D.get(t[0])
            yield ("Bitfinex", "perp", b, q, last, vol * last, f(x[18]) if x else None, f(x[12]) if x else None, 8.0)


def rows_bitget(spot, perp, fund):
    for t in (spot or {}).get("data") or []:
        b, q = split(t["symbol"])
        if b:
            yield ("Bitget", "spot", b, q, f(t["lastPr"]), f(t["quoteVolume"]), None, None, None)
    H = {x.get("symbol"): f(x.get("fundingRateInterval")) for x in (fund or {}).get("data") or []}
    for t in (perp or {}).get("data") or []:
        b, q = split(t["symbol"])
        if b:
            yield ("Bitget", "perp", b, q, f(t["lastPr"]), f(t["quoteVolume"]), f(t.get("holdingAmount")), f(t.get("fundingRate")), H.get(t["symbol"]) or 8.0)


def rows_gate(spot, perp, contracts):
    for t in spot or []:
        b, q = t["currency_pair"].rsplit("_", 1)
        if not re.search(r"\d[LS]$", b):                             # leveraged tokens (BTC3L)
            yield ("Gate", "spot", b, q, f(t["last"]), f(t["quote_volume"]), None, None, None)
    H = {x["name"]: f(x.get("funding_interval")) for x in contracts or []}
    for t in perp or []:
        b, q = t["contract"].rsplit("_", 1)
        m, n = f(t.get("quanto_multiplier")), f(t.get("total_size"))
        yield ("Gate", "perp", b, q, f(t["last"]), f(t.get("volume_24h_quote")), n * m if n is not None and m else None, f(t.get("funding_rate")),
               (H.get(t["contract"]) or 28800) / 3600)


def rows_mexc(spot, perp, detail, fund):
    for t in spot or []:
        b, q = split(t["symbol"])
        if b:
            yield ("MEXC", "spot", b, q, f(t["lastPrice"]), f(t["quoteVolume"]), None, None, None)
    D = {x["symbol"]: x for x in (detail or {}).get("data") or []}
    H = {x.get("symbol"): f(x.get("collectCycle")) for x in (fund or {}).get("data") or [] if isinstance(x, dict)}
    for t in (perp or {}).get("data") or []:
        d = D.get(t["symbol"]) or {}
        cs = f(d.get("contractSize"))
        b = d.get("baseCoin") or t["symbol"].split("_")[0]
        q = t["symbol"].split("_")[-1]
        if q == "USD":
            continue                                                 # coin-margined contracts count in dollars; small, left out
        h = f(t.get("holdVol"))
        yield ("MEXC", "perp", b, q, f(t["lastPrice"]), f(t.get("amount24")), h * cs if h is not None and cs else None, f(t.get("fundingRate")), H.get(t["symbol"]) or 8.0)


def rows_kucoin(spot, perp):
    for t in ((spot or {}).get("data") or {}).get("ticker") or []:
        b, q = t["symbol"].split("-")[:2]
        if not re.search(r"\d[LS]$", b):
            yield ("KuCoin", "spot", b, q, f(t.get("last")), f(t.get("volValue")), None, None, None)
    for t in (perp or {}).get("data") or []:
        if t.get("isInverse") or t.get("expireDate"):
            continue
        last, m, n = f(t.get("lastTradePrice")) or f(t.get("markPrice")), f(t.get("multiplier")), f(t.get("openInterest"))
        g = f(t.get("fundingRateGranularity"))
        yield ("KuCoin", "perp", fix(t.get("baseCurrency")), t.get("quoteCurrency"), last, f(t.get("turnoverOf24h")), n * abs(m) if n is not None and m else None,
               f(t.get("fundingFeeRate")), g / 3.6e6 if g else 8.0)


def rows_hyperliquid(d):
    if not isinstance(d, list) or len(d) < 2:
        return
    for u, c in zip(d[0].get("universe") or [], d[1]):
        if not u.get("isDelisted"):
            yield ("Hyperliquid", "perp", u["name"], "USD", f(c.get("markPx")), f(c.get("dayNtlVlm")), f(c.get("openInterest")), f(c.get("funding")), 1.0)


def binance_archive(sym, metrics_csv, kline_csv):
    """One market row from Binance's public files of the last full day: closing open interest and the day's volume."""
    oi = last = vol = None
    if metrics_csv:
        r = sorted(csv.DictReader(io.StringIO(metrics_csv)), key=lambda x: x.get("create_time") or "")
        oi = f(r[-1].get("sum_open_interest")) if r else None
    if kline_csv:
        r = [x.split(",") for x in kline_csv.strip().splitlines()]
        r = [x for x in r if x and x[0].isdigit()]
        if r:
            last, vol = f(r[-1][4]), f(r[-1][7])
    b, q = split(sym)
    return ("Binance", "perp", b, q, last, vol, oi, None, None) if last else None


# ------------------------------------------------------------------------------------------------ joining to coins
def quote_rates(rows, btc_usd, prices):
    """Dollars per unit of each quote currency: a dollar coin is a dollar; any other from the price of bitcoin in it."""
    out = {q: 1.0 for q in DOLLARS}
    out["BTC"] = btc_usd
    for q in ("ETH", "BNB", "SOL", "BGB", "MX", "KCS"):
        if prices.get(q):
            out[q] = prices[q]
    seen = {}
    for v, t, b, q, p, *_ in rows:
        if t == "spot" and fix(b) == "BTC" and q not in out and p:
            seen.setdefault(q, []).append(btc_usd / p)
    for q, v in seen.items():
        out[q] = sorted(v)[len(v) // 2]
    return out


MULT = re.compile(r"^(1000000|100000|10000|1000|100|1M)(?=[A-Z])")


def variants(base):
    """Ways an exchange may write a coin: 1000PEPE, kPEPE, 1MBABYDOGE, SHIB1000 -> (symbol, units of the coin in one)."""
    yield fix(base), 1.0
    raw = str(base)
    m = MULT.match(raw.upper())
    if m:
        yield fix(raw[m.end():]), 1e6 if m.group(1) == "1M" else float(m.group(1))
    if re.match(r"^k[A-Z]", raw):
        yield raw[1:].upper(), 1000.0
    m = re.match(r"^([A-Z]+)1000$", raw)
    if m:
        yield m.group(1), 1000.0


def identify(base, usd, by_sym, tol=.12):
    """[(coin id, units)] whose CoinMarketCap price fits this market's dollar price, or None."""
    for s, k in variants(base):
        c = [(abs(usd / (p * k) - 1), cid) for cid, p in by_sym.get(s, []) if p]
        c = [x for x in c if x[0] < tol]
        if c:
            return min(c)[1], k
    return None


def coins(rows, listing):
    """listing: [(id, symbol, price, 24h volume)] largest first.  -> {id: {"spot", "perp", "oi", "fund", "m": [[venue, type, quote, price, volume, oi, funding a year]]}}"""
    by, btc, traded = {}, None, {}
    for cid, s, p, *vol in listing:
        by.setdefault(str(s).upper(), []).append((cid, p))
        traded[cid] = (vol or [None])[0]
        if str(cid) == "1":
            btc = p
    prices = {s: v[0][1] for s, v in by.items()}
    rows = [r for r in rows if r and r[4] and r[5] is not None]
    live = sorted(r[4] for r in rows if r[1] == "spot" and fix(r[2]) == "BTC" and r[3] in DOLLARS and btc and abs(r[4] / btc - 1) < .15)
    rate = quote_rates(rows, live[len(live) // 2] if live else btc, prices)
    out, lost = {}, {}
    for v, t, b, q, p, vol, oi, fr, h in rows:
        r = rate.get(fix(q) if q not in rate else q)
        if not r:
            lost[v] = lost.get(v, 0) + 1
            continue
        usd = p * r
        hit = identify(b, usd, by)
        if not hit:
            lost[v] = lost.get(v, 0) + 1
            continue
        cid, k = hit
        if t == "spot" and traded.get(cid) and vol * r > max(5e7, 5 * traded[cid]):
            lost[v] = lost.get(v, 0) + 1                            # one market cannot trade five times the coin's whole volume
            continue
        yr = fr * 8760 / h * 100 if fr is not None and h else None
        out.setdefault(cid, {"m": []})["m"].append([v, t, q, usd / k, vol * r, oi * usd if oi is not None else None, yr])
    for c in out.values():
        c["m"].sort(key=lambda x: -(x[4] or 0))
        for t in ("spot", "perp"):
            c[t] = sum(x[4] for x in c["m"] if x[1] == t)
        o = [x for x in c["m"] if x[1] == "perp" and x[5]]
        c["oi"] = sum(x[5] for x in o) or None
        w = [(x[5], x[6]) for x in o if x[6] is not None]
        c["fund"] = sum(a * b for a, b in w) / sum(a for a, _ in w) if w else None
        c["n"] = len({x[0] for x in c["m"]})
        ps = sorted(x[3] for x in c["m"] if x[1] == "spot" and x[4] > 2e5 and x[2] in DOLLARS)
        c["gap"] = (ps[-1] / ps[0] - 1) * 100 if len(ps) > 1 else None
    return out, lost


def liq_rows(stats):
    """Gate's own daily contract record -> {day: [longs liquidated $, shorts liquidated $, open interest $, accounts long/short, top
    traders long/short, taker long/short]}"""
    from datetime import datetime, timezone
    out = {}
    for x in stats or []:
        t = f(x.get("time"))
        if t:
            tk = (f(x.get("long_taker_size")), f(x.get("short_taker_size")))
            out[datetime.fromtimestamp(t, timezone.utc).strftime("%Y-%m-%d")] = [
                f(x.get("long_liq_usd")) or 0.0, f(x.get("short_liq_usd")) or 0.0, f(x.get("open_interest_usd")), f(x.get("lsr_account")), f(x.get("top_lsr_size")),
                tk[0] / tk[1] if tk[0] and tk[1] else None]
    return out
