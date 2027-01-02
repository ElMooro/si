"""cp_build - pure logic of justhodl-crypto-pressure (no network, no AWS).

A coin's day row, as banked: [date, close, quote_volume, taker_buy_quote, base_volume, taker_buy_base, trades]
  * quote_volume       US dollars (USDT) traded on the coin's USDT pair that day
  * taker_buy_quote    the part of it where the buyer crossed the spread (market buys); the rest is market sells
Taker side is reported by the exchange on every trade, so buy and sell here are counts, not an estimate.
"""
from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
import math

WINDOWS = [("1d", 1), ("7d", 7), ("30d", 30), ("90d", 90), ("1y", 365)]
D, CL, QV, TBQ, BV, TBB, N = range(7)
NEUTRAL = 0.5          # 50% of the dollars were market buys
BAND = 0.005           # within half a point of 50% counts as balanced
MIN_VOL_30D = 30e6     # a coin needs $30M traded in 30 days to enter the share and flow boards
STABLE = {
    "USDT", "USDC", "FDUSD", "TUSD", "BUSD", "DAI", "USDP", "PAX", "UST", "USTC", "USDE", "USD1", "RLUSD", "PYUSD", "BFUSD",
    "XUSD", "USDS", "FRAX", "LUSD", "GUSD", "SUSD", "EURI", "AEUR", "EUR", "GBP", "AUD", "BRL", "TRY", "BIDR", "IDRT", "BVND",
    "UAH", "ZAR", "NGN", "RUB", "PLN", "RON", "ARS", "JPY", "MXN", "COP", "CZK", "BKRW", "VAI", "USDD", "EURC", "U", "USDX",
}
WRAPPED = {"WBTC", "WBETH", "BETH", "BNSOL", "STETH", "WSTETH", "CBETH", "RETH", "BTCB", "WETH"}
MAJORS = ("BTC", "ETH")
# CoinMarketCap tags that mark a token that tracks something else (a dollar, a stock, gold, a wrapped coin): not crypto demand
NOT_CRYPTO_TAGS = {"stablecoin", "usd-stablecoin", "fiat-stablecoin", "algorithmic-stablecoin", "asset-backed-stablecoin",
                   "eur-stablecoin", "tokenized-stock", "tokenized-stocks", "xstocks", "tokenized-gold", "tokenized-commodities",
                   "tokenized-assets", "wrapped-tokens", "liquid-staking-derivatives", "yield-bearing-stablecoin", "rwa-stablecoin"}
NOT_CRYPTO_WORDS = ("tokenized", "xstock", "stablecoin", "wrapped ", "staked ")


def excluded(base: str) -> bool:
    b = (base or "").upper()
    return (not b) or b in STABLE or b in WRAPPED


def crypto_listing(meta) -> bool:
    """True when CoinMarketCap lists the coin as a coin of its own (not a stablecoin, tokenized stock, gold or wrapped token)"""
    if not meta:
        return False
    tags = {str(t).lower() for t in (meta.get("tags") or [])}
    if tags & NOT_CRYPTO_TAGS:
        return False
    name = str(meta.get("name") or "").lower()
    return not any(w in name for w in NOT_CRYPTO_WORDS)


def row_from_kline(k) -> list | None:
    """Binance kline -> banked row. [openTime, o, h, l, c, baseVol, closeTime, quoteVol, trades, takerBuyBase, takerBuyQuote, _]"""
    try:
        d = datetime.fromtimestamp(int(k[0]) / 1000, timezone.utc).date().isoformat()
        r = [d, float(k[4]), float(k[7]), float(k[10]), float(k[5]), float(k[9]), int(k[8])]
    except (TypeError, ValueError, IndexError):
        return None
    if not all(math.isfinite(x) for x in r[1:6]) or r[QV] < 0 or r[TBQ] < 0 or r[TBQ] > r[QV] * 1.000001:
        return None
    return r


def merge(old: list, new: list) -> list:
    m = {r[D]: r for r in (old or []) if r and r[D]}
    for r in new or []:
        if r and r[D]:
            m[r[D]] = r
    return [m[k] for k in sorted(m)]


def closed(rows: list, today: str) -> list:
    """only finished UTC days (today's bar is still forming)"""
    return [r for r in rows if r[D] < today]


def _sum(rows, i):
    return sum(r[i] for r in rows)


def window(rows: list, n: int) -> dict | None:
    if len(rows) < max(1, min(n, 1)):
        return None
    part = rows[-n:]
    if not part:
        return None
    vol, buy = _sum(part, QV), _sum(part, TBQ)
    first_close = rows[-n - 1][CL] if len(rows) > n else part[0][CL]
    chg = (part[-1][CL] / first_close - 1) * 100 if first_close else None
    return {"vol": vol, "buy": buy, "sell": vol - buy, "net": 2 * buy - vol, "share": (buy / vol) if vol > 0 else None,
            "chg": chg, "days": len(part), "full": len(part) >= n}


def rolling_share(rows: list, n: int) -> list:
    """[(date, buy share over the n days to it)] from the n-th day on"""
    out, sv, sb = [], 0.0, 0.0
    for i, r in enumerate(rows):
        sv += r[QV]
        sb += r[TBQ]
        if i >= n:
            sv -= rows[i - n][QV]
            sb -= rows[i - n][TBQ]
        if i >= n - 1 and sv > 0:
            out.append((r[D], sb / sv))
    return out


def pct_rank(values: list, x: float) -> float | None:
    vals = [v for v in values if v is not None]
    if len(vals) < 30 or x is None:
        return None
    below = sum(1 for v in vals if v < x)
    same = sum(1 for v in vals if v == x)
    return round(100.0 * (below + 0.5 * same) / len(vals), 1)


def state(net_share: float | None, chg: float | None) -> str:
    """what the 30 days' tape says, Wyckoff style: who was aggressive and did price follow (effort against result)"""
    if net_share is None or chg is None:
        return "too new"
    if abs(net_share - NEUTRAL) < BAND:
        return "balanced"
    if net_share > NEUTRAL:
        return "buyers in control" if chg >= 0 else "absorption: buyers met by supply"
    return "sellers in control" if chg < 0 else "rising on short covering or thin supply"


def vol_flow(rows: list) -> dict:
    """is volume flowing in or out: average daily dollars of the last 30 days against the 90 days before them"""
    if len(rows) < 60:
        return {"v30": None, "v_prior": None, "flow": None}
    last = rows[-30:]
    prior = rows[-120:-30]
    a = _sum(last, QV) / len(last)
    b = _sum(prior, QV) / len(prior) if prior else None
    return {"v30": round(a), "v_prior": round(b) if b else None, "flow": round((a / b - 1) * 100, 2) if b else None}


def years(rows: list) -> list:
    """[[year, volume, buy, net, share, days, close_chg %, volume change on the year before %]] for each calendar year"""
    by = {}
    for r in rows:
        y = r[D][:4]
        b = by.setdefault(y, [0.0, 0.0, 0, None, None])
        b[0] += r[QV]
        b[1] += r[TBQ]
        b[2] += 1
        if b[3] is None:
            b[3] = r[CL]
        b[4] = r[CL]
    out, prev_vol, prev_close = [], None, None
    for y in sorted(by):
        v, bu, n, c0, c1 = by[y]
        base = prev_close if prev_close else c0
        out.append([int(y), round(v), round(bu), round(2 * bu - v), round(bu / v, 5) if v else None, n,
                    round((c1 / base - 1) * 100, 2) if base else None,
                    round((v / n) / prev_vol * 100 - 100, 1) if prev_vol else None])
        prev_vol, prev_close = (v / n if n else None), c1
    return out


def months(rows: list, last_n: int = 24) -> list:
    """[[YYYY-MM, volume, buy share]] for the last n calendar months (the current one partial)"""
    by = {}
    for r in rows:
        m = r[D][:7]
        b = by.setdefault(m, [0.0, 0.0])
        b[0] += r[QV]
        b[1] += r[TBQ]
    return [[m, round(by[m][0]), round(by[m][1] / by[m][0], 5) if by[m][0] else None] for m in sorted(by)[-last_n:]]


def coin_summary(sym: str, rows: list) -> dict:
    out = {"s": sym, "start": rows[0][D] if rows else None, "last": rows[-1][D] if rows else None, "close": rows[-1][CL] if rows else None}
    for k, n in WINDOWS:
        w = window(rows, n)
        out[k] = None if not w else {"vol": round(w["vol"]), "net": round(w["net"]), "share": round(w["share"], 5) if w["share"] is not None else None,
                                     "chg": round(w["chg"], 2) if w["chg"] is not None else None, "full": w["full"]}
    r7 = rolling_share(rows, 7)
    out["rank7"] = pct_rank([v for _, v in r7[:-1]], r7[-1][1]) if r7 else None
    w30 = out.get("30d") or {}
    out["state"] = state(w30.get("share"), w30.get("chg")) if w30 and w30.get("full") else "too new"
    out.update(vol_flow(rows))
    out["cvd"] = round(sum(2 * r[TBQ] - r[QV] for r in rows))
    return out


def aggregate(series: dict, today: str) -> list:
    """daily totals since the first day: [date, btc_vol, btc_buy, eth_vol, eth_buy, alt_vol, alt_buy, alt_coins]"""
    days = {}
    for sym, rows in series.items():
        grp = 0 if sym == "BTC" else 1 if sym == "ETH" else 2
        for r in rows:
            if r[D] >= today:
                continue
            t = days.setdefault(r[D], [0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0])
            t[2 * grp] += r[QV]
            t[2 * grp + 1] += r[TBQ]
            if grp == 2:
                t[6] += 1
    return [[d] + [round(x) for x in days[d][:6]] + [days[d][6]] for d in sorted(days)]


def rolling_net(agg: list, col_vol: int, col_buy: int, n: int) -> list:
    """[(date, buy minus sell over the n days to it)] from the n-th day on"""
    out, s = [], 0.0
    for i, r in enumerate(agg):
        s += 2 * r[col_buy] - r[col_vol]
        if i >= n:
            s -= 2 * agg[i - n][col_buy] - agg[i - n][col_vol]
        if i >= n - 1:
            out.append((r[0], s))
    return out


def boards(coins: list, k: str = "30d", top: int = 15) -> dict:
    """leaders first; the BTC row is the benchmark and is kept at the top of every board by the page"""
    ok = [c for c in coins if (c.get(k) or {}).get("vol") is not None and (c.get("30d") or {}).get("vol", 0) >= MIN_VOL_30D]
    def key_net(c): return c[k]["net"]
    def key_share(c): return c[k]["share"] if c[k]["share"] is not None else 0.5
    flow = [c for c in ok if c.get("flow") is not None]
    return {
        "bought": [c["s"] for c in sorted(ok, key=key_net, reverse=True)[:top] if c[k]["net"] > 0],
        "sold": [c["s"] for c in sorted(ok, key=key_net)[:top] if c[k]["net"] < 0],
        "buy_share": [c["s"] for c in sorted(ok, key=key_share, reverse=True)[:top]],
        "sell_share": [c["s"] for c in sorted(ok, key=key_share)[:top]],
        "flow_in": [c["s"] for c in sorted(flow, key=lambda c: c["flow"], reverse=True)[:top] if c["flow"] > 0],
        "flow_out": [c["s"] for c in sorted(flow, key=lambda c: c["flow"])[:top] if c["flow"] < 0],
    }


def read_line(agg_last: dict) -> str:
    parts = []
    for name, key in (("Altcoins (not BTC, ETH)", "alt"), ("Bitcoin", "btc"), ("Ether", "eth")):
        x = agg_last.get(key) or {}
        n365, n30 = x.get("net365"), x.get("net30")
        if n365 is None:
            continue
        parts.append("%s: %s %s over a year, %s %s over 30 days" % (
            name, "net bought" if n365 >= 0 else "net sold", money(abs(n365)), "net bought" if (n30 or 0) >= 0 else "net sold", money(abs(n30 or 0))))
    return ". ".join(parts) + "." if parts else ""


def money(x: float) -> str:
    a = abs(x)
    if a >= 1e9:
        return "$%.1fB" % (x / 1e9)
    if a >= 1e6:
        return "$%.0fM" % (x / 1e6)
    return "$%.0fk" % (x / 1e3)


def since_for(rows: list, today: str, overlap: int = 5) -> str | None:
    if not rows:
        return None
    d = date.fromisoformat(rows[-1][D]) - timedelta(days=overlap)
    return d.isoformat()
