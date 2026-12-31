#!/usr/bin/env python3
from pathlib import Path
import math
import sys

R = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(R / "source"), str(R.parents[1] / "shared")]
import rd_build as B  # noqa: E402
import crypto_study as S  # noqa: E402

N = 0


def ok(x, m):
    global N
    N += 1
    assert x, m


def acc(a, v, al, m):
    return {"ethAddress": a, "accountValue": str(v), "windowPerformances": [["month", {"pnl": str(m), "roi": "0.1", "vlm": "5000000"}], ["allTime", {"pnl": str(al)}]]}


T, board = B.pick_traders([acc("0x%040d" % i, 1000 - i, i * 10 - 500, i) for i in range(100)], 10, 10, 10)
ok(board == {"accounts": 100, "ahead": 49} and 15 <= len(T) <= 30, "picks the richest and the best, once each")
pos = lambda c, z, liq, val: {"position": {"coin": c, "szi": str(z), "positionValue": str(val), "entryPx": "90", "liquidationPx": liq and str(liq), "leverage": {"value": 10}, "unrealizedPnl": "5"}}
meta = [{"universe": [{"name": "BTC"}, {"name": "ETH"}]}, [{"markPx": "100", "openInterest": "1000000"}, {"markPx": "10", "openInterest": "100"}]]
st = {T[0]["a"]: {"assetPositions": [pos("BTC", 1, 81, 6e6), pos("ETH", -1, 5, 1e6)]}, T[1]["a"]: {"assetPositions": [pos("BTC", -1, 115, 2e6), pos("GONE", 1, 5, 9)]}}
d = B.traders(T, st, meta, board, {"keep": {"2026-01-01": [50, 50, 1, 1, 1]}}, "2026-01-02")
b = next(c for c in d["coins"] if c["id"] == "BTC")
ok(b["share"] == 75 and b["part"] == 4.0 and d["now"]["read"] == 2, "sides and share of all bets")
ok(d["liq"]["BTC"]["rows"] == [[-20, 6000000], [14, 2000000]] and d["liq"]["BTC"]["dn20"] == 6000000 and d["liq"]["BTC"]["up20"] == 2000000, "wipe-out prices by distance: %s" % d["liq"]["BTC"])
ok(next(q for q in d["big"] if q["coin"] == "ETH")["liq"] is None, "a short's wipe-out price under the market is no wipe-out price")
ok(len(d["keep"]) == 2 and d["big"][0]["who"].count("…") == 1, "keeps the record; no whole address")

days = S.days_between("2019-01-01", "2026-12-30")
n = len(days)
ps = [100 * (1 + .3 * math.sin(i / 200)) + i / 20 for i in range(n)]
from datetime import datetime, timezone  # noqa: E402
ts = lambda i: int(datetime.fromisoformat(days[i]).replace(tzinfo=timezone.utc).timestamp())
H = [{"date": ts(i), "tvl": 1e9 + i * 1e6 + 3e8 * math.sin(i / 50)} for i in range(n)]
C = [[ts(i), 1e8 + 5e7 * math.sin(i / 40)] for i in range(n)]
raw = {"hist": H, "dex": C, "fee": C, "oi": C, "stables": [{"name": "Ethereum", "totalCirculatingUSD": {"peggedUSD": 5}}], "chains": [{"name": "Ethereum", "tokenSymbol": "ETH", "tvl": 6e8}, {"name": "Odd", "tokenSymbol": None, "tvl": 5}], "by": {"Ethereum": [dict(x, tvl=x["tvl"] * .6) for x in H], "Odd": H},
       "dexby": {"Ethereum": [30, 20]}, "feeby": {}, "protocols": [{"name": "A", "category": "Lending", "tvl": 1e9, "change_7d": 25, "mcap": 5e8}, {"name": "B", "category": "Lending", "tvl": 1e9, "change_7d": None}, {"name": "X", "category": "CEX", "tvl": 9e9}]}
c = B.chains(raw, ps, days, {"sym:ETH": {"cap": 1.2e9, "y": .1}})
ok(c["chains"][0]["mult"] == 2 and c["chains"][0]["dex_m"] == .5 and c["now"]["eth"] is not None, "a chain against its value locked")
ok(len(c["cats"]) == 1 and c["cats"][0]["w"] == .25 and c["cats"][0]["n"] == 2 and all(p["id"] != "X" for p in c["protocols"]), "categories without exchanges, change only over what has one")
ok(len(c["tests"]) == 6 and all(t["verdict"] in ("edge", "hint", "none", "short") for t in c["tests"]), "growth tested both ways")

doc = lambda k, j: {"tokens": [{"date": ts(i), "tokens": {"BTC": k + (i - j), "WBTC": 1, "USDT": 1e6, "JUNK": 5}} for i in range(j, n)], "tvl": [{"date": ts(i), "totalLiquidityUSD": 1e9} for i in range(j, n)]}
res = {"One": B.reserve(doc(100000, n - 1500), days), "Two": B.reserve(doc(50000, n - 1500), days), "Three": B.reserve(doc(50000, n - 1500), days), "Late": B.reserve(doc(90000, n - 200), days)}
e = B.exchanges(res, {}, [], [], ps, days)
v = e["series"]["btc"]["v"]
ok(max(abs(v[i] / v[i - 1] - 1) for i in range(1, len(v))) < .02, "an exchange that joins late makes no step")
ok(e["now"]["btc_m"] == 120 and e["now"]["btc_y"] == 365 * 3 and e["rows"][0]["st"] == 1000000, "moves only over those that reported on both days")

z = B.buzz([{"ticker": "BTC.X", "name": "Bitcoin", "mentions": 30, "mentions_24h_ago": 10, "upvotes": 5}], None, [{"id": "BTC", "n": "Bitcoin", "repo": "b/b", "w": [10] * 44 + [20] * 4 + [0] * 4}], {"sym:BTC": {"d": .1, "w": .2, "cap": 5, "y": .3}}, None, "2026-01-01")
ok(z["rise"] == ["BTC"] and z["dev"][0]["m"] == 60 + 0 or z["dev"][0]["m"] == 80, "uncounted weeks are not a stop: %s" % z["dev"][0]["m"])

ses = [d for d in days if datetime.fromisoformat(d).weekday() < 5]
px = {"SPY": {d: 100 + i * .05 for i, d in enumerate(ses)}}
for k, (t, _, _) in enumerate(B.STOCKS[:18]):
    px[t] = {d: 10 + k + 3 * math.sin(i / 30 + k) for i, d in enumerate(ses) if i > k * 20}
s = B.stocks(px, ps, None, days)
ok(s["ref"][0]["id"] == "SPY" and s["ref"][1]["vs"] == 0 and s["count"] == 18, "the S&P 500 first, Bitcoin against itself is nothing")
ys = [r["y"] for r in s["rows"] if r["y"] is not None]
ok(ys == sorted(ys, reverse=True) and s["record"][0]["late"] is not None, "leaders first")

bars, p = [], 100.0
for i, d in enumerate(x for x in days if x < "2024-01-01" and datetime.fromisoformat(x).weekday() < 5):
    o = p * (1.02 if datetime.fromisoformat(d).weekday() == 0 and i % 2 else 1)
    p = 100 + 20 * math.sin(i / 25)
    bars.append((d, o, max(o, p) + 1, min(o, p) - 1, p))
g = B.gaps(bars, ps, days)
ok(g["n"] > 50 and 0 <= g["rate"]["30"]["gap"] <= 100 and g["rate"]["30"]["other"] is not None, "gaps against any other level as far away")
ok(B.gaps([("2026-07-03", 1, 1, 1, 100), ("2026-07-06", 105, 106, 104, 105)], ps, days)["n"] == 0, "no gap is counted once CME trades at weekends")

d = B.drip({"BTC": ps, "SPX": [None] * 900 + ps[900:]}, days)
ok([r["id"] for r in d["rows"]] == ["BTC", "SPX"] and all(r["low_d"] >= r["low_l"] - .2 for r in d["rows"]) and len(d["d"]) == len(d["p"]["BTC"]), "all at once against a year of weekly buying")
up = B.drip({"BTC": [1.002 ** i for i in range(n)]}, days)["rows"][0]
ok(up["won"] == 100 and up["lump"] > up["drip"], "in a market that only rises, buying at once wins")
print("%d checks passed" % N)
print("OK")
