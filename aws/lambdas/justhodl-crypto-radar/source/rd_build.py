"""The crypto radar's sums, no network: big traders and where they are wiped out, chains and DeFi, what exchanges hold, talk and builders, crypto stocks, drip buying and
CME gaps. Khalid, 2026-12-31 22:52 UTC: "Add all the popular crypto tools and all the crypto data from all the top crypto paltforms that my system dont have"."""
from __future__ import annotations

from datetime import date, datetime, timedelta, timezone

import crypto_study as S

SPLIT = "2023-01-01"
STABLE = {"USDT", "USDC", "DAI", "FDUSD", "TUSD", "BUSD", "USDE", "PYUSD", "USD1", "USDS", "USDP", "GUSD", "USDD", "USDC.E", "USDT0", "RLUSD", "USDG"}
BTCS = {"BTC", "WBTC", "BTCB", "CBBTC", "TBTC", "BTC.B", "FBTC"}
ETHS = {"ETH", "WETH", "STETH", "WSTETH", "BETH", "CBETH", "METH", "WBETH"}


def f(x):
    try:
        v = float(x)
        return v if v == v and abs(v) != float("inf") else None
    except (TypeError, ValueError):
        return None


def day_of(ts):
    return datetime.fromtimestamp(int(ts), timezone.utc).date().isoformat()


def r3(x, n=4):
    return None if x is None else float("%.*g" % (n, x))


def chg(a, b):
    return None if not a or not b else round(a / b - 1, 4)


# ---------------------------------------------------------------- big traders
def pick_traders(rows, n_val=350, n_all=350, n_month=200):
    """the accounts to read: the richest, the best earners ever and the best of the month"""
    out = {}
    def win(r, w):
        return next((v for k, v in r.get("windowPerformances") or [] if k == w), {})
    T = [{"a": r["ethAddress"], "v": f(r.get("accountValue")) or 0, "all": f(win(r, "allTime").get("pnl")) or 0, "m": f(win(r, "month").get("pnl")) or 0, "mr": f(win(r, "month").get("roi")) or 0, "vlm": f(win(r, "month").get("vlm")) or 0} for r in rows if r.get("ethAddress")]
    for key, n in (("v", n_val), ("all", n_all), ("m", n_month)):
        for t in sorted(T, key=lambda x: -x[key])[:n]:
            out[t["a"]] = t
    best = {t["a"] for t in sorted(T, key=lambda x: -x["all"])[:200]}
    for a, t in out.items():
        t["best"] = a in best
    return list(out.values()), {"accounts": len(T), "ahead": round(100.0 * sum(1 for t in T if t["all"] > 0) / max(1, len(T)))}


def short(a):
    return a[:6] + "…" + a[-4:]


def traders(T, states, meta, board, own, day):
    """states {address: clearinghouseState}; meta = [universe, contexts]; own = our last document (its daily record grows)"""
    px, oi = {}, {}
    for u, c in zip(meta[0]["universe"], meta[1]):
        p = f(c.get("markPx"))
        if p:
            px[u["name"]], oi[u["name"]] = p, (f(c.get("openInterest")) or 0) * p
    C, P, read = {}, [], 0
    for t in T:
        s = states.get(t["a"])
        if s is None:
            continue
        read += 1
        for q in s.get("assetPositions") or []:
            q = q.get("position") or {}
            c, z, val = q.get("coin"), f(q.get("szi")), f(q.get("positionValue"))
            if c not in px or not z or not val:
                continue
            liq = f(q.get("liquidationPx"))
            side = 1 if z > 0 else -1
            if liq is not None and (liq <= 0 or (side > 0 and liq >= px[c]) or (side < 0 and liq <= px[c])):
                liq = None
            row = {"who": short(t["a"]), "coin": c, "side": side, "usd": val, "entry": f(q.get("entryPx")), "liq": liq, "lev": f((q.get("leverage") or {}).get("value")), "pnl": f(q.get("unrealizedPnl")), "best": t["best"], "all": t["all"]}
            P.append(row)
            k = C.setdefault(c, {"id": c, "long": 0, "short": 0, "nl": 0, "ns": 0, "bl": 0, "bs": 0, "pnl_l": 0, "pnl_s": 0})
            a, b = ("long", "nl") if side > 0 else ("short", "ns")
            k[a] += val
            k[b] += 1
            k["pnl_l" if side > 0 else "pnl_s"] += row["pnl"] or 0
            if t["best"]:
                k["bl" if side > 0 else "bs"] += val
    coins = []
    for c, k in C.items():
        tot, b = k["long"] + k["short"], k["bl"] + k["bs"]
        coins.append({"id": c, "px": r3(px[c], 6), "long": round(k["long"]), "short": round(k["short"]), "nl": k["nl"], "ns": k["ns"], "share": round(100 * k["long"] / tot, 1), "best": round(100 * k["bl"] / b, 1) if b > 2e6 else None, "best_usd": round(b),
                      "part": round(50 * tot / oi[c], 1) if oi.get(c) else None, "pnl_l": round(k["pnl_l"]), "pnl_s": round(k["pnl_s"]), "tot": round(tot)})
    coins.sort(key=lambda x: -x["tot"])
    L, S_ = sum(k["long"] for k in C.values()), sum(k["short"] for k in C.values())
    bl, bs = sum(k["bl"] for k in C.values()), sum(k["bs"] for k in C.values())
    liq = {}
    for c in [x["id"] for x in coins[:12]]:
        rows = {}
        for q in P:
            if q["coin"] == c and q["liq"]:
                d = q["liq"] / px[c] - 1
                if abs(d) <= .6:
                    b = int(d * 100 // 2) * 2
                    rows[b] = rows.get(b, 0) + q["usd"]
        dn = sum(v for b, v in rows.items() if -20 <= b < 0)
        up = sum(v for b, v in rows.items() if 0 <= b < 20)
        liq[c] = {"px": r3(px[c], 6), "rows": [[b, round(v)] for b, v in sorted(rows.items())], "dn20": round(dn), "up20": round(up)}
    now = {"long": round(100 * L / (L + S_), 1) if L + S_ else None, "usd": round(L + S_), "best": round(100 * bl / (bl + bs), 1) if bl + bs else None, "best_usd": round(bl + bs), "read": read, "with": len({(q["who"]) for q in P}), "accounts": board["accounts"], "ahead": board["ahead"]}
    for c in ("BTC", "ETH", "SOL"):
        x = next((q for q in coins if q["id"] == c), None)
        now[c] = {"share": x["share"], "best": x["best"], "part": x["part"], "tot": x["tot"]} if x else None
    keep = dict((own or {}).get("keep") or {})
    keep[day] = [now["long"], now["best"]] + [(now[c] or {}).get("best") for c in ("BTC", "ETH", "SOL")]
    P.sort(key=lambda q: -q["usd"])
    def slim(q):
        return {"who": q["who"], "coin": q["coin"], "side": "long" if q["side"] > 0 else "short", "usd": round(q["usd"]), "entry": r3(q["entry"], 5), "liq": r3(q["liq"], 5), "away": round(q["liq"] / px[q["coin"]] - 1, 3) if q["liq"] else None, "lev": q["lev"], "pnl": round(q["pnl"] or 0), "best": q["best"], "ever": round(q["all"])}
    M = sorted((t for t in T if t["vlm"] > 1e6), key=lambda t: -t["m"])[:25]   # traders, not the exchange's own fund or people who only hold its coin
    return {"as_of": day, "now": now, "coins": coins[:60], "liq": liq, "big": [slim(q) for q in P[:80]], "month": [{"who": short(t["a"]), "m": round(t["m"]), "mr": round(t["mr"], 3), "ever": round(t["all"]), "v": round(t["v"]), "vlm": round(t["vlm"])} for t in M], "keep": {k: keep[k] for k in sorted(keep)[-1500:]}}


# ---------------------------------------------------------------- chains and DeFi
def line(rows, days):
    """[[ts, value]] or [{date, tvl}] on the calendar"""
    pts = [(day_of(x["date"] if isinstance(x, dict) else x[0]), f(x["tvl"] if isinstance(x, dict) else x[1])) for x in rows]
    return S.fill([p for p in pts if p[1] is not None], days)


def growth_tests(L, ps, days, i0):
    out = []
    for i, n, what, xs, about in L:
        a = S.sma(xs, 7)
        g = [None if i < i0 + 30 or not a[i] or not a[i - 30] else a[i] / a[i - 30] - 1 for i in range(len(a))]
        for up, w in ((True, 1), (False, -1)):
            on = [None if x is None else (x > .1 if up else x < -.1) for x in g]
            out.append(S.test_row("%s_%s" % (i, "up" if up else "dn"), "%s %s" % (n, "up over 10% in a month" if up else "down over 10% in a month"), what, on, ps, days, SPLIT, w, about, i0))
    return out


def chains(raw, ps, days, market):
    """raw: total, chain list, history by chain, dexs, fees, oi (with charts), dex and fees by chain, stables by chain, protocols"""
    tot, dex, fee, oi = (line(raw[k], days) for k in ("hist", "dex", "fee", "oi"))
    i0 = next(i for i, d in enumerate(days) if d >= "2020-01-01")
    st = {x["name"]: f((x.get("totalCirculatingUSD") or {}).get("peggedUSD")) or 0 for x in raw["stables"]}
    rows = []
    for c in raw["chains"]:
        n = c["name"]
        h = line(raw["by"][n], days) if raw["by"].get(n) else None
        m = market.get("sym:" + (c.get("tokenSymbol") or "?"))
        dx, fe = raw["dexby"].get(n), raw["feeby"].get(n)
        rows.append({"id": n, "sym": c.get("tokenSymbol"), "tvl": round(f(c.get("tvl")) or 0), "m": chg(h[-1], h[-31]) if h else None, "y": chg(h[-1], h[-366]) if h else None, "dex": dx and round(dx[0]), "dex_m": dx and chg(dx[0], dx[1]), "fee": fe and round(fe[0]), "fee_m": fe and chg(fe[0], fe[1]), "st": round(st.get(n, 0)), "cap": m and m["cap"], "mult": round(m["cap"] / c["tvl"], 2) if m and c.get("tvl") and m["cap"] else None, "px_y": m and m.get("y")})
    rows.sort(key=lambda r: -r["tvl"])
    cat = {}
    for p in raw["protocols"]:
        v, k = f(p.get("tvl")) or 0, p.get("category")
        if k in (None, "CEX", "Chain") or v <= 0:
            continue
        w = f(p.get("change_7d"))
        q = cat.setdefault(k, {"id": k, "tvl": 0, "was": 0, "now7": 0, "n": 0, "top": None, "tv": 0})
        q["tvl"] += v
        q["n"] += 1
        if w is not None and w > -99 and w < 500:
            q["now7"] += v
            q["was"] += v / (1 + w / 100)
        if v > q["tv"]:
            q["top"], q["tv"] = p.get("name"), v
    cats = [{"id": q["id"], "tvl": round(q["tvl"]), "w": chg(q["now7"], q["was"]), "n": q["n"], "top": q["top"], "share": round(100 * q["tv"] / q["tvl"])} for q in cat.values() if q["tvl"] > 5e7]
    cats.sort(key=lambda q: -q["tvl"])
    prot = [{"id": p["name"], "sym": p.get("symbol") if p.get("symbol") not in ("-", None) else "", "cat": p.get("category"), "tvl": round(p["tvl"]), "w": None if f(p.get("change_7d")) is None else round(p["change_7d"] / 100, 4), "cap": f(p.get("mcap")), "mult": round(p["mcap"] / p["tvl"], 2) if f(p.get("mcap")) and p["tvl"] else None}
            for p in sorted((p for p in raw["protocols"] if p.get("category") not in ("CEX", "Chain") and (f(p.get("tvl")) or 0) > 0), key=lambda p: -p["tvl"])[:80]]
    d30 = [None if i < 30 or any(x is None for x in dex[i - 29:i + 1]) else sum(dex[i - 29:i + 1]) for i in range(len(dex))]
    f30 = [None if i < 30 or any(x is None for x in fee[i - 29:i + 1]) else sum(fee[i - 29:i + 1]) for i in range(len(fee))]
    now = {"tvl": round(tot[-1]), "m": chg(tot[-1], tot[-31]), "y": chg(tot[-1], tot[-366]), "high": chg(tot[-1], max(x for x in tot if x)), "high_at": days[max(range(len(tot)), key=lambda i: tot[i] or 0)], "dex": round(d30[-1]), "dex_y": chg(d30[-1], d30[-366]), "fee": round(f30[-1]), "fee_y": chg(f30[-1], f30[-366]), "oi": round(oi[-1]), "oi_y": chg(oi[-1], oi[-366]), "eth": round(100 * next((r["tvl"] for r in rows if r["id"] == "Ethereum"), 0) / tot[-1]) if tot[-1] else None}
    tests = growth_tests([("tvl", "Money in DeFi", "Total value locked against a month ago, seven-day average", tot, "Bitcoin"), ("dex", "Trading on DEXs", "Volume on exchanges without a middleman, seven-day average", dex, "Bitcoin"), ("oi", "Bets on DEXs", "Open interest in on-chain futures, seven-day average", oi, "Bitcoin")], ps, days, i0)
    j = next(i for i, x in enumerate(tot) if x)
    big = [r["id"] for r in rows[:8]]
    share = {}
    for n in big:
        h = line(raw["by"][n], days)
        share[n] = S.pack(days, [None if not x or not t else round(100 * x / t, 2) for x, t in zip(h, tot)], next(i for i, d in enumerate(days) if d >= "2020-06-01"), 4)
    return {"as_of": days[-1], "now": now, "chains": rows, "cats": cats, "protocols": prot, "tests": tests, "share": share, "big": big, "series": {"tvl": S.pack(days, tot, max(j, i0 - 700)), "dex": S.pack(days, d30, i0), "fee": S.pack(days, f30, i0), "oi": S.pack(days, oi, next(i for i, d in enumerate(days) if d >= "2021-06-01"))}}


# ---------------------------------------------------------------- what exchanges hold
def reserve(doc, days):
    """{btc, eth, st, usd: [by day]} from an exchange's own published wallets"""
    out = {k: [] for k in ("btc", "eth", "st", "usd")}
    for x in doc.get("tokens") or []:
        d, t = day_of(x["date"]), {k.upper(): f(v) or 0 for k, v in (x.get("tokens") or {}).items()}
        out["btc"].append((d, sum(v for k, v in t.items() if k in BTCS)))
        out["eth"].append((d, sum(v for k, v in t.items() if k in ETHS)))
        out["st"].append((d, sum(v for k, v in t.items() if k in STABLE)))
    for x in doc.get("tvl") or []:
        out["usd"].append((day_of(x["date"]), f(x.get("totalLiquidityUSD")) or 0))
    return {k: S.fill(v, days) if v else [None] * len(days) for k, v in out.items()}


def exchanges(res, meta, vols, ders, ps, days):
    """res {name: reserve}, meta {name: tvl}; a total is only compared over the exchanges that reported on both days"""
    n = len(days)
    def total(k, names=None):
        return [sum(r[k][i] or 0 for x, r in res.items() if names is None or x in names) for i in range(n)]
    def move(k, i, h):
        nm = [x for x, r in res.items() if i - h >= 0 and r[k][i] and r[k][i - h]]
        a, b = (sum(res[x][k][q] for x in nm) for q in (i, i - h))
        return (a / b - 1, a - b) if b else (None, None)
    rows = []
    for x, r in sorted(res.items(), key=lambda q: -(q[1]["usd"][-1] or meta.get(q[0]) or 0)):
        g = lambda k, h: r[k][-1] - r[k][-1 - h] if r[k][-1] is not None and r[k][-1 - h] is not None else None
        rows.append({"id": x, "usd": round(r["usd"][-1] or meta.get(x) or 0), "btc": round(r["btc"][-1] or 0), "btc_m": None if g("btc", 30) is None else round(g("btc", 30)), "btc_y": None if g("btc", 365) is None else round(g("btc", 365)), "eth": round(r["eth"][-1] or 0), "st": round(r["st"][-1] or 0), "st_m": None if g("st", 30) is None else round(g("st", 30)), "since": next((days[i] for i in range(n) if r["btc"][i]), None)})
    start = next((i for i in range(n) if sum(1 for r in res.values() if r["btc"][i]) >= max(3, len(res) // 2)), n - 1)
    out = {}
    for k in ("btc", "eth", "st"):   # chained, so that an exchange joining the list makes no step
        v = [None] * n
        v[-1] = total(k)[-1]
        for i in range(n - 1, start, -1):
            m = move(k, i, 1)[0]
            v[i - 1] = v[i] / (1 + m) if m is not None and abs(m) < .25 else v[i]
        out[k] = v
    tests = []
    for k, nm, w in (("btc", "Bitcoin leaving exchanges", 1), ("st", "Stablecoins piling up on exchanges", 1)):
        a = S.sma(out[k], 7)
        g = [None if i < start + 37 or not a[i - 30] else a[i] / a[i - 30] - 1 for i in range(n)]
        tests.append(S.test_row(k, nm, "Over 1% fewer coins than a month ago" if k == "btc" else "Over 5% more than a month ago", [None if x is None else (x < -.01 if k == "btc" else x > .05) for x in g], ps, days, "2025-01-01", w, "Bitcoin", start))
    B, T = move("btc", n - 1, 30), move("st", n - 1, 30)
    by, sy = move("btc", n - 1, 365), move("st", n - 1, 365)
    now = {"btc": round(out["btc"][-1]), "btc_m": B[1] and round(B[1]), "btc_y": by[1] and round(by[1]), "btc_yp": by[0] and round(by[0], 4), "st": round(out["st"][-1]), "st_m": T[1] and round(T[1]), "st_yp": sy[0] and round(sy[0], 4), "n": len(res), "eth": round(out["eth"][-1])}
    return {"as_of": days[-1], "now": now, "rows": rows, "spot": vols, "der": ders, "tests": tests, "series": {k: S.pack(days, out[k], start, 6) for k in out}}


# ---------------------------------------------------------------- talk and builders
def buzz(ape, trend, dev, market, own, day):
    keep = dict((own or {}).get("keep") or {})
    keep[day] = {x["ticker"].replace(".X", ""): x.get("mentions") or 0 for x in ape[:60]}
    ds = sorted(keep)[-400:]
    keep = {d: keep[d] for d in ds}
    wk = ds[-8:-1]
    rows = []
    for x in ape:
        s = x["ticker"].replace(".X", "")
        m = market.get("sym:" + s)
        a = [keep[d].get(s, 0) for d in wk]
        rows.append({"id": s, "n": x.get("name"), "m": x.get("mentions") or 0, "was": x.get("mentions_24h_ago") or 0, "up": x.get("upvotes") or 0, "avg": round(sum(a) / len(a), 1) if len(a) >= 5 else None, "d": m and m["d"], "w": m and m["w"], "cap": m and m["cap"]})
    dv = []
    for r in dev:
        w = r["w"]
        w, cut = w[:-1], False   # the running week is not over
        while len(w) > 30 and not w[-1] and (not any(w[-3:]) or cut):
            w, cut = w[:-1], True   # GitHub has not counted these yet
        a, b = sum(w[-4:]) / 4, sum(w) / len(w)
        dv.append({"id": r["id"], "n": r["n"], "repo": r["repo"], "m": sum(w[-4:]), "y": sum(w), "chg": chg(a, b), "w": r["w"], "px_y": (market.get("sym:" + r["id"]) or {}).get("y")})
    dv.sort(key=lambda r: -r["y"])
    tr = [{"id": (c["item"].get("symbol") or "").upper(), "n": c["item"].get("name"), "rank": c["item"].get("market_cap_rank"), "d": f(((c["item"].get("data") or {}).get("price_change_percentage_24h") or {}).get("usd"))} for c in (trend or {}).get("coins") or []]
    ct = [{"n": c.get("name"), "d": f(((c.get("data") or {}).get("market_cap_change_percentage_24h") or {}).get("usd"))} for c in (trend or {}).get("categories") or []]
    up = sorted((r for r in rows if r["m"] >= 5), key=lambda r: -(r["m"] / max(1, r["was"])))
    return {"as_of": day, "rows": rows, "rise": [r["id"] for r in up[:5] if r["m"] > r["was"] * 1.5], "trend": tr, "cats": ct, "dev": dv, "keep": keep, "days": len(ds)}


# ---------------------------------------------------------------- crypto stocks
STOCKS = [("MSTR", "Strategy", "Holds coins"), ("BMNR", "BitMine", "Holds coins"), ("SBET", "SharpLink", "Holds coins"), ("XXI", "Twenty One", "Holds coins"), ("COIN", "Coinbase", "Exchange or broker"), ("HOOD", "Robinhood", "Exchange or broker"), ("BLSH", "Bullish", "Exchange or broker"),
          ("GEMI", "Gemini", "Exchange or broker"), ("GLXY", "Galaxy Digital", "Exchange or broker"), ("CRCL", "Circle", "Payments"), ("XYZ", "Block", "Payments"), ("PYPL", "PayPal", "Payments"), ("FIGR", "Figure", "Payments"), ("MARA", "MARA", "Miner"), ("RIOT", "Riot", "Miner"), ("CLSK", "CleanSpark", "Miner"), ("IREN", "IREN", "Miner"), ("CIFR", "Cipher", "Miner"), ("CORZ", "Core Scientific", "Miner"), ("WULF", "TeraWulf", "Miner"), ("HUT", "Hut 8", "Miner"),
          ("BTDR", "Bitdeer", "Miner"), ("BITF", "Bitfarms", "Miner"), ("HIVE", "HIVE Digital", "Miner"), ("BTBT", "Bit Digital", "Miner"), ("APLD", "Applied Digital", "Miner")]


def stocks(px, btc, spx, days):
    """px {ticker: {day: close}} split-adjusted; every stock against holding Bitcoin over the same days"""
    ses = sorted(d for d in px.get("SPY", {}) if d in days)
    ix = {d: i for i, d in enumerate(days)}
    b = [btc[ix[d]] for d in ses]
    n = len(ses)
    def rr(v, h):
        return chg(v[-1], v[-1 - h]) if len(v) > h and v[-1 - h] else None
    def beta(v, h=252):
        xs = [(v[i] / v[i - 1] - 1, b[i] / b[i - 1] - 1) for i in range(max(1, n - h), n) if v[i] and v[i - 1] and b[i] and b[i - 1]]
        if len(xs) < 100:
            return None, None
        mx, my = sum(x[1] for x in xs) / len(xs), sum(x[0] for x in xs) / len(xs)
        c, vb, vs = sum((x[1] - mx) * (x[0] - my) for x in xs), sum((x[1] - mx) ** 2 for x in xs), sum((x[0] - my) ** 2 for x in xs)
        return round(c / vb, 2), round(c / (vb * vs) ** .5, 2)
    def row(i, nm, kind, v):
        hi, x = 0, 0
        for q in v[-756:]:
            if q:
                hi = max(hi, q)
        bt, co = beta(v)
        return {"id": i, "n": nm, "kind": kind, "d": rr(v, 1), "m": rr(v, 21), "q": rr(v, 63), "y": rr(v, 252), "y3": rr(v, 756), "vs": None if rr(v, 252) is None else round((1 + rr(v, 252)) / (1 + rr(b, 252)) - 1, 4), "fall": chg(v[-1], hi) if hi else None, "beta": bt, "corr": co}
    A = {t: [px[t].get(d) for d in ses] for t, _, _ in STOCKS if len(px.get(t) or {}) > 60}
    for v in A.values():
        for i in range(1, n):
            if v[i] is None and v[i - 1] is not None and i < n - 3:
                v[i] = v[i - 1]
    rows = [row(t, nm, k, A[t]) for t, nm, k in STOCKS if t in A]
    rows.sort(key=lambda r: -(r["y"] if r["y"] is not None else -9))
    ref = [row("SPY", "S&P 500", "", [px["SPY"].get(d) for d in ses]), row("BTC", "Bitcoin", "", b)]
    def basket(ts):
        """equal money in each, put back to equal every quarter; a stock joins at the first quarter after it lists"""
        g, out, held = 1.0, [], {}
        for i, d in enumerate(ses):
            if held:
                g = sum(m * (A[t][i] or A[t][i - 1] or 0) / p for t, (m, p) in held.items())
            if i == 0 or d[:7] != ses[i - 1][:7] and d[5:7] in ("01", "04", "07", "10"):
                live = [t for t in ts if A[t][i]]
                held = {t: (g / len(live), A[t][i]) for t in live} if live else {}
            out.append(g if held else None)
        return out
    K = {"All 26": [t for t in A], "Miners": [t for t, _, k in STOCKS if k == "Miner" and t in A], "Holders of coins": [t for t in ("MSTR",) if t in A]}
    i0 = next(i for i, d in enumerate(ses) if d >= "2019-01-01")
    G, yrs = {}, {}
    for k, ts in K.items():
        G[k] = basket(ts)
    G["Bitcoin"], G["S&P 500"] = b, [px["SPY"].get(d) for d in ses]
    for k, v in G.items():
        y = {}
        for Y in range(2019, int(ses[-1][:4]) + 1):
            z = [i for i, d in enumerate(ses) if d[:4] == str(Y) and v[i]]
            p = next((v[i] for i in range(z[0] - 1, -1, -1) if v[i]), None) if z else None
            y[str(Y)] = chg(v[z[-1]], p) if z and p else None
        yrs[k] = y
    wk = [i for i in range(i0, n) if i == n - 1 or (n - 1 - i) % 5 == 0]
    cur = {k: {"d": [ses[i] for i in wk if v[i]], "v": [r3(v[i] / v[i0], 5) for i in wk if v[i]]} for k, v in G.items() if v[i0]}
    half = next(i for i, d in enumerate(ses) if d >= "2023-01-01")
    def yr(v, a, z):
        return round((v[z] / v[a]) ** (252 / (z - a)) - 1, 4) if v[a] and v[z] else None
    rec = [{"id": k, "early": yr(v, i0, half), "late": yr(v, half, n - 1), "worst": round(min(v[i] / max(x for x in v[i0:i + 1] if x) - 1 for i in range(i0, n) if v[i]), 3)} for k, v in G.items() if v[i0]]
    return {"as_of": ses[-1], "ref": ref, "rows": rows, "years": yrs, "curves": cur, "record": rec, "count": len(rows), "beat": sum(1 for r in rows if (r["vs"] or 0) > 0), "with_y": sum(1 for r in rows if r["vs"] is not None)}


# ---------------------------------------------------------------- drip buying and CME gaps
ALWAYS = "2026-06-01"


def gaps(bars, btc, days):
    """bars [(day, open, high, low, close)] of the CME future; a gap = an open over 0.5% away from the close before a weekend. How often is it filled, and how often is a level just as
    far away touched on ordinary days?"""
    ix = {d: i for i, d in enumerate(days)}
    G = []
    for i in range(1, len(bars)):   # CME trades at weekends too since May 29 2026, so no new gap has formed since
        a, b = bars[i - 1], bars[i]
        wait = (date.fromisoformat(b[0]) - date.fromisoformat(a[0])).days
        if b[0] > ALWAYS or wait < 3 or not a[4] or not b[1]:
            continue
        g = b[1] / a[4] - 1
        if abs(g) < .005:
            continue
        done = next((q for q in range(i, len(bars)) if (bars[q][3] <= a[4] if g > 0 else bars[q][2] >= a[4])), None)
        G.append({"d": b[0], "from": round(a[4]), "to": round(b[1]), "g": round(g, 4), "filled": bars[done][0] if done is not None else None, "n": None if done is None else (date.fromisoformat(bars[done][0]) - date.fromisoformat(b[0])).days, "i": i})
    def touch(i, g, h):
        lvl, end = bars[i][4] / (1 + g), date.fromisoformat(bars[i][0]) + timedelta(days=h)
        for q in range(i + 1, len(bars)):
            if date.fromisoformat(bars[q][0]) > end:
                return False
            if (bars[q][3] <= lvl if g > 0 else bars[q][2] >= lvl):
                return True
        return None
    out = {}
    last = date.fromisoformat(bars[-1][0])
    for h in (7, 30, 90):
        full = [x for x in G if (last - date.fromisoformat(x["d"])).days >= h]
        hit = sum(1 for x in full if x["n"] is not None and x["n"] <= h)
        o = [touch(i, x["g"], h) for k, x in enumerate(full) for i in range(5 + k % 7, len(bars), 41)]
        o = [z for z in o if z is not None]
        out[str(h)] = {"n": len(full), "gap": round(100 * hit / len(full)) if full else None, "other": round(100 * sum(o) / len(o)) if o else None}
    op = [x for x in G if not x["filled"]]
    px = bars[-1][4]
    for x in op:
        x["away"] = round(x["from"] / px - 1, 3)
    for x in G:
        x.pop("i")
    return {"n": len(G), "rate": out, "open": sorted(op, key=lambda x: abs(x["away"]))[:20], "last": G[-15:][::-1], "last_gap": G[-1]["d"] if G else None, "price": round(px), "through": bars[-1][0], "ever": round(100 * sum(1 for x in G if x["filled"]) / len(G)) if G else None}


DRIP = (("BTC", "Bitcoin"), ("ETH", "Ether"), ("SOL", "Solana"), ("SPX", "S&P 500"), ("GLD", "Gold"))


def drip(P, days):
    """P {id: [by day]} -> weekly prices for the page's own sums, and how all at once did against a year of weekly buying"""
    wk = [i for i in range(len(days)) if (len(days) - 1 - i) % 7 == 0]
    W = {k: [None if P[k][i] is None else r3(P[k][i], 6) for i in wk] for k, _ in DRIP if k in P}
    rows = []
    for k, n in DRIP:
        if k not in W:
            continue
        v = W[k]
        T = []
        for a in range(len(v) - 104):
            if v[a] is None:
                continue
            lump = v[a + 104] / v[a]
            dr = sum(v[a + 104] / v[a + q] for q in range(52)) / 52
            low1 = min(v[a:a + 105]) / v[a]
            got, put_, low2 = 0, 0, 9
            for q in range(105):
                if q < 52:
                    got += 1 / v[a + q]
                    put_ += 1
                low2 = min(low2, (got * v[a + q] + (52 - put_)) / 52)
            T.append((lump, dr, low1, low2, wk[a]))
        if len(T) < 100:
            continue
        m = lambda q, xs=T: S.med([x[q] for x in xs])
        rows.append({"id": k, "n": n, "since": days[T[0][4]], "starts": len(T), "won": round(100 * sum(1 for x in T if x[0] > x[1]) / len(T)), "lump": round(m(0) - 1, 4), "drip": round(m(1) - 1, 4), "low_l": round(m(2) - 1, 4), "low_d": round(m(3) - 1, 4), "bad_l": round(100 * sum(1 for x in T if x[0] < 1) / len(T)), "bad_d": round(100 * sum(1 for x in T if x[1] < 1) / len(T))})
    j = next(i for i in range(len(wk)) if W["BTC"][i])
    return {"d": [days[i] for i in wk[j:]], "p": {k: v[j:] for k, v in W.items()}, "rows": rows, "names": dict(DRIP)}
