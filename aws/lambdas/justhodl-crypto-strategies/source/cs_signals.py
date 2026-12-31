"""cs_signals 1.0.0 - dominance and altseason, miners, and big transfers into exchanges, each tested (pure).

Khalid, 2026-12-31 21:46 UTC: "Also you need to add bitcoin dominance, stable coins dominance. Bitcoin miners eelling and capitulation,
huge transfers into exchanges, altseason metrics".

How a reading is tested: on every day it was on, what did the price do over the next month, quarter and half year, against every other day.
Neighbouring days share most of their future, so days are not cases: the same on-and-off pattern is slid round the calendar 400 times and
the figure given is the share of slides with a gap at least as wide in the same direction."""
import random
from datetime import date, timedelta

import cs_core as C
import cs_picks as P

HOR = (30, 90, 180)
MINERS = {"MARA": "MARA Holdings", "RIOT": "Riot Platforms", "CLSK": "CleanSpark", "HUT": "Hut 8", "CORZ": "Core Scientific", "BTDR": "Bitdeer", "BITF": "Bitfarms", "CIFR": "Cipher", "IREN": "IREN", "HIVE": "HIVE Digital",
          "WULF": "TeraWulf", "BTBT": "Bit Digital", "CANG": "Cango", "ABTC": "American Bitcoin", "GREE": "Greenidge", "ARBK": "Argo", "DMGI": "DMG", "LMFA": "LM Funding", "SOS": "SOS", "FUFU": "BitFuFu", "NB2": "Northern Data", "BTCM": "BIT Mining", "MIGI": "Mawson", "SAI": "SAI"}


def ahead(ps, h):
    return [ps[i + h] / ps[i] - 1 if i + h < len(ps) and ps[i] and ps[i + h] else None for i in range(len(ps))]


def study(on, fwd, days, split, i0=0, n=400, seed=11):
    """{early, late, whole: {days, runs, up, mid, avg, rest_mid, rest_avg, rest_up, p}}: on = list of True/False/None"""
    out = {}
    si = days.index(split)
    for nm, a, b in (("whole", i0, len(days)), ("early", i0, si), ("late", max(si, i0), len(days))):
        ix = [i for i in range(a, b) if on[i] is not None and fwd[i] is not None]
        if len(ix) < 300:
            continue
        o = [bool(on[i]) for i in ix]
        f = [fwd[i] for i in ix]
        x = [v for v, q in zip(f, o) if q]
        y = [v for v, q in zip(f, o) if not q]
        runs = sum(1 for k in range(len(o)) if o[k] and (k == 0 or not o[k - 1]))
        if len(x) < 8 or len(y) < 100:
            out[nm] = {"days": len(x), "runs": runs}
            continue
        gap = sum(x) / len(x) - sum(y) / len(y)
        rng, m, hit = random.Random(seed), len(o), 0
        tot = sum(f)
        on_ix = [k for k in range(m) if o[k]]
        for _ in range(n):
            s = rng.randrange(20, m - 20)
            z = sum(f[(k + s) % m] for k in on_ix)
            g = z / len(x) - (tot - z) / len(y)
            hit += (g >= gap) if gap > 0 else (g <= gap)
        out[nm] = {"days": len(x), "runs": runs, "up": round(sum(1 for v in x if v > 0) / len(x), 3), "mid": round(P.med(x), 4), "avg": round(sum(x) / len(x), 4),
                   "rest_up": round(sum(1 for v in y if v > 0) / len(y), 3), "rest_mid": round(P.med(y), 4), "rest_avg": round(sum(y) / len(y), 4), "p": round((hit + 1) / (n + 1), 3)}
    return out


def verdict(t, want):
    """want: 1 if the reading is said to come before gains, -1 before falls. edge = right way in both periods and beyond luck in both;
    hint = right way in both, not beyond luck; else none"""
    e, l = t.get("early") or {}, t.get("late") or {}
    if "avg" not in e or "avg" not in l:
        return "short"
    a, b = (e["avg"] - e["rest_avg"]) * want, (l["avg"] - l["rest_avg"]) * want
    if a > 0 and b > 0:
        return "edge" if e["p"] <= .05 and l["p"] <= .05 else "hint"
    return "none"


def test_row(i, name, what, on, ps, days, split, want, about, i0=0, hor=HOR):
    r = {"id": i, "name": name, "what": what, "want": want, "about": about, "on": None if on[-1] is None else bool(on[-1]), "h": {}}
    for h in hor:
        r["h"][str(h)] = study(on, ahead(ps, h), days, split, i0)
    k = len(on) - 1
    while k > 0 and on[k - 1] == on[-1]:
        k -= 1
    r["since"] = days[k]
    vs = [verdict(r["h"][str(h)], want) for h in hor]
    r["verdict"] = "edge" if vs.count("edge") >= 2 else "hint" if sum(v in ("edge", "hint") for v in vs) >= 2 else "short" if vs.count("short") >= 2 else "none"
    r["split"] = split
    return r


def pack(days, v, i0=0, dig=5):
    """a daily series, weekly before the last two years"""
    n = len(days)
    ix = [i for i in range(i0, n) if v[i] is not None and (i >= n - 731 or (n - 1 - i) % 7 == 0)]
    return {"d": [days[i] for i in ix], "v": [float("%.*g" % (dig, v[i])) for i in ix]}


def ago(v, n):
    return v[-1 - n] if len(v) > n else None


def rank_window(xs, n=730, least=300):
    """share of the last n days at or below each value: for readings whose usual level drifts over the years"""
    from bisect import bisect_right, insort, bisect_left
    out, q, seen = [], [], []
    for x in xs:
        q.append(x)
        if x is not None:
            insort(seen, x)
        if len(q) > n:
            old = q[-n - 1]
            if old is not None:
                seen.pop(bisect_left(seen, old))
        out.append(None if x is None or len(seen) < least else bisect_right(seen, x) / len(seen))
    return out


# ---- dominance and altseason ----
def alt_index(B, days, n=50, look=90):
    """share of the 50 most traded coins (Bitcoin left out) that did better than Bitcoin over 90 days, on the coins of each day"""
    off = days.index(B.day(0))
    out = [None] * len(days)
    for i in range(B.n):
        if off + i >= len(days) or i < look:
            continue
        if i % 7 and i < B.n - 400:   # weekly in the past, daily lately
            out[off + i] = out[off + i - 1]
            continue
        f = [k for k, _ in B.field(i, n + 1) if k != "BTC"][:n]
        if len(f) < 25:
            continue
        b = B.px("BTC", i) / B.px("BTC", i - look)
        out[off + i] = 100.0 * sum(1 for k in f if B.px(k, i) / B.px(k, i - look) > b) / len(f)
    return out


def rotation(days, rs_btc, rs_alt, plans, i0, split):
    """hold coins on the days a reading says so, Bitcoin on the others; costs on every switch"""
    out = []
    si = days.index(split)
    for k, name, what, on in plans:
        row = {"id": k, "name": name, "what": what, "on": None if on[-1] is None else bool(on[-1])}
        g, w = [1.0], None
        for i in range(i0 + 1, len(days)):
            q = 1 if on[i - 1] else 0
            fee = 2 * C.cost(days[i]) if w is not None and q != w else 0
            w = q
            g.append(g[-1] * (1 - fee) * (1 + (rs_alt[i] if q else rs_btc[i])))
        cs = [0.0] * len(days)
        for nm, a, b in (("whole", i0, len(days) - 1), ("early", i0, si), ("late", si, len(days) - 1)):
            row[nm] = C.stats([v / g[a - i0] for v in g[a - i0:b - i0 + 1]], cs, a)
        row["curve"] = C.weekly(g, days, i0, 14)
        out.append(row)
    return out


def dominance_doc(days, hist, B, field_g, field_i0, btc):
    """hist: series of the Altcoins against Bitcoin engine ({id: closes on days}); field_g: growth of all 100 coins in equal parts"""
    bd = hist["btc.d"]
    alt = alt_index(B, days)
    out = {"as_of": days[-1], "series": {}, "now": {}}
    for k, v in (("btc", bd), ("stable", hist.get("stable.d")), ("eth", hist.get("eth.d")), ("usdt", hist.get("usdt.d")), ("usdc", hist.get("usdc.d")), ("alts", hist.get("others.d")), ("alt", alt), ("breadth", hist.get("breadth.90d.50"))):
        if not v or not any(q is not None for q in v):
            continue
        i0 = next(i for i, q in enumerate(v) if q is not None)
        if k in ("stable", "usdt", "usdc"):   # the first years were a rounding error
            i0 = max(i0, days.index("2017-01-01"))
        out["series"][k] = pack(days, v, i0)
        s = [q for q in v[i0:] if q is not None]
        out["now"][k] = {"v": round(v[-1], 2), "m": None if ago(v, 30) is None else round(v[-1] - ago(v, 30), 2), "q": None if ago(v, 90) is None else round(v[-1] - ago(v, 90), 2), "y": None if ago(v, 365) is None else round(v[-1] - ago(v, 365), 2),
                         "rank": round(100 * sum(1 for q in s if q <= v[-1]) / len(s)), "hi": round(max(s), 1), "lo": round(min(s), 1), "from": days[i0]}
    # tests
    off = days.index(B.day(0)) + field_i0
    fg = [None] * off + field_g
    fg += [None] * (len(days) - len(fg))
    rel = [None if a is None else a / (b / btc[off]) for a, b in zip(fg, btc)]   # all coins together against Bitcoin
    m90 = C.sma([v if v is not None else None for v in bd], 90)
    fall = [None if m is None or v is None else v < m for v, m in zip(bd, m90)]
    st = hist["stable.d"]
    rk = rank_window(st)
    rows = [test_row("altseason", "Altseason: three in four coins beat Bitcoin", "Do the other coins keep beating Bitcoin?", [None if v is None else v >= 75 for v in alt], rel, days, "2023-01-01", 1, "alts", off),
            test_row("btcseason", "Bitcoin season: one in four or fewer beat it", "Do the other coins turn and catch up?", [None if v is None else v <= 25 for v in alt], rel, days, "2023-01-01", 1, "alts", off),
            test_row("domfall", "Bitcoin dominance falling", "Under its 90-day average: do the other coins beat Bitcoin next?", fall, rel, days, "2023-01-01", 1, "alts", off),
            test_row("stablehigh", "Stablecoin dominance high", "In the top fifth of its last two years: does Bitcoin rise next?", [None if r is None else r >= .8 for r in rk], btc, days, "2022-01-01", 1, "btc"),
            test_row("stablelow", "Stablecoin dominance low", "In the bottom fifth of its last two years: does Bitcoin fall next?", [None if r is None else r <= .2 for r in rk], btc, days, "2022-01-01", -1, "btc"),
            test_row("stablefall", "Stablecoin dominance falling", "Under its 90-day average: does Bitcoin rise next?", [None if m is None or v is None else v < m for v, m in zip(st, C.sma(st, 90))], btc, days, "2022-01-01", 1, "btc")]
    out["tests"] = rows
    rb, ra = C.ret(btc), [0.0] + [b / a - 1 if a and b else 0.0 for a, b in zip(fg, fg[1:])]
    alt50 = [None if v is None else v >= 50 for v in alt]
    out["rotation"] = rotation(days, rb, ra, [("btc", "Bitcoin only", "Never switches", [False] * len(days)), ("coins", "All 100 coins, always", "Equal parts in the 100 most traded", [True] * len(days)),
                                              ("alt50", "Coins while most beat Bitcoin", "In the coins while the altseason index is 50 or more", alt50), ("alt75", "Coins in altseason", "In the coins while the index is 75 or more", [None if v is None else v >= 75 for v in alt]),
                                              ("dom", "Coins while dominance falls", "In the coins while Bitcoin dominance is under its 90-day average", fall)], off, "2023-01-01")
    out["season"] = "altseason" if alt[-1] >= 75 else "Bitcoin season" if alt[-1] <= 25 else "neither"
    # spells of altseason
    sp, a = [], None
    for i in range(off, len(days)):
        on = alt[i] is not None and alt[i] >= 75
        if on and a is None:
            a = i
        if a is not None and (not on or i == len(days) - 1):
            if i - a >= 14:
                sp.append([days[a], days[i], i - a, round(rel[i] / rel[a] - 1, 3), round(rel[min(len(days) - 1, i + 90)] / rel[i] - 1, 3) if i + 90 < len(days) else None])
            a = None
    out["spells"] = sp
    return out


# ---- miners ----
def miners_doc(days, m, ps, treas, old, gen_day):
    """m: hash, iss_usd, iss_ntv, fee_ntv, supply, vol on days"""
    n = len(days)
    h30, h60 = C.sma(m["hash"], 30), C.sma(m["hash"], 60)
    cap = [None if a is None or b is None else a < b for a, b in zip(h30, h60)]
    rev = [None if a is None or f is None or p is None else a + f * p for a, f, p in zip(m["iss_usd"], m["fee_ntv"], ps)]
    r7 = C.sma(rev, 7)
    m365 = C.sma(m["iss_usd"], 365)
    puell = [None if a is None or not b else a / b for a, b in zip(C.sma(m["iss_usd"], 7), m365)]
    # dollars a day for one petahash of machines
    h7 = C.sma(m["hash"], 7)
    per = [None if a is None or not b else a / (b / 1000.0) for a, b in zip(r7, h7)]   # hash is in TH/s: a petahash is 1,000 of them
    per90 = [None if i < 90 or per[i] is None or not per[i - 90] else per[i] / per[i - 90] - 1 for i in range(n)]
    fees = [None if r is None or not r or f is None or p is None else 100 * f * p / r for r, f, p in zip(C.sma(rev, 30), C.sma(m["fee_ntv"], 30), ps)]
    i0 = days.index("2011-08-01")
    # the classic buy: hash rate turns up again after a giving-up spell, and the price's 10-day average is above its 20-day one
    p10, p20 = C.sma(ps, 10), C.sma(ps, 20)
    buy, spells, a, armed = [], [], None, False
    for i in range(i0, n):
        if cap[i] is None:
            continue
        if cap[i] and a is None:
            a = i
        if not cap[i] and a is not None:
            if i - a >= 10:
                armed = True
                spells.append([a, i])
            a = None
        if armed and not cap[i] and p10[i] > p20[i]:
            buy.append(i)
            armed = False
    if a is not None and n - a >= 5:
        spells.append([a, n - 1])
    near = [None if i < i0 else any(0 <= i - b < 30 for b in buy) for i in range(n)]
    sp = "2018-01-01"
    rk = C.rank_so_far(per90, 365)
    tests = [test_row("cap", "Miners giving up", "The 30-day hash rate is under the 60-day one: machines are being switched off", cap, ps, days, sp, 1, "btc", i0),
             test_row("ribbon", "First month after they stop giving up", "Hash rate turns up again and the price with it (the hash ribbon buy)", near, ps, days, sp, 1, "btc", i0),
             test_row("puelllow", "Miner income under 60% of its year", "Puell multiple under 0.6: miners earn little for new coins", [None if v is None else v < .6 for v in puell], ps, days, sp, 1, "btc", i0),
             test_row("puellhigh", "Miner income over 2.5 times its year", "Puell multiple over 2.5: miners have every reason to sell", [None if v is None else v > 2.5 for v in puell], ps, days, sp, -1, "btc", i0),
             test_row("squeeze", "Income per machine falling fast", "In the worst tenth of its past over 3 months", [None if v is None else v <= .1 for v in rk], ps, days, sp, 1, "btc", i0)]
    # what the listed miners hold
    cos, hist = [], dict(old or {})
    for t, x in (treas.get("companies") or {}).items():
        b = t.split(".")[0].split(":")[0].upper()
        q = (x.get("holdings") or {}).get("BTC")
        if q and (b in MINERS or any(w in (x.get("name") or "").lower() for w in ("mining", "miner", "riot platforms", "mara holdings", "cleanspark", "bitfarms", "bitdeer", "cango", "hut 8"))):
            hist.setdefault(b, {})[gen_day] = round(q, 1)
            hs = sorted(hist[b].items())
            back = lambda k: next((v for d, v in reversed(hs) if d <= (date.fromisoformat(gen_day) - timedelta(k)).isoformat()), None)  # noqa: E731
            cos.append({"t": b, "name": MINERS.get(b) or x.get("name"), "btc": round(q, 1), "usd": round(q * ps[-1]), "d7": None if back(7) is None else round(q - back(7), 1), "d30": None if back(30) is None else round(q - back(30), 1), "first": hs[0][0], "since_first": round(q - hs[0][1], 1)})
    cos.sort(key=lambda c: -c["btc"])
    hist = {k: dict(sorted(v.items())[-800:]) for k, v in hist.items()}
    out = {"as_of": days[-1], "price": round(ps[-1], 2), "tests": tests, "companies": cos, "companies_from": min((c["first"] for c in cos), default=None),
           "now": {"hash": round(h7[-1] / 1e6, 1), "hash30": round(h30[-1] / 1e6, 1), "hash60": round(h60[-1] / 1e6, 1), "hash_high": round(max(v for v in h7 if v) / 1e6, 1), "cap": bool(cap[-1]), "puell": round(puell[-1], 2), "per": round(per[-1], 2),
                   "per_y": None if not per[-366] else round(per[-1] / per[-366] - 1, 3), "per_rank": round(100 * sum(1 for v in per[-1461:] if v is not None and v <= per[-1]) / 1461), "per_q": round(per90[-1], 3), "rev": round(r7[-1]), "rev_y": None if not r7[-366] else round(r7[-1] / r7[-366] - 1, 3),
                   "coins": round(C.sma(m["iss_ntv"], 30)[-1], 1), "fees": round(fees[-1], 2), "new_usd": round(C.sma(m["iss_usd"], 30)[-1])},
           "series": {"hash": pack(days, [None if v is None else v / 1e6 for v in h30], i0), "hash60": pack(days, [None if v is None else v / 1e6 for v in h60], i0), "puell": pack(days, puell, i0), "per": pack(days, per, i0), "rev": pack(days, r7, i0), "fees": pack(days, fees, i0), "price": pack(days, ps, i0)}}
    sps = []
    for a, b in spells:
        last = b == n - 1 and bool(cap[-1])
        bi = next((q for q in buy if q >= b), None) if not last else None
        sps.append({"from": days[a], "to": None if last else days[b], "days": b - a, "px": round(ps[a], 2), "end_px": round(ps[b], 2), "buy": days[bi] if bi is not None and bi - b < 200 else None,
                    "after": [None if last or bi is None or bi + h >= n else round(ps[bi + h] / ps[bi] - 1, 3) for h in HOR]})
    out["spells"] = sps
    on = [cap[-1], puell[-1] < .6, (rk[-1] or 1) <= .1]
    out["stress"] = {"on": sum(1 for q in on if q), "of": 3}
    return out, hist


# ---- transfers into exchanges ----
def transfers_doc(days, coins):
    """coins: {"BTC": {in, out, held, px (closes), supply}, "ETH": ...}: coins moved into and out of exchange wallets each day"""
    out = {"as_of": days[-1], "coins": {}}
    for k, x in coins.items():
        inn, ot, held, ps = x["in"], x["out"], x["held"], x["px"]
        n = len(days)
        # two counts of the same thing: in less out, and the change in what exchange wallets hold. When a wallet gets or loses its label one of
        # them jumps and the other does not, so the smaller move of the two is kept.
        net, relabel, own = [None] * n, [False] * n, []
        for i in range(1, n):
            if inn[i] is None or ot[i] is None:
                continue
            a = inn[i] - ot[i]
            b = held[i] - held[i - 1] if held[i] is not None and held[i - 1] is not None else a
            net[i] = a if abs(a) <= abs(b) else b
            relabel[i] = abs(a - b) > .002 * (held[i] or 1e18)
            if held[i - 1] and abs(net[i]) > .025 * held[i - 1]:   # over a fortieth of all coins on exchanges in a day: an exchange moving house, not customers
                own.append([days[i], round(net[i])])
                net[i], relabel[i] = 0.0, True
        i0 = next(i for i, v in enumerate(net) if v is not None and ps[i]) + 400
        i0 = max(i0, days.index("2013-01-01"))
        # a day is huge when more went in than on 98 of 100 days of the past year, net of what left (a wallet reshuffle moves both ways)
        huge, top = [None] * n, []
        for i in range(i0, n):
            w = [v for v in net[i - 365:i] if v is not None]
            if len(w) < 300 or net[i] is None:
                continue
            huge[i] = net[i] > 0 and sum(1 for v in w if v < net[i]) / len(w) >= .98
        s7 = [None if i < 6 or None in net[i - 6:i + 1] else sum(net[i - 6:i + 1]) for i in range(n)]
        s30 = [None if i < 29 or None in net[i - 29:i + 1] else sum(net[i - 29:i + 1]) for i in range(n)]
        sh7 = [None if v is None or not h else 100 * v / h for v, h in zip(s7, held)]
        sh30 = [None if v is None or not h else 100 * v / h for v, h in zip(s30, held)]
        r7, r30 = rank_window(sh7), rank_window(sh30)
        week = [None if i < i0 or huge[i] is None else any(huge[max(0, i - 6):i + 1]) for i in range(n)]
        sp = "2018-01-01" if k == "BTC" else "2021-01-01"
        tests = [test_row("huge", "A huge day into exchanges", "In the week after a day when more came in, net, than on 98 of 100 days of the past year", week, ps, days, sp, -1, k.lower(), i0, (7, 30, 90)),
                 test_row("in7", "A heavy week in", "Net flow in over 7 days in the top tenth of its last two years", [None if r is None else r >= .9 for r in r7], ps, days, sp, -1, k.lower(), i0, (7, 30, 90)),
                 test_row("in30", "A heavy month in", "Net flow in over 30 days in the top tenth of its last two years", [None if r is None else r >= .9 for r in r30], ps, days, sp, -1, k.lower(), i0, (7, 30, 90)),
                 test_row("out30", "A heavy month out", "Net flow out over 30 days in the top tenth of its last two years", [None if r is None else r <= .1 for r in r30], ps, days, sp, 1, k.lower(), i0, (7, 30, 90))]
        for i in range(max(i0, n - 730), n):
            if huge[i]:
                top.append({"d": days[i], "net": round(net[i]), "usd": round(net[i] * ps[i]), "in": round(inn[i]), "px": round(ps[i], 2), "after": [None if i + h >= n else round(ps[i + h] / ps[i] - 1, 3) for h in (7, 30, 90)]})
        sup = x["supply"]
        out["coins"][k] = {"tests": tests, "days": top[::-1][:25], "count30": sum(1 for v in huge[-30:] if v), "count365": sum(1 for v in huge[-365:] if v), "last": top[-1]["d"] if top else None, "own_moves": own[-12:][::-1],
                           "now": {"in": round(inn[-1]), "out": round(ot[-1]), "net": round(net[-1]), "net_usd": round(net[-1] * ps[-1]), "net7": round(s7[-1]), "net7_usd": round(s7[-1] * ps[-1]), "net30": round(s30[-1]), "net30_usd": round(s30[-1] * ps[-1]), "rank7": round(100 * r7[-1]), "rank30": round(100 * r30[-1]),
                                   "held": round(held[-1]), "held_share": round(100 * held[-1] / sup[-1], 2), "held_y": None if not held[-366] else round(held[-1] / held[-366] - 1, 4), "huge": bool(huge[-1]), "relabel365": sum(1 for v in relabel[-365:] if v)},
                           "series": {"net30": pack(days, s30, i0), "held": pack(days, [None if h is None or not s else 100 * h / s for h, s in zip(held, sup)], i0), "in": pack(days, C.sma([v if v is not None else None for v in [None if a is None or not p else a * p for a, p in zip(inn, ps)]], 7), i0), "price": pack(days, ps, i0)}}
    return out
