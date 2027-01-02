"""Pure arithmetic for justhodl-alts-vs-btc: which altcoins beat bitcoin, how many, and the crypto and macro ratios around it.
No network, no storage: every function takes plain lists and returns plain lists, so the tests can run it on made-up inputs.

Return against bitcoin over a window = (1 + coin return) / (1 + bitcoin return) - 1.
Breadth = percent of the N largest altcoins, ranked by market value on that same day, that beat bitcoin over the window.
Median  = the middle coin's return against bitcoin over the window.
"""
import bisect
import heapq
import math
from array import array
from datetime import date, timedelta

NAN = float("nan")
METHOD = ("Return against bitcoin = (1 + the coin's return) / (1 + bitcoin's return) - 1. Breadth is the percent of the largest altcoins, "
          "ranked by market value on that same day, that beat bitcoin over the window. The middle coin is the median of those returns.")
WINDOWS = (("1d", 1), ("7d", 7), ("30d", 30), ("90d", 90), ("180d", 180), ("ytd", 0), ("1y", 365))
SIZES = (20, 50, 100, 250)
DOM_N = (10, 25, 50, 100, 125, 150, 175, 200, 225, 250)
MIN_COINS = 12
COHORTS = (("2016", "2016-07-09", "2020-05-11"), ("2020", "2020-05-11", "2024-04-20"), ("2024", "2024-04-20", "9999"))

STABLE = {"usdt", "usdc", "dai", "busd", "tusd", "pax", "usdp", "gusd", "husd", "frax", "lusd", "usdd", "fdusd", "usde", "susd",
          "pyusd", "usds", "ust", "ustc", "usdn", "eurs", "eurt", "eurc", "sai", "usdk", "rlusd", "usd1", "usdg", "usdy", "buidl"}
WRAPPED = {"wbtc", "weth", "steth", "wsteth", "reth", "cbeth", "renbtc", "hbtc", "tbtc", "sbtc", "btcb", "beth", "cbbtc", "weeth",
           "ezeth", "rseth", "meth", "wbeth", "bnsol", "jitosol", "msol", "lbtc", "solvbtc", "wbnb", "wtrx", "whype"}
GOLD = {"paxg", "xaut", "dgx", "pmgt", "kau", "kag", "xaum"}
STABLE_TAGS = {"stablecoin", "usd-stablecoin", "fiat-stablecoin", "algorithmic-stablecoin", "asset-backed-stablecoin",
               "eur-stablecoin", "yield-bearing-stablecoin", "rwa-stablecoin"}
COPY_TAGS = {"tokenized-stock", "tokenized-stocks", "xstocks", "tokenized-gold", "tokenized-commodities", "tokenized-assets",
             "wrapped-tokens"}
COPY_WORDS = ("tokenized", "xstock", "wrapped ", "staked ", "bridged ", "ondo tokenized")


def fin(x):
    return x is not None and x == x and x not in (float("inf"), float("-inf"))


def days_between(a, b):
    d0, d1 = date.fromisoformat(a), date.fromisoformat(b)
    return [(d0 + timedelta(days=i)).isoformat() for i in range((d1 - d0).days + 1)]


def on_cal(rows, idx, n, fill=3):
    """[[day, value]] -> array on the calendar; a gap of up to `fill` days takes the last value."""
    out = array("d", [NAN] * n)
    for r in rows:
        i = idx.get(str(r[0])[:10])
        v = r[1]
        if i is not None and isinstance(v, (int, float)) and v == v and v > 0:
            out[i] = v
    gap = 0
    for i in range(1, n):
        if out[i] == out[i]:
            gap = 0
        elif out[i - 1] == out[i - 1] and gap < fill:
            out[i] = out[i - 1]
            gap += 1
    return out


def carry(rows, cal):
    """[[day, value]] sorted -> the last known value on every calendar day (no look-ahead)."""
    ds = [r[0] for r in rows]
    out = []
    for d in cal:
        k = bisect.bisect_right(ds, d) - 1
        out.append(rows[k][1] if k >= 0 else NAN)
    return out


def kind_of(sym, name, tags):
    """'btc', 'alt', 'stable' or 'copy' (wrapped, staked, tokenized) from CoinMarketCap's own tags and names."""
    s, t, nm = str(sym or "").lower(), {str(x).lower() for x in tags or []}, str(name or "").lower()
    if s == "btc" and nm == "bitcoin":
        return "btc"
    if t & STABLE_TAGS or s in STABLE:
        return "stable"
    if t & COPY_TAGS or s in WRAPPED or s in GOLD or any(w in nm for w in COPY_WORDS):
        return "copy"
    return "alt"


def kind_by_price(sym, px, btc, eth):
    """The same call for a coin CoinMarketCap no longer lists, from its name and its price path."""
    if sym == "btc":
        return "btc"
    if sym in STABLE:
        return "stable"
    if sym in WRAPPED or sym in GOLD:
        return "copy"
    v = [(p, b, e) for p, b, e in zip(px, btc, eth) if p == p]
    if len(v) >= 60:
        if sum(1 for p, _, _ in v if abs(p - 1) < .03) / len(v) > .8:
            return "stable"
        if sym != "eth":
            for k, tol in ((1, .05), (2, .08)):
                w = [(t[0], t[k]) for t in v if t[k] == t[k]]
                if len(w) >= 60 and sum(1 for p, r in w if abs(p / r - 1) < tol) / len(w) > .8:
                    return "copy"
    return "alt"


def pegged(px, ref, tol=.004):
    """True when a coin only copies `ref`: the middle day's move against it is under 0.4% while ref itself moves more than 1%.
    Catches staked and wrapped copies whatever their name, and leaves governance coins (LDO, JTO) alone."""
    a, m = [], []
    for i in range(1, len(px)):
        if px[i] == px[i] and px[i - 1] == px[i - 1] and ref[i] == ref[i] and ref[i - 1] == ref[i - 1]:
            r = ref[i] / ref[i - 1]
            a.append(abs(px[i] / px[i - 1] / r - 1))
            m.append(abs(r - 1))
    return len(a) >= 30 and median(a) < tol and median(m) > .01


def bogus(mc, vol, btc_mc):
    """A listing's market value nobody trades at: more than bitcoin's, or over $500M with less than 0.0001% changing hands."""
    return mc > btc_mc or (mc > 5e8 and vol < mc * 1e-6)


def join_caps(cur, est):
    """One market value per day: the estimate with circulating supply where it exists, the all-supply record scaled to it before."""
    r = [e / c for c, e in zip(cur, est) if c == c and e == e and c > 0][:30]
    f = median(r) if r else 1.0
    return [e if e == e else c * f for c, e in zip(cur, est)]


def match(sym, cmc_px, candidates):
    """Which Coin Metrics series is this CoinMarketCap coin?  candidates: [(asset, {day: price})]; cmc_px {day: price}.
    The symbol has to be the same (the caller filters) and the prices have to agree within 5% on the middle day."""
    best = None
    for a, p in candidates:
        r = sorted(abs(p[d] / v - 1) for d, v in cmc_px.items() if p.get(d) and v)
        if len(r) >= 5 and r[len(r) // 2] < .05 and (best is None or r[len(r) // 2] < best[1]):
            best = (a, r[len(r) // 2])
    return best[0] if best else None


def median(v):
    v = sorted(v)
    n = len(v)
    return NAN if not n else v[n // 2] if n % 2 else (v[n // 2 - 1] + v[n // 2]) / 2


def base_index(cal, i, w, ytd):
    return ytd[i] if w == "ytd" else i - dict(WINDOWS)[w]


def ytd_index(cal):
    """For each day, the index of the last day of the year before (or -1)."""
    out, last = [], -1
    for i, d in enumerate(cal):
        if d[5:] == "01-01":
            last = i - 1
        out.append(last)
    return out


def breadth(cal, coins, start, windows=WINDOWS, sizes=SIZES):
    """coins: {key: {"kind", "px", "mc"}} arrays on cal.  Returns {window: {size: {"b": [...], "m": [...], "n": [...]}}} from
    `start` (index) on, plus the share above their own 50-day average against bitcoin ("a50", top 100)."""
    n = len(cal)
    btc = next(c for c in coins.values() if c["kind"] == "btc")["px"]
    alts = [(k, c["px"], c["mc"]) for k, c in coins.items() if c["kind"] == "alt"]
    ytd = ytd_index(cal)
    top = max(sizes)
    out = {w: {s: {"b": [], "m": [], "n": []} for s in sizes} for w, _ in windows}
    a50 = []
    ratio50 = {}
    for k, px, _ in alts:                                   # coin priced in bitcoin, with running sums for a 50-day average
        s, c, cs, cc = 0.0, 0, array("d", [0.0]), array("l", [0])
        for i in range(n):
            if px[i] == px[i] and btc[i] == btc[i]:
                s += px[i] / btc[i]
                c += 1
            cs.append(s)
            cc.append(c)
        ratio50[k] = (cs, cc)
    ranks_last = []
    for i in range(start, n):
        big = heapq.nlargest(top, ((mc[i], k, px) for k, px, mc in alts if mc[i] == mc[i] and px[i] == px[i]), key=lambda t: t[0])
        ranks_last = [k for _, k, _ in big]
        for w, days in windows:
            j = ytd[i] if w == "ytd" else i - days
            ok = j >= 0 and btc[j] == btc[j] and btc[i] == btc[i]
            rb = btc[i] / btc[j] if ok else NAN
            rel = [(px[i] / px[j]) / rb - 1 if ok and px[j] == px[j] else NAN for _, _, px in big]
            for s in sizes:
                v = [x for x in rel[:s] if x == x]
                cell = out[w][s]
                enough = len(v) >= MIN_COINS and (len(big) >= s or s == 100)
                cell["b"].append(100.0 * sum(1 for x in v if x > 0) / len(v) if enough else NAN)
                cell["m"].append(100.0 * median(v) if enough else NAN)
                cell["n"].append(len(v))
        up = tot = 0
        for _, k, px in big[:100]:
            cs, cc = ratio50[k]
            c = cc[i + 1] - cc[max(0, i - 49)]
            if c >= 40 and btc[i] == btc[i]:
                tot += 1
                up += px[i] / btc[i] > (cs[i + 1] - cs[max(0, i - 49)]) / c
        a50.append(100.0 * up / tot if tot >= MIN_COINS else NAN)
    return out, a50, ranks_last


def dominance(cal, coins, start, ns=DOM_N):
    """Bitcoin's share of the N largest coins, with stablecoins ("d10") and without ("d10es"), and against each halving
    cycle's new coins ("c2016" ...).  Wrapped, staked and tokenized copies never count."""
    out = {"d%d%s" % (n, e): [] for n in ns for e in ("", "es")}
    out.update({"c" + c[0]: [] for c in COHORTS})
    out["top10"] = []
    btc = next(c for c in coins.values() if c["kind"] == "btc")
    rows = [(c["mc"], c["kind"], c.get("added") or "") for c in coins.values() if c["kind"] in ("alt", "stable")]
    top = max(ns)
    for i in range(start, len(cal)):
        b = btc["mc"][i]
        live = [(mc[i], kd, ad) for mc, kd, ad in rows if mc[i] == mc[i]]
        big = heapq.nlargest(top, live, key=lambda t: t[0])
        es = heapq.nlargest(top, (t for t in live if t[1] == "alt"), key=lambda t: t[0])
        for lst, e in ((big, ""), (es, "es")):
            acc, k, cum = 0.0, 0, {}
            for v, _, _ in lst:
                k += 1
                acc += v
                cum[k + 1] = acc                              # the N coins include bitcoin
            for n in ns:
                out["d%d%s" % (n, e)].append(100.0 * b / (b + cum[n]) if b == b and n in cum else NAN)
            if not e:
                out["top10"].append(b + cum[10] if b == b and 10 in cum else NAN)
        for name, a, z in COHORTS:
            m = [v for v, kd, ad in live if kd == "alt" and a <= ad < z]
            out["c" + name].append(100.0 * b / (b + sum(m)) if b == b and len(m) >= 10 else NAN)
    return out


def equal_weight(cal, coins, start, size=100):
    """An equal-dollar basket of the `size` largest altcoins, remade on the first day of each month; 100 at the start, in
    dollars and in bitcoin."""
    btc = next(c for c in coins.values() if c["kind"] == "btc")["px"]
    alts = [(c["px"], c["mc"]) for c in coins.values() if c["kind"] == "alt"]
    usd, inb, level, held, base, last = [], [], 100.0, [], start, []
    b0 = btc[start]
    for i in range(start, len(cal)):
        if held:
            for q, px in enumerate(held):
                if px[i] == px[i]:
                    last[q] = px[i] / px[base]
            now = level * sum(last) / len(last)                # a coin whose price stops is held at its last price
        else:
            now = level
        usd.append(now)
        inb.append(100.0 * (now / 100.0) / (btc[i] / b0) if btc[i] == btc[i] and now == now else NAN)
        if cal[i][8:] == "01" or not held:
            if now == now:
                level = now
            big = heapq.nlargest(size, ((mc[i], px) for px, mc in alts if mc[i] == mc[i] and px[i] == px[i]), key=lambda t: t[0])
            if len(big) >= MIN_COINS:
                held, base, last = [px for _, px in big], i, [1.0] * len(big)
    return usd, inb


def pct_rank(v, hist):
    h = [x for x in hist if fin(x)]
    if not fin(v) or not h:
        return NAN
    return 100.0 * sum(1 for x in h if x <= v) / len(h)


def ema(v, n):
    a, out, e = 2.0 / (n + 1), [], None
    for x in v:
        if fin(x):
            e = x if e is None else a * x + (1 - a) * e
        out.append(e if e is not None else NAN)
    return out


def sma(v, n, need=None):
    need = need or n
    out = []
    for i in range(len(v)):
        w = [x for x in v[max(0, i - n + 1):i + 1] if fin(x)]
        out.append(sum(w) / len(w) if len(w) >= need else NAN)
    return out


def stamp_day(ts):
    """The day a CoinMarketCap totals row closes: rows stamped 00:00 UTC hold the end of the day before."""
    ts = str(ts)
    return (date.fromisoformat(ts[:10]) - timedelta(days=1)).isoformat() if ts[11:16] == "00:00" else ts[:10]


def div(a, b, k=1.0):
    return [x / y * k if fin(x) and fin(y) and y else NAN for x, y in zip(a, b)]


def risk_gauge(oth_d, btc_d, pmi, brent, gold, ethbtc, copper, silver):
    """(OTHERS.D / BTC.D x 100 + ISM + Brent / gold x 1000 + ETH/BTC x 1000 + copper / gold x 10000 + Brent / silver x 10) / 6"""
    out = []
    for o, b, p, br, g, e, c, s in zip(oth_d, btc_d, pmi, brent, gold, ethbtc, copper, silver):
        if all(fin(x) for x in (o, b, p, br, g, e, c, s)) and b and g and s:
            out.append((o / b * 100 + p + br / g * 1000 + e * 1000 + c / g * 10000 + br / s * 10) / 6)
        else:
            out.append(NAN)
    return out


def month_ends(cal):
    """Indexes of each month's last day on the calendar; the running month's newest day is the last one."""
    return [i for i, d in enumerate(cal) if i == len(cal) - 1 or cal[i + 1][:7] != d[:7]]


def super_metric(cal, parts, first="2017-03"):
    """Each part is ranked against its own past only, at every month end: 75% where the level stands, 25% where its
    three-month change stands; then the weighted average.  parts: {name: (weight, daily values)}."""
    me = month_ends(cal)
    val = {k: [v[i] for i in me] for k, (_, v) in parts.items()}
    out, detail = [], {}
    for j, i in enumerate(me):
        if cal[i][:7] < first:
            continue
        num = den = 0.0
        det = {}
        for k, (w, _) in parts.items():
            h = val[k][:j + 1]
            chg = [a - b if fin(a) and fin(b) else NAN for a, b in zip(h[3:], h)]
            lv, mo = pct_rank(h[-1], h), pct_rank(chg[-1], chg) if chg else NAN
            if sum(1 for x in h if fin(x)) < 12 or not fin(lv):
                continue
            s = .75 * lv + .25 * mo if fin(mo) else lv
            det[k] = [round(h[-1], 6), round(lv, 1), round(mo, 1) if fin(mo) else None, round(s, 1)]
            num += w * s
            den += w
        if den >= 60:
            out.append([cal[i], round(num / den, 2)])
            detail = det
    return out, detail


def hash_ribbons(rows, btc_px):
    """[[day, hash rate]], {day: price} -> ribbon % (30-day average against the 60-day average), and the days miners recovered
    while bitcoin's 10-day average stood above its 20-day average."""
    d = [r[0] for r in rows]
    v = [r[1] for r in rows]
    a, b = sma(v, 30), sma(v, 60)
    rib = [(x / y - 1) * 100 if fin(x) and fin(y) and y else NAN for x, y in zip(a, b)]
    p = [btc_px.get(x, NAN) for x in d]
    p10, p20 = sma(p, 10, 8), sma(p, 20, 16)
    buys, armed = [], False
    for i in range(1, len(d)):
        if not fin(rib[i]) or not fin(rib[i - 1]):
            continue
        if rib[i] < 0:
            armed = True
        elif armed and fin(p10[i]) and fin(p20[i]) and p10[i] > p20[i]:
            buys.append(d[i])
            armed = False
    return d, rib, buys


def year_change(v, cal, i, pct):
    j = i - 365
    if j < 0 or not fin(v[i]) or not fin(v[j]):
        return None
    if pct:
        return (v[i] / v[j] - 1) * 100 if v[j] > 0 else None
    return v[i] - v[j]


def last_valid(v):
    for i in range(len(v) - 1, -1, -1):
        if fin(v[i]):
            return i
    return -1


def rnd(x, sig=5):
    if not fin(x):
        return None
    if x == 0:
        return 0
    d = sig - 1 - int(math.floor(math.log10(abs(x))))
    r = round(x, d)
    return int(r) if d <= 0 else r


def board(cal, coins, meta, limit=1000):
    """One row per coin, largest first with bitcoin and ether on top: price, every window's return in dollars and against
    bitcoin, supply, and distance from its own high."""
    i = len(cal) - 1
    ytd = ytd_index(cal)[i]
    btc = next(c for c in coins.values() if c["kind"] == "btc")["px"]
    rows = []
    for k, m in meta.items():
        c = coins.get(k)
        if not c:
            continue
        px, usd, rel = c["px"], {}, {}
        for w, days in WINDOWS:
            j = ytd if w == "ytd" else i - days
            r = m.get("chg", {}).get(w)
            b = meta.get("cmc:1", {}).get("chg", {}).get(w)
            if r is None or b is None:
                ok = j >= 0 and px[i] == px[i] and px[j] == px[j] and btc[j] == btc[j]
                r = (px[i] / px[j] - 1) * 100 if ok else None
                b = (btc[i] / btc[j] - 1) * 100 if ok else None
            usd[w] = rnd(r, 4) if r is not None else None
            rel[w] = rnd(((1 + r / 100) / (1 + b / 100) - 1) * 100, 4) if r is not None and b not in (None, -100) else None
        hist = [(px[q], q) for q in range(i + 1) if px[q] == px[q]]
        hi, lo = max(hist) if hist else (None, None), min(hist) if hist else (None, None)
        now = m.get("price") or (px[i] if px[i] == px[i] else None)
        if now and hi[0] and now > hi[0]:
            hi = (now, i)
        sup, mx = m.get("supply"), m.get("max") or m.get("total")
        rows.append({"id": k.split(":")[-1], "s": m["sym"], "n": m["name"], "r": m.get("rank"), "k": c["kind"], "p": rnd(now, 6), "mc": rnd(m.get("mc"), 6),
                     "v": rnd(m.get("vol"), 5), "dex": rnd(m.get("dex"), 4), "u": usd, "b": rel, "sup": rnd(sup, 6), "max": rnd(m.get("max"), 6),
                     "fdv": rnd(now * mx, 6) if now and mx else None, "ath": rnd(hi[0], 6), "athd": cal[hi[1]] if hi[1] is not None else None,
                     "atl": rnd(lo[0], 6), "atld": cal[lo[1]] if lo[1] is not None else None, "since": cal[hist[0][1]] if hist else None,
                     "add": (m.get("added") or "")[:10], "pairs": m.get("pairs"), "t": m.get("theme")})
    lead = {"BTC": 0, "ETH": 1}
    rows.sort(key=lambda r: (lead.get(r["s"], 2) if r["id"] in ("1", "1027") else 2, r["r"] or 1e9))
    return rows[:limit]


def summary_row(sid, name, unit, cal, v, pct):
    i = last_valid(v)
    if i < 0:
        return None
    h = [x for x in v[:i + 1] if fin(x)]

    def ago(n):
        j = i - n
        return v[j] if j >= 0 and fin(v[j]) else None

    def chg(n):
        a = ago(n)
        if a is None:
            return None
        return rnd((v[i] / a - 1) * 100 if pct else v[i] - a, 4) if not pct or a > 0 else None
    return {"id": sid, "name": name, "unit": unit, "date": cal[i], "v": rnd(v[i], 6), "d30": chg(30), "d90": chg(90), "y": chg(365), "pct": pct,
            "rank": rnd(pct_rank(v[i], h), 3), "from": cal[next(q for q, x in enumerate(v) if fin(x))]}
