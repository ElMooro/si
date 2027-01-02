"""cd_build 1.0.0 - the crypto desk's joins (pure): fees and revenue by protocol and chain against what the coin costs, the coin screener,
and the one line each crypto tool says today."""
import math
from datetime import date, timedelta


def n(v):
    return v if isinstance(v, (int, float)) and not isinstance(v, bool) and math.isfinite(v) else None


def sig(v, k=5):
    v = n(v)
    return None if v is None else (float("%.*g" % (k, v)) if v else 0)


def r(v, k=4):
    v = n(v)
    return None if v is None else round(v, k)


# ---- fees and revenue ----
# the coin of a business whose parts carry none themselves (DefiLlama keeps it on the parent)
COIN = {"hyperliquid": "HYPE", "uniswap": "UNI", "lido": "LDO", "pump": "PUMP", "morpho": "MORPHO", "ethena": "ENA", "maker": "SKY", "sky": "SKY", "ether-fi": "ETHFI", "pancakeswap": "CAKE", "raydium": "RAY", "curve-finance": "CRV", "curve": "CRV", "meteora": "MET",
        "spark": "SPK", "justlend": "JST", "sushi": "SUSHI", "sushiswap": "SUSHI", "gmx": "GMX", "dydx": "DYDX", "jito": "JTO", "aerodrome": "AERO", "compound-finance": "COMP", "compound": "COMP", "pendle": "PENDLE", "synthetix": "SNX", "balancer": "BAL",
        "maple": "SYRUP", "maple-finance": "SYRUP", "virtuals-protocol": "VIRTUAL", "lighter": "LIT", "near-protocol": "NEAR", "aster": "ASTER", "edgex": "EDGE", "ondo-finance": "ONDO", "orca": "ORCA", "jupiter": "JUP", "kamino": "KMNO", "drift": "DRIFT", "frax-finance": "FRAX",
        "frax": "FRAX", "rocket-pool": "RPL", "eigenlayer": "EIGEN", "eigencloud": "EIGEN", "fluid": "FLUID", "venus": "XVS", "euler": "EUL", "quickswap": "QUICK", "trader-joe": "JOE", "lfj": "JOE", "velodrome": "VELO", "camelot": "GRAIL", "moonwell": "WELL", "sun": "SUN",
        "sunswap": "SUN", "sun-io": "SUN", "world-liberty-financial": "WLFI", "chainlink": "LINK", "ens": "ENS", "layerzero": "ZRO", "wormhole": "W", "across": "ACX", "1inch": "1INCH", "1inch-network": "1INCH", "cow-swap": "COW", "cowswap": "COW", "plume": "PLUME", "falcon-finance": "FF", "resolv": "RESOLV"}


def fee_groups(fees, revenue, holders, protocols, chains):
    """one row per business: versions of one protocol are added up under their parent, chains stand on their own"""
    by_id, parents = {}, {}
    for p in protocols:
        by_id[str(p.get("id"))] = p
        if p.get("parentProtocol"):
            parents.setdefault(p["parentProtocol"], []).append(p)
    cmc_chain = {}
    for c in chains:
        cmc_chain[(c.get("name") or "").lower()] = c
    out = {}

    def add(rows, k):
        for x in rows:
            pid = str(x.get("defillamaId") or x.get("id") or "")
            p = by_id.get(pid) or {}
            par = x.get("parentProtocol") or p.get("parentProtocol")
            chain = x.get("protocolType") == "chain" or x.get("category") in ("Chain",)
            gid = "chain:" + (x.get("name") or "").lower() if chain else par or "p:" + pid
            g = out.setdefault(gid, {"id": gid, "name": None, "kind": "chain" if chain else "app", "cat": x.get("category"), "cmc": None, "sym": None, "tvl": 0.0, "best": 0.0})
            for a, b in (("total24h", "d1"), ("total7d", "d7"), ("total30d", "d30"), ("total60dto30d", "p30"), ("total1y", "y1")):
                v = n(x.get(a))
                if v is not None:
                    g[k + "_" + b] = g.get(k + "_" + b, 0.0) + v
            m = n(x.get("total30d")) or 0
            if g["name"] is None or m > g["best"]:
                g["best"] = max(m, g["best"])
                g["cat"] = x.get("category") or g["cat"]
                g["name"] = x.get("displayName") or x.get("name") if not par or chain else nice(par)
            if chain:
                c = cmc_chain.get((x.get("name") or "").lower()) or {}
                g["cmc"], g["sym"], g["tvl"] = str(c.get("cmcId") or "") or g["cmc"], c.get("tokenSymbol") or g["sym"], n(c.get("tvl")) or 0.0
            for q in ([p] if p else []) + parents.get(par, []):
                if q.get("cmcId") and not g["cmc"]:
                    g["cmc"] = str(q["cmcId"])
                if q.get("symbol") not in (None, "-", "") and not g["sym"]:
                    g["sym"] = q["symbol"]
            if par and not chain:
                g["tvl"] = sum(n(q.get("tvl")) or 0 for q in parents.get(par, []))
                g["want"] = COIN.get(par.split("#")[-1])
            elif p and not chain:
                g["tvl"] = n(p.get("tvl")) or 0
    add(fees, "f")
    add(revenue, "r")
    add(holders, "h")
    return list(out.values())


def nice(par):
    s = (par or "").split("#")[-1].replace("-", " ").strip()
    return " ".join(w if w.isupper() else w[:1].upper() + w[1:] for w in s.split())


STABLE_ISSUER = {"Stablecoin Issuer", "Fiat-Backed Stablecoin", "Anchor BTC"}


def fees_doc(groups, coins, today):
    """coins: {cmc id: screener facts}; yearly figures are the last 30 days times 365/30"""
    k = 365.0 / 30
    rows = []
    by_sym = {}
    for i, c in sorted(coins.items(), key=lambda kv: -(kv[1].get("r") or 9e9)):   # the largest coin of a symbol wins
        by_sym[c["s"]] = i
    for g in groups:
        if g.get("want") in by_sym:
            g["cmc"] = by_sym[g["want"]]
        f30 = g.get("f_d30")
        if not f30 or f30 < 50000:
            continue
        c = coins.get(g.get("cmc") or "")
        mc = c and c.get("mc")
        x = {"id": g["id"], "n": g["name"], "kind": g["kind"], "cat": g["cat"], "s": c["s"] if c else None, "cmc": g.get("cmc") if c else None, "f30": sig(f30), "r30": sig(g.get("r_d30")), "h30": sig(g.get("h_d30")),
             "fy": sig(g.get("f_y1")), "ry": sig(g.get("r_y1")), "g30": r(f30 / g["f_p30"] - 1) if g.get("f_p30") else None, "gy": r(f30 * k / g["f_y1"] - 1) if g.get("f_y1") else None, "tvl": sig(g["tvl"]) or None,
             "mc": sig(mc), "pf": sig(mc / (f30 * k), 3) if mc else None, "ps": sig(mc / (g["r_d30"] * k), 3) if mc and g.get("r_d30") and g["r_d30"] > 0 else None,
             "hy": r(g["h_d30"] * k / mc) if mc and g.get("h_d30") and g["h_d30"] > 0 else None, "m3": c.get("m3") if c else None, "y1": c.get("y1") if c else None}
        rows.append(x)
    rows.sort(key=lambda x: -(x["f30"] or 0))
    apps, ch = [x for x in rows if x["kind"] == "app"], [x for x in rows if x["kind"] == "chain"]
    pay = [x for x in rows if x["hy"] and x["s"]]
    return {"as_of": today, "apps": apps[:300], "chains": ch[:80], "n": len(rows), "with_coin": sum(1 for x in rows if x["s"]),
            "total30": sig(sum(x["f30"] for x in apps)), "chain30": sig(sum(x["f30"] for x in ch)), "paying": sorted(pay, key=lambda x: -x["hy"])[:40]}


# ---- the screener ----
def facts(x, btc):
    """what a coin's own bars say: x = {"s","c","v"} of the coin bank, btc the same of Bitcoin (both end the same day)"""
    c = x["c"]
    m = len(c)
    o = {"days": m}
    if m < 30:
        return o
    hi = max(c)
    o["hi"] = r(c[-1] / hi - 1)
    w = c[-365:]
    pk, dd = w[0], 0.0
    for v in w:
        pk = max(pk, v)
        dd = min(dd, v / pk - 1)
    o["dd"] = r(dd)
    q = c[-91:]
    rr = [math.log(b / a) for a, b in zip(q, q[1:])]
    mu = sum(rr) / len(rr)
    o["vol"] = r(math.sqrt(sum((v - mu) ** 2 for v in rr) / max(1, len(rr) - 1) * 365), 3)
    b = btc["c"][-len(q):]
    if len(b) == len(q) and len(q) > 60:
        rb = [math.log(y / z) for z, y in zip(b, b[1:])]
        mb = sum(rb) / len(rb)
        vb = sum((v - mb) ** 2 for v in rb)
        o["beta"] = r(sum((p - mu) * (s - mb) for p, s in zip(rr, rb)) / vb, 2) if vb else None
    if m >= 200:
        o["t200"] = r(c[-1] / (sum(c[-200:]) / 200) - 1)
    o["up28"] = bool(m > 28 and c[-1] > c[-29])
    o["up91"] = bool(m > 91 and c[-1] > c[-92])
    return o


def flags(x):
    f = []
    if x.get("dil") is not None and x["dil"] >= .5:
        f.append("dilution")
    if x.get("hi") is not None and x["hi"] <= -.9:
        f.append("down90")
    if x.get("days") is not None and x["days"] < 365:
        f.append("new")
    if x.get("mc") and x.get("v") is not None and x["v"] / x["mc"] < .005:
        f.append("thin")
    if x.get("fund") is not None and x["fund"] >= 50:
        f.append("crowded")
    return f


def screener(board, venues, pressure, bank, share, feerows, spy, today):
    ven = {str(c["id"]): c for c in venues.get("coins") or []}
    prs = {c["s"]: c for c in pressure.get("coins") or []}
    fee = {}
    for x in feerows:   # a coin behind an app and a chain is judged on the larger of the two
        if x.get("cmc") and (x["f30"] or 0) > (fee.get(x["cmc"], {}).get("f30") or 0):
            fee[x["cmc"]] = x
    end = max((x["s"] + len(x["c"]) for x in bank["coins"].values()), default=0)
    live = {}
    for k, x in bank["coins"].items():
        if x["s"] + len(x["c"]) >= end - 1 and not share(k, x["s"]):
            live[k.split("#")[0]] = x
    btc = live["BTC"]
    rows = []
    for b in board.get("rows") or []:
        if b.get("k") in ("stable", "copy") or not b.get("mc"):
            continue
        v, p, f = ven.get(str(b["id"])) or {}, prs.get(b["s"]), fee.get(str(b["id"]))
        x = {"id": str(b["id"]), "s": b["s"], "n": b["n"], "r": b["r"], "p": b["p"], "mc": b["mc"], "v": b.get("v")}
        for a, z in (("d1", "1d"), ("d7", "7d"), ("m1", "30d"), ("m3", "90d"), ("y1", "1y")):
            u, q = n((b.get("u") or {}).get(z)), n((b.get("b") or {}).get(z))
            x[a] = r(u / 100) if u is not None else None
            if a in ("m3", "y1"):
                x["b" + a] = r(q / 100) if q is not None else None
        bar = live.get(b["s"])
        if bar and b.get("p") and .8 < bar["c"][-1] / b["p"] < 1.25:   # the same coin, not another one with the same letters
            x.update(facts(bar, btc))
        x["fund"], x["oi"], x["nv"] = r(v.get("fund"), 1), v.get("oi"), v.get("nv")
        x["oimc"] = r(v["oi"] / b["mc"]) if v.get("oi") else None
        if p and (p.get("30d") or {}).get("full"):
            x["buy"] = r((p["30d"].get("share") or 0) / 100 if abs(p["30d"].get("share") or 0) > 1 else p["30d"].get("share"), 4)
        fdv, sup, mx = n(b.get("fdv")), n(b.get("sup")), n(b.get("max"))
        x["dil"] = r(fdv / b["mc"] - 1) if fdv and b["mc"] and fdv > b["mc"] else (0.0 if fdv else None)
        if f:
            x["pf"], x["ps"], x["hy"], x["f30"] = f["pf"], f["ps"], f["hy"], f["f30"]
        x["fl"] = flags(x)
        rows.append({k: q for k, q in x.items() if q is not None and q != []})
    rows.sort(key=lambda x: x["r"])
    top = [x for x in rows if x["r"] <= 130][:100]
    up = lambda a: sum(1 for x in top if (x.get(a) or 0) > 0)  # noqa: E731
    return {"as_of": board.get("as_of") or today, "n": len(rows), "spy": spy, "rows": rows,
            "sum": {"top": len(top), "up7": up("d7"), "up30": up("m1"), "up1y": up("y1"), "over200": sum(1 for x in top if (x.get("t200") or -1) > 0), "with200": sum(1 for x in top if x.get("t200") is not None), "flagged": sum(1 for x in rows if len(x.get("fl") or []) >= 2)}}


def spy_row(rows):
    """the S&P 500's own moves over the same windows (dividends in)"""
    d = dict((a, b) for a, b in rows)
    ks = sorted(d)
    last = date.fromisoformat(ks[-1])

    def back(k):
        t = (last - timedelta(k)).isoformat()
        i = max(j for j, q in enumerate(ks[-900:]) if q <= t)
        return d[ks[-900:][i]]
    v = d[ks[-1]]
    w = [d[k] for k in ks[-252:]]
    pk, dd = w[0], 0
    for q in w:
        pk = max(pk, q)
        dd = min(dd, q / pk - 1)
    lr = [math.log(b / a) for a, b in zip(w[-64:], w[-63:])]
    mu = sum(lr) / len(lr)
    all_hi = max(d.values())
    return {"s": "SPY", "n": "S&P 500", "day": ks[-1], "d1": r(v / d[ks[-2]] - 1), "d7": r(v / back(7) - 1), "m1": r(v / back(30) - 1), "m3": r(v / back(90) - 1), "y1": r(v / back(365) - 1), "hi": r(v / all_hi - 1), "dd": r(dd),
            "vol": r(math.sqrt(sum((q - mu) ** 2 for q in lr) / (len(lr) - 1) * 252), 3), "t200": r(v / (sum(d[k] for k in ks[-200:]) / 200) - 1)}


# ---- today's line of every tool ----
def g(d, path, default=None):
    for k in path.split("."):
        if isinstance(d, dict):
            d = d.get(k)
        elif isinstance(d, list) and k.isdigit() and int(k) < len(d):
            d = d[int(k)]
        else:
            return default
    return default if d is None else d


def big(v):
    v = n(v)
    if v is None:
        return "–"
    a = abs(v)
    s = "-" if v < 0 else ""
    return s + ("$%.2fT" % (a / 1e12) if a >= 1e12 else "$%.0fB" % (a / 1e9) if a >= 1e10 else "$%.1fB" % (a / 1e9) if a >= 1e9 else "$%.0fM" % (a / 1e6) if a >= 1e6 else "$%.0fK" % (a / 1e3))


def pc(v, k=0, sign=False):
    v = n(v)
    return "–" if v is None else ("%+.*f%%" if sign else "%.*f%%") % (k, v)


SOON = set()   # pages still being built go in here, and out as each goes live


def lines(D):
    """D: {document name: document}; -> [{g group, href, n name, what, now today's line, at}]; a tool whose document is missing says so"""
    st, dm, mi, tr, se, tg = (D.get(k) or {} for k in ("strategies", "dominance", "miners", "transfers", "seasons", "together"))
    fe, sc, lq, ps, pr, vn, nr, tz, ef, ra, al = (D.get(k) or {} for k in ("fees", "screener", "liquidity", "positioning", "pressure", "venues", "narratives", "treasuries", "etf", "ratios", "alts"))
    v = st.get("vote") or {}
    btc1 = next((c for c in ps.get("coins") or [] if c.get("coin") == "BTC"), {})
    lt = btc1.get("latest") or {}
    ag = pr.get("agg") or {}
    cyc = g(ra, "cycle_bands", {})
    out = []

    def add(group, href, name, what, fn, src):
        if href in SOON:
            return
        try:
            t = fn()
        except Exception:  # noqa: BLE001
            t = None
        out.append({"g": group, "href": href, "n": name, "what": what, "now": t, "at": g(src, "generated_at") or g(src, "as_of")})
    add("Decide", "/crypto-strategies.html", "Strategies tested", "Which rules earned more or fell less than holding", lambda: "%d of %d trend rules are in Bitcoin" % (v["trend_in"], v["trend_n"]), st)
    add("Decide", "/crypto-cycle.html", "Cycle signals", "Every top and bottom indicator, with what followed each", lambda: "%d of %d bottom signals are on, %d of %d top signals" % (D["cycle"]["bottom"], D["cycle"]["n_bottom"], D["cycle"]["top"], D["cycle"]["n_top"]), D.get("cycle"))
    add("Decide", "/crypto-screener.html", "Coin screener", "Every coin ranked by return, risk, trend, funding and fees", lambda: "%d of the 100 largest are up over a year, %d are above their 200-day average" % (sc["sum"]["up1y"], sc["sum"]["over200"]), sc)
    add("Decide", "/crypto-strategies.html#s-mix", "How much Bitcoin beside the S&P 500", "1% to 50% in Bitcoin, tested since 2011", lambda: (lambda m: "5%% in Bitcoin: %s a year since 2018 against %s without" % (pc(m["s5"]["late"]["ann"] * 100, 1), pc(m["s0"]["late"]["ann"] * 100, 1)))({x["id"]: x for x in st["mixes"]}), st)
    add("Who owns crypto", "/crypto-dominance.html", "Dominance and altseason", "Bitcoin, stablecoins or the other coins", lambda: "Bitcoin %s, stablecoins %s, altseason index %d of 100" % (pc(dm["now"]["btc"]["v"], 1), pc(dm["now"]["stable"]["v"], 1), round(dm["now"]["alt"]["v"])), dm)
    add("Who owns crypto", "/crypto-holders.html", "Holders", "What holders paid, how long they've held, and who sells at a loss", lambda: "%d%% of coins are in profit; recent buyers are %s" % (round(D["holders"]["now"]["profit"]), pc(D["holders"]["now"]["sth_mvrv"] - 1, 0, True)), D.get("holders"))
    add("Who is selling", "/crypto-exchanges.html", "Exchanges", "Coins held on exchanges, signs of a run, and who trades most", lambda: "%s Bitcoin on exchanges, %+d in a month" % (format(D["cexs"]["now"]["btc"], ","), D["cexs"]["now"]["btc_m"]), D.get("cexs"))
    add("Who owns crypto", "/alts-vs-btc.html", "Altcoins against Bitcoin", "1,000 coins, breadth and ratios", lambda: al["read"], al)
    add("Who owns crypto", "/altseason.html", "Altseason checks", "Thirteen signs of an altseason, for and against", lambda: "Score %s of 100: %s" % (round(g(D["altseason"], "composite.score")), str(g(D["altseason"], "composite.phase")).replace("_", " ").lower()), D.get("altseason"))
    add("Who owns crypto", "/crypto-narratives.html", "Themes", "Which kinds of coins money moves into", lambda: "Best theme in a day: %s, %s" % (nr["hot"][0]["name"], pc(nr["hot"][0]["market_cap_change_24h"], 1, True)), nr)
    add("Who owns crypto", "/crypto-map.html", "Heat map", "The largest coins by size and move", lambda: "The largest coins, drawn by size", D.get("map"))
    add("Who is selling", "/crypto-miners.html", "Miners and exchange transfers", "Miners giving up, and coins sent to exchanges", lambda: "%s; %d huge day%s into exchanges in 30" % ("Miners are giving up" if mi["now"]["cap"] else "Miners are adding machines", tr["coins"]["BTC"]["count30"], "" if tr["coins"]["BTC"]["count30"] == 1 else "s"), mi)
    add("Who is selling", "/crypto-pressure.html", "Buying and selling pressure", "Coin by coin, who hits the market", lambda: "Bitcoin, 30 days: %s net %s" % (big(abs(ag["btc"]["net30"])), "bought" if ag["btc"]["net30"] > 0 else "sold"), pr)
    add("Who is selling", "/crypto-funds.html", "Funds and treasury companies", "Bitcoin and ether funds, and companies that hold coins", lambda: "Bitcoin funds: %s in a month, %s in a year" % tuple(big(D["funds"]["coins"]["BTC"][k] * 1e6) for k in ("m", "y")), D.get("funds"))
    add("Borrowing and bets", "/crypto-positioning.html", "Leverage and positioning", "Open bets, funding and crowding since 2020", lambda: "Open bets are %s of Bitcoin's value" % pc(lt["oi_to_mcap_pct"], 1), ps)
    add("Borrowing and bets", "/crypto-traders.html", "Big traders", "What the richest and best accounts hold, and the prices that wipe them out", lambda: "%d%% of the best earners' bets are on a rise" % round(D["whales"]["now"]["best"]), D.get("whales"))
    add("Borrowing and bets", "/crypto-funding.html", "Funding map", "What it costs to stay long, coin by coin and exchange by exchange", lambda: "%s a year across exchanges; sellers pay on %d of %d coins" % (pc(D["funding"]["total"], 1, True), D["funding"]["count"]["neg"], D["funding"]["count"]["n"]), D.get("funding"))
    add("Borrowing and bets", "/crypto-options.html", "Options desk", "Where the big option bets sit", lambda: D["options"]["line"], D.get("options"))
    add("Value", "/onchain.html", "On-chain value", "What holders paid, since 2010", lambda: "Bitcoin costs %.2f times what holders paid" % g(ra, "btc.mvrv"), ra)
    add("Value", "/btc-cycle.html", "Cycle bands", "Bitcoin against its long-run path", lambda: "Fair value on its long-run path: $%s" % format(round(g(cyc, "rainbow.fair_value")), ","), ra)
    add("Value", "/crypto-fees.html", "Fees and revenue", "What protocols and chains earn against what their coins cost", lambda: "Apps took in %s of fees in 30 days" % big(fe["total30"]), fe)
    add("Value", "/crypto-network.html", "Bitcoin network", "Mining power, pools, fees, use and lightning", lambda: "Mining power is %s in a year" % pc(D["network"]["now"]["hashrate_y"], 0, True), D.get("network"))
    add("Value", "/crypto-chains.html", "Chains and DeFi", "Money locked, trading, fees and stablecoins, chain by chain", lambda: "%s at work, %s in a year" % (big(D["chains"]["now"]["tvl"]), pc(D["chains"]["now"]["y"], 0, True)), D.get("chains"))
    add("Value", "/ether-desk.html", "Ether", "Staking, supply, queues and layer 2s", lambda: D["ether"]["line"], D.get("ether"))
    add("Value", "/crypto-seasons.html", "Seasons, halvings and falls", "Months, halving cycles and every big fall", lambda: "Day %s after the halving; %s under the high" % (format(se["halvings"]["today_day"], ","), pc(-100 * se["from_high"]["now"])), se)
    add("Risk and cash", "/crypto-together.html", "Moves together", "Bitcoin against stocks, gold, bonds and other coins", lambda: "With the S&P 500: %.2f" % next(a["now"] for a in tg["assets"] if a["id"] == "spy"), tg)
    add("Risk and cash", "/crypto-liquidity.html", "Crypto cash", "Stablecoins waiting on the side", lambda: "%s in stablecoins, %s in 30 days" % (big(g(lq, "stablecoin_supply.total_usd")), pc(g(lq, "stablecoin_supply.chg_30d_pct"), 1, True)), lq)
    add("Risk and cash", "/crypto-risk.html", "Dump risk", "How likely a big fall is, from what followed days like this", lambda: D["dump"]["line"], D.get("dump"))
    add("Risk and cash", "/crypto-yields.html", "Yields and hacks", "What dollars and coins earn against Treasury bills, and what gets stolen", lambda: "Lent dollars earn %.1f%%, Treasury bills %.1f%%" % (D["yields"]["avg"], D["yields"]["bill"]), D.get("yields"))
    add("Risk and cash", "/crypto-mood.html", "Mood and odds", "Fear and greed, attention, and what bettors expect", lambda: D["mood"]["line"], D.get("mood"))
    add("Find", "/crypto-stocks.html", "Crypto stocks", "Miners, exchanges and coin holders against Bitcoin", lambda: "%d of %d beat Bitcoin over a year" % (D["stocks"]["beat"], D["stocks"]["with_y"]), D.get("stocks"))
    add("Find", "/crypto-tools.html", "Buying tools", "A drip buying calculator, and whether CME gaps fill", lambda: "All at once beat weekly buying from %d of 100 starts in Bitcoin" % D["tools"]["drip"]["rows"][0]["won"], D.get("tools"))
    add("Find", "/crypto-buzz.html", "Buzz and builders", "What people talk about, and which projects still write code", lambda: "Most mentioned: %s" % ", ".join(r["id"] for r in D["buzz"]["rows"][:3]), D.get("buzz"))
    add("Find", "/crypto-opportunities.html", "Volume surges", "Coins with unusual trading", lambda: "%d coins with a volume surge" % g(D["opps"], "summary.n_volume_surge"), D.get("opps"))
    add("Find", "/dex.html", "New coins on exchanges without a middleman", "Fresh pools; most of these coins fail", lambda: "Fresh pools and their dangers", D.get("dex"))
    return out
