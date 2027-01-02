"""Pure scoring for the every-asset side of justhodl-smart-money-footprints: every ETF, and every asset market (gold,
silver, the other metals, energy, farm goods, stock indexes, Treasuries, currencies, crypto, volatility), plus ETF
inflows and outflows and leverage.

ETF legs (each -1..+1, +1 heavy buying):
  tape      the campaign scan's tape accumulation read of the fund itself
  flows     creations and redemptions: 60% the last 20 sessions as a share of the fund (/5%), 40% the last 5 (/2%)
  inst13f   every 13F filer's holding of the fund, quarter on quarter (as for a stock)
  funds     every N-PORT fund's holding of the fund (as for a stock)
  short     the change in the fund's reported short interest (as for a stock)

Market legs:
  positioning  CFTC Commitments of Traders: the change in the net position of the big outside money (managed money in
               commodities; asset managers 60% and hedge funds 40% in financial futures) as a share of open interest,
               65% over 4 weeks (/5%), 35% over 13 weeks (/10%)
  flows        money into and out of the market's own unleveraged ETFs: 60% 20 sessions (/3% of their assets),
               40% 5 sessions (/1%)
  tape         the asset-weighted tape accumulation read of those ETFs
  inst13f      13F managers' net buying of those ETFs over the quarter as a share of the holding (/5%)
  exchange     crypto only: coins moved onto exchanges over 30 days, as a percentile of history (heavy inflow is
               selling, heavy outflow is accumulation)

Leveraged and inverse funds are never scored: their flows are shown as leveraged bets, bull against bear.
"""
from __future__ import annotations

import re

import fp_build as B

ETF_WEIGHTS = {"tape": 0.30, "flows": 0.35, "inst13f": 0.15, "funds": 0.05, "short": 0.15}
ETF_LEGS = tuple(ETF_WEIGHTS)
ETF_LABELS = {"tape": "Tape accumulation", "flows": "Creations and redemptions", "inst13f": "13F managers", "funds": "Mutual funds (N-PORT)", "short": "Short interest"}
ETF_MIN_LEGS = 2

MKT_WEIGHTS = {"positioning": 0.35, "flows": 0.30, "tape": 0.20, "inst13f": 0.15, "exchange": 0.20}
MKT_LEGS = tuple(MKT_WEIGHTS)
MKT_LABELS = {"positioning": "Futures positioning (CFTC)", "flows": "ETF inflows and outflows", "tape": "Tape accumulation of its ETFs",
              "inst13f": "13F managers in its ETFs", "exchange": "Coins moved to or from exchanges"}
MKT_MIN_LEGS = 2

BEAR = re.compile(r"(\bshort\b|\bbear\b|\binverse\b|ultrashort|-\s?\d(\.\d+)?\s?x\b|\bdecline\b)", re.I)

CLASSES = [("metals", "Gold, silver and metals"), ("energy", "Energy"), ("farm", "Farm goods"), ("commodities", "Broad commodities"),
           ("crypto", "Crypto"), ("stocks", "Stock indexes"), ("bonds", "Bonds and rates"), ("currencies", "Currencies"),
           ("volatility", "Volatility"), ("real_estate", "Real estate")]

# id, name, class, futures (CFTC tickers, first found is used), the ETF selector: (cls, cat, focus) exact values (None = any)
# and an optional name pattern every fund must match, and a name pattern that rules a fund out
MARKETS = [
    ("gold", "Gold", "metals", ["GC"], ("Commodities", "Precious Metals", "Gold"), None, None),
    ("silver", "Silver", "metals", ["SI"], ("Commodities", "Precious Metals", "Silver"), None, None),
    ("platinum", "Platinum", "metals", ["PL"], ("Commodities", "Precious Metals", "Platinum"), None, None),
    ("palladium", "Palladium", "metals", ["PA"], ("Commodities", "Precious Metals", "Palladium"), None, None),
    ("precious", "Precious metals basket", "metals", [], ("Commodities", "Precious Metals", "Broad Precious Metals"), None, None),
    ("copper", "Copper", "metals", ["HG"], ("Commodities", "Industrial Metals", "Copper"), None, None),
    ("industrial", "Industrial metals basket", "metals", [], ("Commodities", "Industrial Metals", "Broad Industrials"), None, None),
    ("gold_miners", "Gold miners", "metals", [], ("Equity", None, None), r"gold miner|junior gold|gold explor", None),
    ("silver_miners", "Silver miners", "metals", [], ("Equity", None, None), r"silver miner", None),
    ("crude", "Crude oil", "energy", ["CL", "BZ"], ("Commodities", "Energy", "Crude Oil"), None, None),
    ("natgas", "Natural gas", "energy", ["NG"], ("Commodities", "Energy", "Natural Gas"), None, None),
    ("gasoline", "Gasoline", "energy", ["RB"], ("Commodities", "Energy", "Gasoline"), None, None),
    ("heating_oil", "Heating oil", "energy", ["HO"], None, None, None),
    ("corn", "Corn", "farm", ["ZC"], ("Commodities", "Agriculture", "Corn"), None, None),
    ("soybeans", "Soybeans", "farm", ["ZS"], ("Commodities", "Agriculture", None), r"soybean", None),
    ("wheat", "Wheat", "farm", ["ZW", "KE"], ("Commodities", "Agriculture", "Wheat"), None, None),
    ("sugar", "Sugar", "farm", ["SB"], ("Commodities", "Agriculture", "Sugar"), None, None),
    ("coffee", "Coffee", "farm", ["KC"], None, None, None),
    ("cocoa", "Cocoa", "farm", ["CC"], None, None, None),
    ("cotton", "Cotton", "farm", ["CT"], None, None, None),
    ("cattle", "Live cattle", "farm", ["LE"], None, None, None),
    ("hogs", "Lean hogs", "farm", ["HE"], None, None, None),
    ("farm_basket", "Farm goods basket", "farm", [], ("Commodities", "Agriculture", "Broad Agriculture"), None, None),
    ("broad_commodities", "Broad commodities", "commodities", [], ("Commodities", "Broad Commodities", None), None, None),
    ("bitcoin", "Bitcoin", "crypto", ["BTC", "MBT"], ("Currency", "Alternative Currency", "Cryptocurrency"), r"bitcoin|\bbtc\b", r"ether|solana|xrp|income|option|covered|strategy|yield|premium|bitcoin miner"),
    ("ether", "Ether", "crypto", ["ETH", "MET"], ("Currency", "Alternative Currency", "Cryptocurrency"), r"ether|\beth\b", r"bitcoin|solana|xrp|income|option|covered|yield|premium|staking strategy"),
    ("solana", "Solana", "crypto", ["SOL"], ("Currency", "Alternative Currency", "Cryptocurrency"), r"solana|\bsol\b", r"bitcoin|ether|xrp|income|option|covered|yield|premium"),
    ("xrp", "XRP", "crypto", ["XRP"], ("Currency", "Alternative Currency", "Cryptocurrency"), r"\bxrp\b", r"bitcoin|ether|solana|income|option|covered|yield|premium"),
    ("crypto_stocks", "Crypto stocks", "crypto", [], ("Equity", None, None), r"blockchain|crypto|bitcoin miner|digital asset", None),
    ("sp500", "S&P 500", "stocks", ["ES"], ("Equity", None, None), r"s&p 500|s&p500|sp 500", r"equal weight|growth|value|dividend|buffer|option|income|covered|premium|esg|sustain|momentum|low vol|quality|ex-|high beta|top 50|sector|enhanced|hedged|futures|managed|equal"),
    ("nasdaq", "Nasdaq 100", "stocks", ["NQ"], ("Equity", None, None), r"nasdaq[- ]?100|\bqqq\b|invesco qqq", r"income|option|covered|premium|buffer|equal"),
    ("russell", "Russell 2000", "stocks", ["RTY"], ("Equity", None, None), r"russell 2000", r"growth|value|income|option|covered|buffer"),
    ("dow", "Dow Jones", "stocks", ["YM"], ("Equity", None, None), r"\bdow\b|dow jones industrial", r"income|option|covered|buffer"),
    ("total_us", "Whole US market", "stocks", [], ("Equity", None, None), r"total (stock )?market|total us", r"international|world|ex-us|bond"),
    ("emerging", "Emerging markets", "stocks", ["MME"], ("Equity", None, None), r"emerging market", r"bond|debt|income|small"),
    ("developed", "Developed markets outside the US", "stocks", ["MFS"], ("Equity", None, None), r"\beafe\b|developed market|ex-us|international equity", r"bond|debt|small|emerging"),
    ("tbills", "Treasury bills and cash", "bonds", ["SR3", "ZQ"], ("Fixed Income", "U.S. Government", "Treasury"), r"bill|0-3 month|0-1 year|ultra short|1-3 month", None),
    ("ust_2y", "Short Treasuries (2-year)", "bonds", ["ZT"], ("Fixed Income", "U.S. Government", "Treasury"), r"1-3 year|short treasury|short-term treasury|0-5 year", r"bill|month"),
    ("ust_10y", "10-year Treasuries", "bonds", ["ZN", "TN"], ("Fixed Income", "U.S. Government", "Treasury"), r"7-10 year|intermediate", None),
    ("ust_30y", "Long Treasuries (30-year)", "bonds", ["ZB", "UB"], ("Fixed Income", "U.S. Government", "Treasury"), r"20\+|long[- ]term treasury|25\+|long treasury|extended duration", None),
    ("tips", "Inflation-protected Treasuries", "bonds", [], ("Fixed Income", "U.S. Government", "TIPS"), None, None),
    ("ig_credit", "Investment-grade corporate bonds", "bonds", [], ("Fixed Income", "Corporate", "Investment Grade"), None, None),
    ("hy_credit", "High-yield corporate bonds", "bonds", [], ("Fixed Income", "Corporate", "High Yield"), None, None),
    ("loans", "Leveraged loans and CLOs", "bonds", [], ("Fixed Income", "Corporate", None), r"loan|clo", None),
    ("munis", "Municipal bonds", "bonds", [], ("Fixed Income", "Municipals", None), None, None),
    ("mbs", "Mortgage bonds", "bonds", [], ("Fixed Income", "U.S. Government", "Agency MBS"), None, None),
    ("em_debt", "Emerging market bonds", "bonds", [], ("Fixed Income", "Sovereign", None), None, None),
    ("dollar", "US dollar", "currencies", ["DX"], ("Currency", "Basket", None), r"dollar.*bull|bullish|\busd\b|dollar index", r"bear"),
    ("euro", "Euro", "currencies", ["6E"], ("Currency", "Euro", None), None, None),
    ("yen", "Japanese yen", "currencies", ["6J"], ("Currency", "Japanese Yen", None), None, None),
    ("pound", "British pound", "currencies", ["6B"], ("Currency", "Pound Sterling", None), None, None),
    ("franc", "Swiss franc", "currencies", ["6S"], ("Currency", "Swiss Franc", None), None, None),
    ("aussie", "Australian dollar", "currencies", ["6A"], ("Currency", "Australian Dollar", None), None, None),
    ("loonie", "Canadian dollar", "currencies", ["6C"], ("Currency", "Canadian Dollar", None), None, None),
    ("peso", "Mexican peso", "currencies", ["6M"], None, None, None),
    ("vix", "Volatility (VIX)", "volatility", ["VX"], ("Multi Asset", "Absolute Returns", "Volatility"), None, None),
    ("reits", "Real estate (REITs)", "real_estate", [], ("Real Estate", "Sector", None), None, None),
]

FINANCIAL_CLS = ("eq", "ust", "stir", "fx", "crypto", "vol", "emis", "other")


def num(v):
    return B.num(v)


def clamp(x, lo=-1.0, hi=1.0):
    return B.clamp(x, lo, hi)


def is_bear(name):
    return bool(BEAR.search(str(name or "")))


def blend(legs, weights, min_legs):
    out = {"legs": legs, "n_legs": len(legs), "score": None, "verdict": None,
           "buying": sorted(k for k, v in legs.items() if v["s"] >= B.AGREE), "selling": sorted(k for k, v in legs.items() if v["s"] <= -B.AGREE)}
    if len(legs) >= min_legs:
        w = sum(weights[k] for k in legs)
        out["score"] = round(100.0 * sum(weights[k] * legs[k]["s"] for k in legs) / w, 1)
        out["verdict"] = B.band(out["score"])
    return out


def _leg(legs, name, got):
    if got is not None and got[0] is not None:
        legs[name] = {"s": B.r(got[0]), "why": got[1]}


# ------------------------------------------------------------------------------------------------------------- ETFs
def leg_flows(f):
    p20, p5 = num((f or {}).get("p20")), num((f or {}).get("p5"))
    if p20 is None and p5 is None:
        return None
    parts, w = 0.0, 0.0
    if p20 is not None:
        parts += 0.6 * clamp(p20 / 5.0)
        w += 0.6
    if p5 is not None:
        parts += 0.4 * clamp(p5 / 2.0)
        w += 0.4
    w20, w5 = num(f.get("w20")), num(f.get("w5"))
    why = "money %s: %s over 20 sessions (%s), %s over 5" % ("in" if (w20 or 0) >= 0 else "out", B.usd(abs(w20 or 0)) if w20 is not None else "n/a",
                                                          "n/a" if p20 is None else "%+.2f%% of the fund" % p20, "n/a" if w5 is None else ("+" if w5 >= 0 else "-") + B.usd(abs(w5)))
    return clamp(parts / w), why


def etf_footprint(x):
    """x: the fund's inputs: tape (tape row), fund (ETF universe row), inst13f, funds (N-PORT), short."""
    legs = {}
    _leg(legs, "tape", B.leg_tape(x.get("tape")))
    _leg(legs, "flows", leg_flows(x.get("fund")))
    _leg(legs, "inst13f", B.leg_inst13f(x.get("inst13f")))
    _leg(legs, "funds", B.leg_funds(x.get("funds")))
    _leg(legs, "short", B.leg_short(x.get("short")))
    return blend(legs, ETF_WEIGHTS, ETF_MIN_LEGS)


# ------------------------------------------------------------------------------------------------------------- markets
def select_funds(funds, spec, must, never):
    """The market's ETFs from the ETF universe rows: (unleveraged, leveraged bull, leveraged or inverse bear)."""
    if not spec:
        return [], [], []
    cls, cat, focus = spec
    m, n = (re.compile(must, re.I) if must else None), (re.compile(never, re.I) if never else None)
    plain, bull, bear = [], [], []
    for f in funds:
        if cls and f.get("cls") != cls:
            continue
        if cat and f.get("cat") != cat:
            continue
        if focus and f.get("focus") != focus:
            continue
        name = str(f.get("name") or "")
        if m and not m.search(name):
            continue
        if n and n.search(name):
            continue
        if is_bear(name):
            bear.append(f)
        elif f.get("lev"):
            bull.append(f)
        else:
            plain.append(f)
    return plain, bull, bear


def cot_group_leg(g, key):
    x = (g or {}).get(key) or {}
    d4, d13 = num(x.get("d4_pct")), num(x.get("d13_pct"))
    if d4 is None and d13 is None:
        return None
    parts, w = 0.0, 0.0
    if d4 is not None:
        parts += 0.65 * clamp(d4 / 5.0)
        w += 0.65
    if d13 is not None:
        parts += 0.35 * clamp(d13 / 10.0)
        w += 0.35
    return clamp(parts / w), x


def leg_positioning(m):
    """m: one market of the COT desk. Commodities read managed money; financial futures asset managers and hedge funds."""
    if not m:
        return None
    g = m.get("g") or {}
    if "mm" in g:
        got = cot_group_leg(g, "mm")
        if not got:
            return None
        s, x = got
        p = (x.get("p") or {}).get("3y")
        why = "managed money %s %s contracts net, %+.1f%% of open interest in 4 weeks%s (week of %s)" % (
            "long" if (num(x.get("net")) or 0) >= 0 else "short", "{:,.0f}".format(abs(num(x.get("net")) or 0)), num(x.get("d4_pct")) or 0,
            "" if p is None else ", 3-year percentile %.0f" % p, m.get("date"))
        return s, why
    am, lf = cot_group_leg(g, "am"), cot_group_leg(g, "lf")
    if not am and not lf:
        return None
    if am and lf:
        s = 0.6 * am[0] + 0.4 * lf[0]
    else:
        s = (am or lf)[0]
    bits = []
    for label, got in (("asset managers", am), ("hedge funds", lf)):
        if got:
            x = got[1]
            bits.append("%s %s %s net (%+.1f%% of open interest in 4 weeks)" % (label, "long" if (num(x.get("net")) or 0) >= 0 else "short",
                                                                              "{:,.0f}".format(abs(num(x.get("net")) or 0)), num(x.get("d4_pct")) or 0))
    return clamp(s), "; ".join(bits) + " (week of %s)" % m.get("date")


def fresh(funds):
    """ETF universe rows without the flows of funds whose share count stopped coming. Vanguard's came from ETF Global until 2026-12-09, and that
    week's $17B into VOO stood as "the last five sessions" until January."""
    gone = ("w1", "w5", "w20", "w60", "p5", "p20", "run")
    return {t: f if f.get("current", True) else {**f, **{k: None for k in gone if k in f}} for t, f in funds.items()}


def sum_flows(plain):
    aum = sum(num(f.get("aum")) or 0 for f in plain)
    w5 = sum(num(f.get("w5")) or 0 for f in plain)
    w20 = sum(num(f.get("w20")) or 0 for f in plain)
    w1 = sum(num(f.get("w1")) or 0 for f in plain)
    w60 = sum(num(f.get("w60")) or 0 for f in plain if f.get("w60") is not None)
    read = sum(num(f.get("aum")) or 0 for f in plain if num(f.get("w20")) is not None or num(f.get("w5")) is not None)
    return {"aum": aum, "read": read, "w1": w1, "w5": w5, "w20": w20, "w60": w60}


def leg_market_flows(tot):
    aum = tot.get("read", tot.get("aum")) or 0                            # only the funds whose flows are of this week
    if aum <= 0:
        return None
    p20, p5 = 100.0 * tot["w20"] / aum, 100.0 * tot["w5"] / aum
    s = clamp(0.6 * clamp(p20 / 3.0) + 0.4 * clamp(p5 / 1.0))
    why = "its ETFs took %s%s over 20 sessions (%+.2f%% of %s), %s%s over 5" % ("+" if tot["w20"] >= 0 else "-", B.usd(abs(tot["w20"])), p20, B.usd(aum),
                                                                               "+" if tot["w5"] >= 0 else "-", B.usd(abs(tot["w5"])))
    return s, why


def leg_market_tape(plain, tape):
    num_, den, n = 0.0, 0.0, 0
    acc = dist = 0
    for f in plain:
        t = tape.get(f.get("t"))
        sc, aum = num((t or {}).get("score")), num(f.get("aum")) or 0
        if sc is None or aum <= 0:
            continue
        num_ += sc * aum
        den += aum
        n += 1
        acc += sc >= 20
        dist += sc <= -20
    if not den:
        return None
    s = num_ / den
    return clamp(s / 100.0), "tape read %+.0f across %d of its ETFs by size (%d under accumulation, %d under distribution)" % (s, n, acc, dist)


def leg_market_13f(plain, inst):
    net, val, n = 0.0, 0.0, 0
    for f in plain:
        x = inst.get(f.get("t"))
        a, v = num((x or {}).get("net")), num((x or {}).get("val"))
        if a is None or not v:
            continue
        net += a
        val += v
        n += 1
    if not val:
        return None
    share = net / val
    return clamp(share / 0.05), "13F managers net %s %s of %d of its ETFs over the quarter (%+.1f%% of their holding)" % (
        "bought" if net >= 0 else "sold", B.usd(abs(net)), n, 100 * share)


def leg_exchange(x):
    p = num((x or {}).get("cum_30d_pctile"))
    if p is None:
        return None
    cum = num(x.get("cum_30d"))
    s = clamp((50.0 - p) / 40.0)
    why = "%s coins %s exchanges over 30 days (%.0fth percentile of inflows; %s)" % (
        "{:,.0f}".format(abs(cum or 0)), "onto" if (cum or 0) >= 0 else "off", p, str(x.get("regime") or "").lower())
    return s, why


def leveraged(bull, bear):
    return {"bull_n": len(bull), "bear_n": len(bear),
            "bull_aum": sum(num(f.get("aum")) or 0 for f in bull), "bear_aum": sum(num(f.get("aum")) or 0 for f in bear),
            "bull_w5": sum(num(f.get("w5")) or 0 for f in bull), "bear_w5": sum(num(f.get("w5")) or 0 for f in bear),
            "bull_w20": sum(num(f.get("w20")) or 0 for f in bull), "bear_w20": sum(num(f.get("w20")) or 0 for f in bear),
            "bull_funds": [f.get("t") for f in sorted(bull, key=lambda f: -(num(f.get("aum")) or 0))[:6]],
            "bear_funds": [f.get("t") for f in sorted(bear, key=lambda f: -(num(f.get("aum")) or 0))[:6]]}


def cot_detail(m):
    if not m:
        return None
    g = m.get("g") or {}
    out = {"t": m.get("t"), "name": m.get("name"), "date": m.get("date"), "oi": m.get("oi"), "groups": {}}
    for key, label in (("mm", "Managed money"), ("pm", "Producers and users"), ("sw", "Swap dealers"), ("am", "Asset managers"),
                       ("lf", "Hedge funds"), ("dl", "Dealers"), ("nr", "Small traders")):
        x = g.get(key)
        if x:
            out["groups"][key] = {"label": label, "net": x.get("net"), "pct": x.get("pct"), "d1": x.get("d1"), "d4": x.get("d4"), "d4_pct": x.get("d4_pct"),
                                  "p3y": (x.get("p") or {}).get("3y"), "usd": x.get("usd")}
    px = m.get("px") or {}
    out["price"] = {k: px.get(k) for k in ("last", "chg1w", "chg4w", "regime_1w", "regime_4w")}
    return out


def market_rows(funds, tape, inst, cot_by_t, crypto_x):
    rows = []
    for mid, name, cls, fut, spec, must, never in MARKETS:
        plain, bull, bear = select_funds(funds, spec, must, never)
        cm = next((cot_by_t[t] for t in fut if t in cot_by_t), None)
        tot = sum_flows(plain)
        legs = {}
        _leg(legs, "positioning", leg_positioning(cm))
        _leg(legs, "flows", leg_market_flows(tot))
        _leg(legs, "tape", leg_market_tape(plain, tape))
        _leg(legs, "inst13f", leg_market_13f(plain, inst))
        if mid in ("bitcoin", "ether"):
            _leg(legs, "exchange", leg_exchange(crypto_x.get("btc" if mid == "bitcoin" else "eth")))
        fp = blend(legs, MKT_WEIGHTS, MKT_MIN_LEGS)
        etfs = sorted(plain, key=lambda f: -(num(f.get("aum")) or 0))
        rows.append({"id": mid, "name": name, "cls": cls, "score": fp["score"], "verdict": fp["verdict"], "n_legs": fp["n_legs"],
                     "buying": fp["buying"], "selling": fp["selling"], "legs": fp["legs"],
                     "etfs_n": len(plain), "etfs": [{"t": f.get("t"), "name": f.get("name"), "aum": f.get("aum"), "w5": f.get("w5"), "w20": f.get("w20"),
                                                    "p20": f.get("p20"), "tape": (tape.get(f.get("t")) or {}).get("score")} for f in etfs[:8]],
                     "flows": tot, "leveraged": leveraged(bull, bear), "cot": cot_detail(cm)})
    return rows


def class_view(markets, funds, tape):
    out = []
    for cid, label in CLASSES:
        ms = [m for m in markets if m["cls"] == cid and m["score"] is not None]
        if not ms and not any(m["cls"] == cid for m in markets):
            continue
        sc = [m["score"] for m in ms]
        out.append({"id": cid, "label": label, "markets": len([m for m in markets if m["cls"] == cid]), "scored": len(ms),
                    "mean": round(sum(sc) / len(sc), 1) if sc else None,
                    "buying": sum(1 for s in sc if s >= 15), "selling": sum(1 for s in sc if s <= -15),
                    "top": max(ms, key=lambda m: m["score"])["name"] if ms else None, "bottom": min(ms, key=lambda m: m["score"])["name"] if ms else None})
    return out


def flows_by_category(funds, tape):
    agg = {}
    for f in funds:
        if f.get("lev") or is_bear(f.get("name")):
            continue
        k = (f.get("cls") or "Other", f.get("cat") or "Other")
        a = agg.setdefault(k, {"cls": k[0], "cat": k[1], "n": 0, "aum": 0.0, "aum_flows": 0.0, "w1": 0.0, "w5": 0.0, "w20": 0.0, "w60": 0.0, "acc": 0, "dist": 0, "read": 0})
        a["n"] += 1
        a["aum"] += num(f.get("aum")) or 0
        a["aum_flows"] += 0 if num(f.get("w20")) is None else num(f.get("aum")) or 0     # the part of it whose flows are known
        for w in ("w1", "w5", "w20", "w60"):
            a[w] += num(f.get(w)) or 0
        t = tape.get(f.get("t"))
        if t and num(t.get("score")) is not None and (num(f.get("aum")) or 0) >= 1e8:
            a["read"] += 1
            a["acc"] += num(t["score"]) >= 20
            a["dist"] += num(t["score"]) <= -20
    res = []
    for a in agg.values():
        a["p20"] = round(100.0 * a["w20"] / a["aum_flows"], 2) if a["aum_flows"] else None
        res.append(a)
    return sorted(res, key=lambda a: -a["aum"])


def flows_by_class(cats):
    agg = {}
    for c in cats:
        a = agg.setdefault(c["cls"], {"cls": c["cls"], "n": 0, "aum": 0.0, "aum_flows": 0.0, "w1": 0.0, "w5": 0.0, "w20": 0.0, "w60": 0.0})
        for k in ("n", "aum", "aum_flows", "w1", "w5", "w20", "w60"):
            a[k] += c[k]
    res = []
    for a in agg.values():
        a["p20"] = round(100.0 * a["w20"] / a["aum_flows"], 2) if a["aum_flows"] else None
        res.append(a)
    return sorted(res, key=lambda a: -a["aum"])


def leveraged_bets(funds):
    """Bull against bear leveraged and inverse funds, by class."""
    agg = {}
    for f in funds:
        bear = is_bear(f.get("name"))
        if not f.get("lev") and not bear:
            continue
        cls = f.get("cls") or "Other"
        if cls == "Currency" and f.get("focus") == "Cryptocurrency":
            cls = "Crypto"
        a = agg.setdefault(cls, {"cls": cls, "bull_n": 0, "bear_n": 0, "bull_aum": 0.0, "bear_aum": 0.0, "bull_w5": 0.0, "bear_w5": 0.0, "bull_w20": 0.0, "bear_w20": 0.0})
        side = "bear" if bear else "bull"
        a[side + "_n"] += 1
        a[side + "_aum"] += num(f.get("aum")) or 0
        a[side + "_w5"] += num(f.get("w5")) or 0
        a[side + "_w20"] += num(f.get("w20")) or 0
    return sorted(agg.values(), key=lambda a: -(a["bull_aum"] + a["bear_aum"]))


# ------------------------------------------------------------------------------------------------------------- tables
ETF_COLS = ["t", "n", "cls", "cat", "focus", "lev", "bear", "aum", "score", "verdict", "n_legs", "n_buy", "n_sell"] + ["s_" + k for k in ETF_LEGS] + \
           ["tape", "d21", "w1", "w5", "w20", "w60", "p5", "p20", "inst_net", "inst_dh", "fund_net", "si_chg", "px"]
FLOW_BOARD_ROWS = 25
FLOW_PCT_MIN_AUM = 2.5e8
STALE_DAYS_NOTE = 7


def etf_rows(funds, tape, inst, nport, book):
    """Every ETF of the universe (and every ETF the tape reads that the universe lacks): (row, detail)."""
    out = []
    seen = set()
    names = list(funds) + [t for t, x in tape.items() if x.get("kind") == "etf" and t not in funds]
    for t in names:
        if t in seen:
            continue
        seen.add(t)
        f = funds.get(t) or {}
        bk = book.get(t) or {}
        name = f.get("name") or bk.get("name")
        x = {"tape": tape.get(t), "fund": f or None, "inst13f": inst.get(t), "funds": nport.get(t),
             "short": {"si": bk.get("short_interest"), "si_prev": bk.get("prev_short_interest"), "spf": bk.get("short_pct_float")}}
        fp = etf_footprint(x)
        if fp["score"] is None:
            continue
        tp, i, fu = x["tape"] or {}, x["inst13f"] or {}, x["funds"] or {}
        si, sip = num(bk.get("short_interest")), num(bk.get("prev_short_interest"))
        h, hb = num(i.get("h")), num(i.get("hb"))
        bear = is_bear(name)
        row = {"t": t, "n": name, "cls": f.get("cls"), "cat": f.get("cat"), "focus": f.get("focus"), "lev": bool(f.get("lev")) or None, "bear": bear or None,
               "aum": num(f.get("aum")) or num(bk.get("mcap")), "score": fp["score"], "verdict": fp["verdict"], "n_legs": fp["n_legs"],
               "n_buy": len(fp["buying"]), "n_sell": len(fp["selling"]), "tape": tp.get("score"), "d21": tp.get("delta_21"),
               "w1": f.get("w1"), "w5": f.get("w5"), "w20": f.get("w20"), "w60": f.get("w60"), "p5": f.get("p5"), "p20": f.get("p20"),
               "inst_net": i.get("net"), "inst_dh": None if h is None or hb is None else h - hb, "fund_net": fu.get("net"),
               "si_chg": None if not si or not sip else round(100 * (si / sip - 1), 1), "px": tp.get("px")}
        for k in ETF_LEGS:
            row["s_" + k] = (fp["legs"].get(k) or {}).get("s")
        detail = {"kind": "etf", "legs": {k: dict(v, label=ETF_LABELS[k], weight=ETF_WEIGHTS[k]) for k, v in fp["legs"].items()},
                  "buying": fp["buying"], "selling": fp["selling"],
                  "fund": {k: f.get(k) for k in ("issuer", "cls", "cat", "focus", "region", "lev", "active", "aum", "shares", "as_of", "w1", "w5", "w20", "w60", "p5", "p20", "run", "days", "fee", "n_hold")} if f else None,
                  "short": {"shares": si, "before": sip, "pct_float": bk.get("short_pct_float")},
                  "tape_detail": {k: tp.get(k) for k in ("score", "grade", "label", "cmf21", "cmf63", "ud50", "obv63", "acc_days", "dist_days", "delta_21", "date")} if tp else None,
                  "leveraged": bool(f.get("lev")), "inverse": bear}
        out.append((row, detail))
    return out


def flow_boards(funds):
    plain = [f for f in funds.values() if not f.get("lev") and not is_bear(f.get("name"))]
    lev = [f for f in funds.values() if f.get("lev") or is_bear(f.get("name"))]

    def pick(rows, key, rev, keep=None, n=FLOW_BOARD_ROWS):
        rows = [f for f in rows if num(f.get(key)) is not None and (keep is None or keep(f))]
        rows = sorted(rows, key=lambda f: num(f[key]), reverse=rev)[:n]
        return [{"t": f.get("t"), "n": f.get("name"), "cls": f.get("cls"), "focus": f.get("focus"), "aum": f.get("aum"), "w5": f.get("w5"),
                 "w20": f.get("w20"), "p20": f.get("p20"), "lev": bool(f.get("lev")) or None, "bear": is_bear(f.get("name")) or None} for f in rows]
    big = lambda f: (num(f.get("aum")) or 0) >= FLOW_PCT_MIN_AUM  # noqa: E731
    return {"in_5d": pick(plain, "w5", True, lambda f: num(f["w5"]) > 0), "out_5d": pick(plain, "w5", False, lambda f: num(f["w5"]) < 0),
            "in_20d": pick(plain, "w20", True, lambda f: num(f["w20"]) > 0), "out_20d": pick(plain, "w20", False, lambda f: num(f["w20"]) < 0),
            "in_20d_pct": pick(plain, "p20", True, lambda f: big(f) and num(f["p20"]) > 0), "out_20d_pct": pick(plain, "p20", False, lambda f: big(f) and num(f["p20"]) < 0),
            "lev_in_20d": pick(lev, "w20", True, lambda f: num(f["w20"]) > 0, 15), "lev_out_20d": pick(lev, "w20", False, lambda f: num(f["w20"]) < 0, 15)}


def _age(iso, now):
    from datetime import datetime, timezone
    try:
        t = datetime.fromisoformat(str(iso).replace("Z", "+00:00"))
    except (TypeError, ValueError):
        return None
    if t.tzinfo is None:
        t = t.replace(tzinfo=timezone.utc)
    return round((now - t).total_seconds() / 86400.0, 1)


def leverage_panel(lev, cot_by_t, ccot, cbasis, copts, stable, funding, bets, now):
    """Where borrowed money and leveraged bets stand: margin debt, financial conditions, hedge funds in futures,
    leveraged and inverse ETF money, crypto leverage."""
    lev = lev or {}
    lev = lev.get("leverage_monitor") if isinstance(lev.get("leverage_monitor"), dict) else lev
    layers = lev.get("layers") or {}
    rf, nf = layers.get("retail_finra") or {}, layers.get("system_nfci") or {}
    hist = [h for h in (rf.get("history") or []) if isinstance(h, dict)][-24:]
    futures = []
    for t, label in (("ES", "S&P 500"), ("NQ", "Nasdaq 100"), ("RTY", "Russell 2000"), ("ZT", "2-year Treasury"), ("ZF", "5-year Treasury"),
                     ("ZN", "10-year Treasury"), ("ZB", "Treasury bond"), ("UB", "Ultra bond"), ("SR3", "SOFR"), ("6J", "Japanese yen"), ("VX", "VIX")):
        m = cot_by_t.get(t)
        x = ((m or {}).get("g") or {}).get("lf")
        if not x:
            continue
        futures.append({"t": t, "name": label, "date": m.get("date"), "net": x.get("net"), "d1": x.get("d1"), "d4": x.get("d4"), "d4_pct": x.get("d4_pct"),
                        "pct": x.get("pct"), "p3y": (x.get("p") or {}).get("3y"), "usd": x.get("usd"), "short": x.get("s"), "long": x.get("l")})
    ust_short = sum(abs(num(f["usd"]) or 0) for f in futures if f["t"] in ("ZT", "ZF", "ZN", "ZB", "UB", "TN") and (num(f["net"]) or 0) < 0)
    crypto = {}
    for coin in ("btc", "eth"):
        cc, cb, co = (ccot or {}).get(coin) or {}, (cbasis or {}).get(coin) or {}, (copts or {}).get(coin) or {}
        crypto[coin] = {
            "cme_asset_managers": {k: (cc.get("asset_mgr") or {}).get(k) for k in ("net", "wk_change", "net_pctile_3y", "extreme", "read")} if cc.get("asset_mgr") else None,
            "cme_hedge_funds": {k: (cc.get("lev_funds") or {}).get(k) for k in ("net", "wk_change", "net_pctile_3y", "extreme", "read")} if cc.get("lev_funds") else None,
            "cme_date": cc.get("report_date"), "divergence": cc.get("divergence"),
            "funding_annual_pct": num(cb.get("funding_annualized_pct")), "basis_30d_annual_pct": num(cb.get("basis_30d_ann_pct")), "basis_regime": cb.get("regime"),
            "basis_venue": cb.get("basis_venue"), "options_positioning": co.get("positioning"), "risk_reversal_30d": num(co.get("rr_30d")),
            "put_call": num(co.get("put_call_oi") or co.get("pc_ratio_oi") or co.get("put_call"))}
    fund_age = _age((funding or {}).get("generated_at"), now)
    st = stable or {}
    agg = st.get("aggregate") or st
    return {
        "cycle": {"score": lev.get("cycle_score"), "phase": lev.get("phase"), "change": lev.get("delta_vs_prior"), "layers_live": lev.get("n_layers_live"), "method": lev.get("method")},
        "margin_debt": {"latest_b": rf.get("latest_b"), "month": rf.get("latest_month"), "yoy_pct": rf.get("yoy_pct"), "m6_pct": rf.get("m6_pct"),
                        "pct_of_market_cap": rf.get("pct_of_market_cap"), "status": rf.get("status"), "provisional": rf.get("provisional"),
                        "history": [{"date": h.get("date"), "b": h.get("value")} for h in hist]} if rf else None,
        "financial_conditions": {"nfci_leverage": nf.get("latest"), "z": nf.get("z"), "chg_4w": nf.get("chg_4w"), "date": nf.get("date"), "status": nf.get("status")} if nf else None,
        "hedge_funds_in_futures": futures, "treasury_shorts_usd": ust_short or None,
        "leveraged_etfs": bets,
        "crypto": crypto,
        "stablecoins": {"total_usd": num(agg.get("total_usd")), "d7_pct": num(agg.get("delta_7d_pct")), "d30_usd": num(agg.get("delta_30d_usd")),
                        "d30_pct": num(agg.get("delta_30d_pct")), "state": st.get("state")} if st else None,
        "stale": [{"what": "Crypto perpetual funding (Hyperliquid)", "age_days": fund_age}] if fund_age is not None and fund_age > STALE_DAYS_NOTE else [],
    }


def build_assets(docs, book, now):
    """docs: tape, inst13f, nport (fund-owners), etf_funds, cot, cx (exchange flows), ccot, cbasis, copts, stable, lev, funding.
    Returns the assets document, the ETF table (columnar) and the ETF rows with details."""
    tape = B.table(docs.get("tape"))
    inst = B.table(docs.get("inst13f"))
    nport = B.table(docs.get("nport"))
    funds = fresh(B.table(docs.get("etf_funds")))
    cot_by_t = {m.get("t"): m for m in ((docs.get("cot") or {}).get("markets") or []) if m.get("t")}
    cx = docs.get("cx") or {}
    flist = list(funds.values())
    markets = market_rows(flist, tape, inst, cot_by_t, cx)
    etfs = etf_rows(funds, tape, inst, nport, book or {})
    cats = flows_by_category(flist, tape)
    bets = leveraged_bets(flist)
    scored = [r for r, _ in etfs]
    big = [r for r in scored if (r.get("aum") or 0) >= FLOW_PCT_MIN_AUM and not r.get("lev") and not r.get("bear")]
    etf_summary = {"etfs": len(scored), "over_250m": len(big),
                   "by_verdict": {v: sum(1 for r in big if r["verdict"] == v) for v in ("STRONG BUYING", "BUYING", "MIXED", "SELLING", "STRONG SELLING")},
                   "buying_share_pct": round(100.0 * sum(1 for r in big if r["score"] >= 15) / len(big), 1) if big else None,
                   "selling_share_pct": round(100.0 * sum(1 for r in big if r["score"] <= -15) / len(big), 1) if big else None,
                   "w5": sum(num(f.get("w5")) or 0 for f in flist if not f.get("lev") and not is_bear(f.get("name"))),
                   "w20": sum(num(f.get("w20")) or 0 for f in flist if not f.get("lev") and not is_bear(f.get("name"))),
                   "aum": sum(num(f.get("aum")) or 0 for f in flist), "flows_as_of": max((str(f.get("as_of") or "") for f in flist), default=None) or None}

    def eb(key, rev, keep):
        rows = sorted((r for r in scored if keep(r)), key=lambda r: r[key], reverse=rev)[:40]
        return [{k: r.get(k) for k in ("t", "n", "cls", "focus", "aum", "score", "verdict", "n_legs", "n_buy", "n_sell", "tape", "w20", "p20", "lev", "bear")} for r in rows]
    plain_big = lambda r: (r.get("aum") or 0) >= FLOW_PCT_MIN_AUM and not r.get("lev") and not r.get("bear")  # noqa: E731
    etf_boards = {"buying": eb("score", True, lambda r: plain_big(r) and r["n_legs"] >= 3 and r["score"] >= 15),
                  "selling": eb("score", False, lambda r: plain_big(r) and r["n_legs"] >= 3 and r["score"] <= -15)}
    doc = {"markets": markets, "classes": class_view(markets, flist, tape), "etf_summary": etf_summary, "etf_boards": etf_boards,
           "flows": {"boards": flow_boards(funds), "by_class": flows_by_class(cats), "by_category": cats[:60]},
           "leverage": leverage_panel(docs.get("lev"), cot_by_t, docs.get("ccot"), docs.get("cbasis"), docs.get("copts"), docs.get("stable"), docs.get("funding"), bets, now),
           "weights": {"etf": ETF_WEIGHTS, "market": MKT_WEIGHTS}, "leg_labels": {"etf": ETF_LABELS, "market": MKT_LABELS},
           "cot_date": max((m.get("date") or "" for m in cot_by_t.values()), default=None) or None}
    table = B.columnar(sorted(scored, key=lambda r: -(r.get("aum") or 0)), ETF_COLS)
    return doc, table, etfs


def pick_asset_signals(markets, tape, score_min=40.0, legs_min=3):
    """Asset markets the footprints buy or sell hard, logged on their largest unleveraged ETF."""
    out = []
    for m in markets:
        sc = m.get("score")
        if sc is None or m["n_legs"] < legs_min or abs(sc) < score_min:
            continue
        if (sc > 0 and m["selling"]) or (sc < 0 and m["buying"]):
            continue
        proxy = next((e for e in m["etfs"] if (tape.get(e["t"]) or {}).get("px")), None)
        if not proxy:
            continue
        out.append(("UP" if sc > 0 else "DOWN", m, proxy["t"], num(tape[proxy["t"]]["px"])))
    return out
