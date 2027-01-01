"""Money in and out (Khalid, 2027-01-01: "you should add institutional data such as inflows and outflows"): what funds took in and lost,
what the large managers bought and sold, what company insiders did with their own money, what investors abroad bought, and how futures
traders stand. A small copy of what the system's own desks write, for the phone. Dollars in millions unless said. Pure.

ETFs: shares created less shares redeemed times the fund's value (data/etf-universe.json). Managers: SEC Form 13F, 45 days late by law.
Insiders and large stakes: SEC Forms 4, 13D and 13G. Abroad: Treasury's TIC, two months late. Futures: the CFTC's weekly report.
"""
from mv_assets import r2

DOCS = {"etf": "data/etf-universe.json", "cash": "data/money-fund-flows.json", "ici": "data/ici-flows.json", "inst": "data/institutions.json", "big": "data/institutions/followed.json", "own": "data/ownership-feed.json", "tic": "data/foreign-flows.json",
        "cot": "data/cot-desk.json", "lev": "data/leverage-pulse.json"}
KIND = {"Equity": "Stock funds", "Fixed Income": "Bond funds", "Commodities": "Commodity funds", "Currency": "Currency and crypto funds", "Real Estate": "Real estate funds", "Multi Asset": "Mixed funds"}
WHAT = {"Large Cap": "Large companies", "Mid Cap": "Mid-size companies", "Small Cap": "Small companies", "High Dividend Yield": "Dividend stocks", "Information Technology": "Technology", "Financials": "Financials", "Health Care": "Health care", "Industrials": "Industrials",
        "Energy": "Energy", "Materials": "Materials", "Utilities": "Utilities", "Consumer Discretionary": "Consumer", "Consumer Staples": "Staples", "Communication Services": "Communications", "Real Estate": "Real estate", "Theme": "Themes", "Treasury": "Treasuries",
        "Investment Grade": "Investment-grade bonds", "High Yield": "Junk bonds", "TIPS": "Inflation bonds", "Broad Municipals": "Municipal bonds", "Agency MBS": "Mortgage bonds", "Loans": "Bank loans", "Gold": "Gold", "Silver": "Silver", "Crude Oil": "Oil", "Natural Gas": "Natural gas",
        "Broad Commodities": "Commodity baskets", "Cryptocurrency": "Crypto", "Single Stock": "Single-stock funds", "BuyWrite": "Covered-call income", "Volatility": "Volatility"}
PLACE = {"Emerging Markets": "Emerging stock markets", "Developed Markets": "Developed markets abroad", "Europe": "Europe", "Asia-Pacific": "Asia Pacific", "Latin America": "Latin America"}
ICI = [("eq_dom", "US stock funds"), ("eq_world", "World stock funds"), ("hybrid", "Mixed funds"), ("bond", "Taxable bond funds"), ("muni", "Municipal bond funds"), ("commodity", "Commodity funds")]
TEAM = {"value": "Value and stock pickers", "activist": "Activists", "growth": "Growth and Tiger cubs", "ai": "AI and technology", "macro": "Macro", "quant": "Quant and multi-strategy", "active": "Large active managers", "bank": "Banks", "index": "Index houses"}
FUT = ["S&P 500", "Nasdaq 100", "Russell 2000", "VIX", "2-Year Note", "10-Year Note", "Ultra Bond", "US Dollar Index", "Euro", "Japanese Yen", "British Pound", "Swiss Franc", "Canadian Dollar", "Australian Dollar", "Mexican Peso", "Bitcoin", "Ether", "Gold", "Silver", "Copper", "Platinum",
       "Crude Oil WTI", "Natural Gas", "Corn", "Wheat", "Soybeans", "Coffee", "Cocoa", "Sugar", "Live Cattle"]


def m(x):
    return None if not isinstance(x, (int, float)) else round(x / 1e6) if abs(x) >= 1e7 or x == 0 else round(x / 1e6, 1)


def etfs(doc):
    b, by = (doc or {}).get("boards") or {}, (doc or {}).get("by") or {}
    if not by.get("asset_class") or not b.get("in5"):
        return None
    f = lambda r, k: [r["t"], r["name"], m(r.get(k)), r2(100 * r[k] / r["aum"], 1) if r.get("aum") and r.get(k) is not None else None]          # noqa: E731
    row = lambda n, x: [n, m(x.get("aum")), m(x.get("w1")), m(x.get("w5")), m(x.get("w20"))]                                                        # noqa: E731
    ends = {}
    for k, a, z in (("w1", "in1", "out1"), ("w5", "in5", "out5"), ("w20", "in20", "out20")):
        ends[k] = [[f(r, k) for r in (b.get(a) or []) if (r.get(k) or 0) > 0][:12], [f(r, k) for r in (b.get(z) or []) if (r.get(k) or 0) < 0][:12]]
    t = doc["totals"]
    return {"d": doc.get("as_of"), "n": t.get("current"), "all": [m(t.get("aum")), m(t.get("w1")), m(t.get("w5")), m(t.get("w20"))], "kinds": [row(KIND[x["name"]], x) for x in by["asset_class"] if x["name"] in KIND],
            "what": [row(WHAT[x["name"]], x) for x in by.get("focus") or [] if x["name"] in WHAT] + [row(PLACE[x["name"]], x) for x in by.get("region") or [] if x["name"] in PLACE], "ends": ends,
            "runs": [[[r["t"], r["name"], r.get("run")] for r in (b.get("runs_in") or [])[:8]], [[r["t"], r["name"], r.get("run")] for r in (b.get("runs_out") or [])[:8]]]}


def mutual(doc):
    c = ((doc or {}).get("long_term") or {}).get("classes") or {}
    rows = [[n, c[k].get("latest_w_m"), c[k].get("sum_4w_m")] for k, n in ICI if c.get(k)]
    return {"d": c["total"]["date"], "rows": rows, "all": [c["total"].get("latest_w_m"), c["total"].get("sum_4w_m")]} if len(rows) >= 4 and c.get("total") else None


def cash(doc):
    b = (doc or {}).get("board") or {}
    rows = [[r["name"], r.get("level"), *[r.get(k) for k in ("w1", "w4", "w13", "m12")]] for r in b.get("rows") or [] if r["id"] != "spx"]
    sp = next((r for r in b.get("rows") or [] if r["id"] == "spx"), {})
    return {"d": b.get("week"), "rows": rows, "spx": [sp.get(k) for k in ("w1", "w4", "w13", "m12")], "years": [[y[0], r2(y[1], 1)] for y in doc.get("yearly") or [] if int(y[0]) >= 1996]} if rows else None


def managers(inst, big):
    b = (inst or {}).get("boards") or {}
    if not b.get("bought"):
        return None
    r = lambda x: [x["t"], x["n"], m(x["net"]), x.get("h"), (x.get("h") or 0) - (x.get("hb") or 0)]                                                # noqa: E731
    t = inst["totals"]
    out = {"q": inst.get("period"), "n": t.get("managers"), "value": m(t.get("value_usd")), "bought": m(t.get("bought_usd")), "sold": m(t.get("sold_usd")), "net": m(t.get("net_usd")), "in": [r(x) for x in b["bought"] if not x.get("etf")][:15], "out": [r(x) for x in b["sold"] if not x.get("etf")][:15],
           "ein": [r(x) for x in (b.get("etfs_bought") or [])[:8]], "eout": [r(x) for x in (b.get("etfs_sold") or [])[:8]], "sectors": [[s["name"], m(s["net"]), s.get("net_pct")] for s in inst.get("sectors") or [] if s["name"] not in ("Funds", "ETF", "Other", "Unknown")][:12]}
    if big and big.get("managers"):
        bb = big.get("boards") or {}
        w = lambda x: [x["t"], x["n"], m(x["net"]), x.get("buyers"), x.get("sellers"), (x.get("who_new") or [])[:4], (x.get("who_closed") or [])[:4]]  # noqa: E731
        pos = lambda l: [[h[0], h[1], m(h[3]), h[4]] for h in l]                                                                                     # noqa: E731
        act = lambda l: [[h[0], h[1], m(h[6]), h[7]] for h in l]                                                                                     # noqa: E731
        out["smart"] = {"q": big.get("period"), "n": (big.get("totals") or {}).get("conviction"), "in": [w(x) for x in (bb.get("bought") or []) if not x.get("etf")][:12], "out": [w(x) for x in (bb.get("sold") or []) if not x.get("etf")][:12], "new": [w(x) for x in (bb.get("started") or []) if not x.get("etf")][:8]}
        out["people"] = [{"n": x["name"], "g": TEAM.get(x.get("group"), ""), "v": m(x["value"]), "net": m(x.get("net")) if x.get("comparable") else None, "c": x.get("n"), "filed": x.get("filed"), "top": pos(x.get("holdings") or [])[:10], "buy": act(x.get("buys") or [])[:6], "sell": act(x.get("sells") or [])[:6]}
                         for x in big["managers"] if x.get("conviction") and x.get("value")]
    return out


KEEP = {"LP", "LLC", "GP", "II", "III", "IV", "USA", "US", "UK", "TPG", "AB", "SA", "NV", "PLC", "ETF", "KKR", "BP", "GE", "AI", "REIT", "L.P.", "S.A.", "N.V."}


def who(n):
    """"BERKSHIRE HATHAWAY INC" is Berkshire Hathaway Inc."""
    n = str(n or "").strip()
    return " ".join(w if any(c.islower() for c in w) or w.strip(",") in KEEP or (len(w) < 3 and not w.isalpha()) else w.capitalize() for w in n.split())[:48]


def added(l):
    """One line per insider and company: several purchases filed one by one are one decision. The newest day, all the dollars."""
    out = {}
    for x in l:
        k = (x["t"], x["insider"])
        if k in out:
            out[k]["usd"] += x["usd"]
            out[k]["txn_date"] = max(out[k]["txn_date"], x["txn_date"])
        else:
            out[k] = dict(x)
    return sorted(out.values(), key=lambda x: -x["usd"])


def insiders(doc):
    b = (doc or {}).get("boards") or {}
    if not b.get("insider_buys"):
        return None
    from mv_maps import plain
    i = lambda x: [x["t"], plain(who(x["company"])), m(x["usd"]), who(x["insider"]), x.get("role") or "", x["txn_date"]]                            # noqa: E731
    s = lambda x: [x["t"], plain(who(x["company"])), r2(x.get("pct"), 1), who(x["filer"]), x["filed"], m(x.get("usd")), r2(x.get("pct_prev"), 1)]    # noqa: E731
    days = [d for d in doc.get("days") or [] if d.get("bought") or d.get("sold")]
    return {"d": (doc.get("as_of") or {}).get("insiders"), "from": days[0]["day"] if days else None, "bought": m(sum(d["bought"] for d in days)), "sold": m(sum(d["sold"] for d in days)), "buys": [i(x) for x in added([x for x in b["insider_buys"] if x.get("t") and not x.get("fund")])][:15],
            "sells": [i(x) for x in added([x for x in b.get("insider_sells") or [] if x.get("t") and not x.get("fund")])][:10], "stakes": [s(x) for x in sorted((x for x in b.get("new_activist") or [] if x.get("t") and (x.get("usd") or 0) >= 2e7 and not x.get("fund")), key=lambda x: x["filed"], reverse=True)][:12],
            "raised": [s(x) for x in sorted((x for x in b.get("raised") or [] if x.get("t") and (x.get("chg_usd") or 0) >= 5e7 and not x.get("fund")), key=lambda x: -x["chg_usd"])][:10]}


def abroad(doc):
    f, h = (doc or {}).get("flows_bn") or {}, (doc or {}).get("hist_10y") or {}
    rows = [[n, r2(f[k]["latest"], 1), r2(f[k]["sum_3m"], 1), r2(f[k]["sum_12m"], 1)] for k, n in (("equity", "US stocks"), ("treas", "Treasury notes and bonds"), ("corp", "Company bonds"), ("agency", "Mortgage and agency bonds"), ("tbills", "Treasury bills")) if f.get(k) and f[k].get("latest") is not None]
    if len(rows) < 3:
        return None
    line = {}
    for k in ("equity", "treas"):
        d, v = (h.get(k) or {}).get("dates") or [], (h.get(k) or {}).get("vals") or []
        line[k] = [[d[i][:7], r2(sum(v[i - 11:i + 1]), 1)] for i in range(11, len(d)) if all(isinstance(x, (int, float)) for x in v[i - 11:i + 1])]
    own = [[c["name"].replace(", Mainland", "").replace("Korea, South", "South Korea"), r2(c["holdings_bn"], 0), r2(c.get("d12m_holdings_bn"), 0), r2(c.get("tx_12m_bn"), 0)] for k, c in (doc.get("country_lt_treasury") or {}).items() if "_plus_" not in k and c.get("holdings_bn")]
    return {"m": doc.get("latest_month", "")[:7], "rows": rows, "line": line, "own": sorted(own, key=lambda r: -r[1])[:15]}


def futures(doc):
    by = {x["name"]: x for x in (doc or {}).get("markets") or [] if x.get("core")}
    rows = []
    for n in FUT:
        x = by.get(n) or {}
        g = (x.get("g") or {}).get("nc") or {}
        if g.get("pct") is not None and (g.get("p") or {}).get("3y") is not None:
            rows.append([n.replace(" WTI", "").replace(" Index", ""), g["net"], r2(g["pct"], 1), r2(g["p"]["3y"], 0), g.get("d1"), g.get("d4"), (g.get("flip") or {}).get("to") if (g.get("flip") or {}).get("weeks", 99) <= 1 else None, r2((x.get("px") or {}).get("chg4w"), 1)])
    return {"d": doc.get("report_date"), "rows": rows} if len(rows) >= 12 else None


def borrowed(doc):
    a, t = (doc or {}).get("margin") or {}, (doc or {}).get("three_x") or {}
    if not a.get("debt_b"):
        return None
    s = [x for x in a.get("series") or [] if x[1]]
    x = {k: [m(v.get("aum_b") * 1e9) if v.get("aum_b") else None, v.get("d1_m"), v.get("w1_m"), v.get("m1_m")] for k, v in (t.get("flows") or {}).items() if k in ("bull", "bear")}
    return {"m": a["month"], "debt": a["debt_b"], "yoy": a.get("yoy_pct"), "mom": a.get("mom_pct"), "off": a.get("off_record_pct"), "record": a.get("record"), "line": [s[0][0], [x[1] for x in s]], "three": {"d": t.get("as_of"), **x} if x else None}


def build(docs):
    made = {"etf": etfs(docs.get("etf")), "cash": cash(docs.get("cash")), "mutual": mutual(docs.get("ici")), "big": managers(docs.get("inst"), docs.get("big")), "insiders": insiders(docs.get("own")), "abroad": abroad(docs.get("tic")), "futures": futures(docs.get("cot")), "borrowed": borrowed(docs.get("lev"))}
    big = made.pop("big")
    return {**{k: v for k, v in made.items() if v}, "missing": [k for k, v in {**made, "big": big}.items() if not v]}, big
