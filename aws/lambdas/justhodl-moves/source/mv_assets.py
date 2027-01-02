"""Every kind of asset side by side, and what each did while stocks were falling (Khalid, 2027-01-01: "All different asset class
performance. Asset classes that are holding against dumps. Which are dumping even harder"). Pure.

Returns of funds count their dividends (justhodl-asset-returns); everything else is its price (justhodl-asset-performance) and says so.
The fall = from the S&P 500's highest close of the last year to its last close, and to its lowest since. The worst days = the S&P 500's
fifteen largest daily falls of the last year. Both are worked out here from the closes those two engines keep in their private banks.
"""
WIN = ["1D", "1W", "1M", "3M", "6M", "YTD", "1Y", "3Y", "5Y", "10Y"]
DOCS = {"returns": "data/asset-returns.json", "months": "data/asset-returns/history.json", "perf": "data/asset-performance.json", "pmonths": "data/asset-performance/history.json",
        "hide": "data/where-to-hide.json", "all": "data/where-to-hide/all.json", "stocks": "data/market-map.json", "funds": "data/etf-map.json"}
AR = ["1d", "1w", "1m", "3m", "6m", "ytd", "1y", "3y", "5y", "10y"]
AP = ["d", "w", "m", "q", "h", "ytd", "y"]
WORST, DEEP = 15, 5.0                      # days counted, and how far below its high the S&P 500 stands before it is called a fall
CHART = {"SPY": "^GSPC", "GCUSD": "GC=F", "SIUSD": "SI=F", "PLUSD": "PL=F", "PAUSD": "PA=F", "HGUSD": "HG=F", "CLUSD": "CL=F", "BZUSD": "BZ=F", "NGUSD": "NG=F", "RBUSD": "RB=F", "HOUSD": "HO=F", "ZCUSX": "ZC=F", "KEUSX": "KE=F",
         "ZSUSX": "ZS=F", "KCUSX": "KC=F", "CCUSD": "CC=F", "SBUSX": "SB=F", "CTUSX": "CT=F", "LEUSX": "LE=F"}
# (group shown, [(symbol, name)]): one line per asset; the first list is one line per class
CLASSES = ["SPY", "QQQ", "IWM", "EFA", "EEM", "VNQ", "AGG", "TLT", "TIP", "LQD", "HYG", "BIL", "GLD", "SLV", "CPER", "CLUSD", "DBC", "DX-Y.NYB", "BTCUSD", "ETHUSD"]
NAMES = {"QQQ": "Nasdaq 100", "IWM": "Small companies", "EFA": "Developed markets", "EEM": "Emerging markets", "VNQ": "Real estate", "AGG": "US bonds", "TLT": "Long Treasuries", "TIP": "Inflation bonds", "LQD": "Company bonds", "HYG": "Junk bonds",
         "BIL": "Cash (bills)", "GLD": "Gold", "SLV": "Silver", "CPER": "Copper", "CLUSD": "Crude oil", "DBC": "Commodity basket", "DX-Y.NYB": "US dollar", "BTCUSD": "Bitcoin", "ETHUSD": "Ether", "IEF": "Treasuries, 7 to 10 years", "SHY": "Treasuries, 1 to 3 years",
         "EMB": "Emerging bonds in dollars", "XLC": "Communications", "XLY": "Consumer", "XLP": "Staples", "RSP": "Equal weight", "IJH": "Mid-size companies", "DIA": "Dow 30", "ACWI": "World, all countries", "VGK": "Europe", "EWJ": "Japan", "FXI": "China, large companies",
         "IWD": "Value", "IWF": "Growth", "MTUM": "Momentum", "QUAL": "Quality", "USMV": "Low volatility", "VLUE": "Deep value", "BNDX": "Bonds outside the US", "XCCC": "CCC junk bonds", "FALN": "Fallen angels", "BKLN": "Bank loans", "JAAA": "AAA loan pools",
         "MBB": "Mortgage bonds", "HYD": "Junk municipal bonds", "MUB": "Municipal bonds", "EMLC": "Emerging bonds, local", "CWB": "Convertible bonds", "PFF": "Preferred shares", "BIZD": "Private lenders"}
GROUPS = [("US stocks", ["SPY", "QQQ", "DIA", "IJH", "IWM", "RSP", "^IXIC"]), ("Styles", ["IWF", "IWD", "VLUE", "MTUM", "QUAL", "USMV"]),
          ("Sectors", ["XLK", "XLC", "XLY", "XLF", "XLV", "XLI", "XLP", "XLE", "XLB", "XLU", "XLRE", "SMH", "IGV", "XBI", "KRE", "ITA", "XHB", "XOP"]),
          ("World stocks", ["ACWI", "EFA", "EEM", "VGK", "EWJ", "FXI"]),
          ("Bonds", ["BIL", "SHY", "IEF", "TLT", "TIP", "AGG", "LQD", "HYG", "EMB", "MUB", "MBB", "BNDX", "XCCC", "FALN", "BKLN", "JAAA", "HYD", "EMLC", "CWB", "PFF", "BIZD"]),
          ("Real estate", ["VNQ"]), ("Metals", ["GLD", "SLV", "CPER", "PLUSD", "PAUSD", "GDX", "SIL"]), ("Energy", ["CLUSD", "BZUSD", "NGUSD", "RBUSD", "HOUSD"]), ("Farm goods", ["ZCUSX", "KEUSX", "ZSUSX", "KCUSX", "CCUSD", "SBUSX", "CTUSX", "LEUSX"]), ("Baskets", ["DBC"]),
          ("Currencies", ["DX-Y.NYB", "EURUSD", "USDJPY", "GBPUSD", "USDCHF", "USDCAD", "AUDUSD", "USDCNY", "USDINR", "USDMXN", "USDBRL", "USDKRW"]),
          ("Crypto", ["BTCUSD", "ETHUSD", "SOLUSD", "XRPUSD", "BNBUSD", "DOGEUSD", "ADAUSD", "AVAXUSD", "LINKUSD", "LTCUSD", "DOTUSD"])]
WANTED = list(dict.fromkeys(s for _, l in GROUPS for s in l))


def r2(x, n=2):
    return None if not isinstance(x, (int, float)) or x != x or abs(x) == float("inf") else round(x, n)


def chart(s):
    if s in CHART:
        return CHART[s]
    if s.endswith("USD") and s[:-3] in ("BTC", "ETH", "SOL", "XRP", "BNB", "DOGE", "ADA", "AVAX", "LINK", "LTC", "DOT"):
        return s[:-3] + "-USD"
    if len(s) == 6 and s.startswith("USD"):
        return s[3:] + "USD=X"
    return s + "=X" if len(s) == 6 and s.endswith("USD") else s


def turned(s, rows):
    """Closes of one asset, oldest first. A currency quoted as so many to the dollar is turned round: its own value in dollars."""
    l = [(r[0], r[1]) for r in rows or [] if r[1]]
    return [(d, 1 / c) for d, c in l] if len(s) == 6 and s.startswith("USD") else l


def at(rows, day):
    """The last close on or before a day, no older than ten days."""
    lo, hi = 0, len(rows)
    while lo < hi:
        m = (lo + hi) // 2
        if rows[m][0] <= day:
            lo = m + 1
        else:
            hi = m
    from datetime import date
    return rows[lo - 1] if lo and (date.fromisoformat(day) - date.fromisoformat(rows[lo - 1][0])).days <= 10 else None


def fall(spx):
    """Where the S&P 500 stands against its highest close of the last year."""
    l = spx[-253:]
    if len(l) < 200:
        return None
    i = max(range(len(l)), key=lambda k: l[k][1])
    low = min(l[i:], key=lambda r: r[1])
    day = sorted(((l[k][0], (l[k][1] / l[k - 1][1] - 1) * 100) for k in range(1, len(l))), key=lambda x: x[1])[:WORST]
    return {"high": [l[i][0], r2(l[i][1])], "low": [low[0], r2(low[1]), r2((low[1] / l[i][1] - 1) * 100)], "now": [l[-1][0], r2(l[-1][1]), r2((l[-1][1] / l[i][1] - 1) * 100)], "on": (low[1] / l[i][1] - 1) * 100 <= -DEEP, "line": [[d, r2((c / l[i][1] - 1) * 100)] for d, c in l[max(0, i - 10):]],
            "worst": [[d, r2(x)] for d, x in sorted(day)], "worst_mean": r2(sum(x for _, x in day) / len(day))}


def during(rows, f):
    """What one asset did over the fall: to the last close, to the S&P 500's low, its own deepest point; and its mean move and the share
    of days it rose on the S&P 500's worst days."""
    a = at(rows, f["high"][0]) if rows else None
    if not a or rows[-1][0] < f["low"][0]:
        return None
    b, since = at(rows, f["low"][0]), [c for d, c in rows if d >= a[0]]
    pos, mv = {d: i for i, (d, _) in enumerate(rows)}, []
    for d, _ in f["worst"]:
        i = pos.get(d)
        if i:
            mv.append((rows[i][1] / rows[i - 1][1] - 1) * 100)
    g = lambda x: r2((x / a[1] - 1) * 100)                                                       # noqa: E731
    return {"now": g(rows[-1][1]), "low": g(b[1]) if b else None, "dip": g(min(since)), "bad": r2(sum(mv) / len(mv)) if len(mv) >= 10 else None, "rose": sum(x > 0 for x in mv) if len(mv) >= 10 else None, "of": len(mv) if len(mv) >= 10 else None}


def years(months):
    """Change of each calendar year from month-end closes [["1995-12", v], ...]: [first year, [..]], the running year last."""
    dec = {}
    for m, v in months:
        if v:
            dec[int(m[:4])] = v
    y = sorted(dec)
    out = [(b, r2((dec[b] / dec[a] - 1) * 100, 1)) for a, b in zip(y, y[1:]) if b == a + 1 and b >= 1996]
    return [out[0][0], [v for _, v in out]] if out else None


def spread_months(frm, c):
    y, m, out = int(frm[:4]), int(frm[5:7]), []
    for v in c:
        out.append([f"{y}-{m:02d}", v])
        y, m = (y, m + 1) if m < 12 else (y + 1, 1)
    return out


def yearly(rows, n):
    """Yearly rate over n years from daily closes."""
    if not rows:
        return None
    d = rows[-1][0]
    a = at(rows, f"{int(d[:4]) - n}-{d[5:]}" if d[5:] != "02-29" else f"{int(d[:4]) - n}-02-28")
    return r2(((rows[-1][1] / a[1]) ** (1 / n) - 1) * 100) if a and a[1] > 0 else None


def assets(docs, closes):
    ret = {a["sym"]: a for a in (docs.get("returns") or {}).get("assets") or [] if not a.get("stale")}
    mon = (docs.get("months") or {}).get("series") or {}
    perf = {a["s"]: a for a in (docs.get("perf") or {}).get("assets") or []}
    pm = {r["s"]: spread_months(r["from"], r["c"]) for r in (docs.get("pmonths") or {}).get("rows") or [] if r.get("c")}
    spx = turned("^GSPC", closes.get("^GSPC"))
    f, out = fall(spx), []
    for g, l in GROUPS:
        for s in l:
            a, p, c = ret.get(s), perf.get(s), turned(s, closes.get(s))
            if a:
                ch, d, kind, y = [r2(a["ret"].get(k)) for k in AR], a["date"], "t" if a.get("basis") == "total return" else "p", years((mon.get(s) or {}).get("m") or [])
                hi = r2(a.get("from_high"))
            elif p:
                ch, d, kind, y = [r2(p["r"].get(k)) for k in AP] + [yearly(c, n) for n in (3, 5, 10)], p["at"], "p", years(pm.get(s) or [])
                hi = r2(p.get("hi52"))
            else:
                continue
            m = pm.get(s) if len(s) != 6 or not s.startswith("USD") else None
            if kind == "p" and m is None and s in pm:                                        # the year's change of the currency itself
                y = years([[k, 1 / v if v else None] for k, v in pm[s]])
            row = {"s": chart(s), "n": NAMES.get(s) or ("S&P 500" if s == "SPY" else plain((a or p).get("name") or p.get("n"))), "g": g, "d": d, "k": kind, "r": ch, "hi": hi, **({"y": y} if y else {})}
            if f:
                x = during(spx if s == "SPY" else c, f)
                if x:
                    row["f"] = x
            if s in CLASSES:
                row["c"] = CLASSES.index(s)
            out.append(row)
    return {"win": WIN, "rows": out, "fall": f} if len(out) > 40 and any(r["s"] == "^GSPC" for r in out) else None


def plain(n):
    return str(n or "").replace(" (fund)", "").replace(" (WTI)", "").replace(" Composite", "")


def hide(docs, big=1e9):
    """Falls of ten per cent and more since 1987, what each class did in them; and today's stocks and funds that held up best and fell most."""
    h, al = docs.get("hide") or {}, docs.get("all") or {}
    if len(h.get("crises") or []) < 10 or len(h.get("assets") or []) < 20:
        return None
    sp = next((a for a in h["assets"] if a["id"] == "SP500"), None)
    if not sp:
        return None
    rows = []
    for a in h["assets"]:
        cr = [None if not x else [r2(x[0], 1), r2(x[1], 1)] for x in a["cr"]]
        seen = [(x, y) for x, y in zip(cr, sp["cr"]) if x and y]
        rows.append({"id": a["id"], "n": a["n"], "g": a["group"], "t": (a.get("buy") or "").split(",")[0].strip(), "cr": cr, "up": sum(x[0] > 0 for x, _ in seen), "less": sum(x[0] > y[0] for x, y in seen), "of": len(seen)})
    out = {"d": h.get("as_of"), "crises": [[c["d"], c["name"], r2(c["fall"], 1), c["low"], c.get("back"), bool(c.get("open"))] for c in h["crises"]], "rows": rows}
    col = {c: i for i, c in enumerate(al.get("cols") or [])}
    if col and (al.get("crises") or [None])[-1] == h["crises"][-1]["id"] and h["crises"][-1].get("open"):
        spx = {t["t"].replace(".", "-"): t.get("mc") or 0 for t in (docs.get("stocks") or {}).get("tiles") or []}
        aum = {t["t"]: t.get("sz") or 0 for t in (docs.get("funds") or {}).get("tiles") or []}
        st, fu = [], []
        for r in al["rows"]:
            x, t = (r[col["cr"]] or [None])[-1], r[col["t"]]
            if not x:
                continue
            if r[col["k"]] == "stock" and t.replace(".", "-") in spx:
                st.append([t, stock_name(r[col["n"]]), r2(x[0], 1), r[col["sector"]]])
            elif r[col["k"]] == "fund" and aum.get(t, 0) >= big and r[col["kind"]] != "cash":
                fu.append([t, r[col["n"]], r2(x[0], 1), round(aum[t] / 1e9, 1)])
        st.sort(key=lambda r: -r[2])
        fu.sort(key=lambda r: -r[2])
        out.update(stocks={"n": len(st), "up": sum(r[2] > 0 for r in st), "best": st[:15], "worst": st[::-1][:15]}, funds={"n": len(fu), "up": sum(r[2] > 0 for r in fu), "best": fu[:15], "worst": fu[::-1][:15]})
    return out


def stock_name(n):
    from mv_maps import plain as p
    return p(n)
