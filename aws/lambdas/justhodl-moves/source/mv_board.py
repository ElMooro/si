"""The key numbers of the phone app: about forty readings that say where markets, money and the economy stand, each with its change,
its change on a year, its place in its own record and its line (Khalid, 2026-12-31: "I most important metrics and data from my
system"). Everything is worked out from what the system already keeps or what the publishers give for free. Pure.

A row of ROWS: id, group, name, where it comes from, how it is worked out, unit, decimals, side (1 = higher is good for stocks and
the economy, -1 = higher is bad, 0 = neither), how the change on a year is counted ("diff" in the unit, "pct" in per cent), the
chart it opens, one sentence that says what it is.
"""
from bisect import bisect_right
from datetime import date, timedelta

GROUPS = ["Risk and fear", "Rates", "Money and liquidity", "Economy", "Prices of stocks", "How many stocks take part"]

ROWS = [
    ("crisis", "Risk and fear", "Crisis score", "crisis", "level", "", 0, -1, "diff", "", "Stress across credit, volatility, funding and Europe, from 0 to 100, with your watchlists in it. The alarm line is 85. Its line and its changes are without them."),
    ("vix", "Risk and fear", "VIX, fear in the S&P 500", "fred:VIXCLS", "level", "", 1, -1, "diff", "^VIX", "How much option prices say the S&P 500 will swing over the next month. Above 30 is fear."),
    ("riskon", "Risk and fear", "Metrics that say risk on", "riskon", "level", " of 22", 0, 1, "diff", "", "How many of the 22 metrics of the risk on, risk off call point up. 15 or more turn it on."),
    ("hy", "Risk and fear", "Junk bond spread", "fred:BAMLH0A0HYM2", "level", "%", 2, -1, "diff", "fred:BAMLH0A0HYM2", "What weak companies pay over Treasuries. It climbs when lenders get nervous."),
    ("ccc", "Risk and fear", "Weakest junk bonds (CCC)", "fred:BAMLH0A3HYC", "level", "%", 2, -1, "diff", "fred:BAMLH0A3HYC", "The extra yield on the companies closest to default. It usually moves first."),
    ("nfci", "Risk and fear", "Financial conditions, Chicago Fed", "fred:NFCI", "level", "", 2, -1, "diff", "fred:NFCI", "Below zero money is easier to get than usual, above zero it is tighter."),
    ("stl", "Risk and fear", "Financial stress, St. Louis Fed", "fred:STLFSI4", "level", "", 2, -1, "diff", "fred:STLFSI4", "Zero is ordinary stress. Above zero is more than ordinary."),

    ("ff", "Rates", "Fed funds rate", "fred:DFF", "level", "%", 2, 0, "diff", "fred:DFF", "The overnight rate that the Fed steers."),
    ("y2", "Rates", "2-year Treasury yield", "fred:DGS2", "level", "%", 2, 0, "diff", "fred:DGS2", "What markets expect of the Fed over the next two years."),
    ("y10", "Rates", "10-year Treasury yield", "fred:DGS10", "level", "%", 2, 0, "diff", "^TNX", "The rate behind mortgages, company loans and stock prices."),
    ("y30", "Rates", "30-year Treasury yield", "fred:DGS30", "level", "%", 2, 0, "diff", "fred:DGS30", "The longest rate, the most sensitive to inflation and debt worries."),
    ("c2s10", "Rates", "10-year minus 2-year", "fred:T10Y2Y", "level", "%", 2, 0, "diff", "fred:T10Y2Y", "Below zero has come before every recession since the 1970s. The recession usually starts after it climbs back."),
    ("c3m10", "Rates", "10-year minus 3-month", "fred:T10Y3M", "level", "%", 2, 0, "diff", "fred:T10Y3M", "The curve the New York Fed uses for its recession odds."),
    ("real10", "Rates", "10-year yield after inflation", "fred:DFII10", "level", "%", 2, 0, "diff", "fred:DFII10", "What a Treasury pays on top of inflation. High is hard on gold and on expensive stocks."),
    ("be10", "Rates", "Inflation expected for 10 years", "fred:T10YIE", "level", "%", 2, 0, "diff", "fred:T10YIE", "The yearly inflation that bond prices count on."),
    ("mort", "Rates", "30-year mortgage rate", "fred:MORTGAGE30US", "level", "%", 2, -1, "diff", "fred:MORTGAGE30US", "The average rate on a new home loan, each Thursday."),

    ("netliq", "Money and liquidity", "Net liquidity", "netliq", "level", "$T", 2, 1, "pct", "", "The Fed's balance sheet, less the Treasury's cash and the cash parked at the Fed: what is left for markets."),
    ("walcl", "Money and liquidity", "The Fed's balance sheet", "fred:WALCL", "/1e6", "$T", 2, 1, "pct", "fred:WALCL", "Everything the Fed owns."),
    ("resv", "Money and liquidity", "Bank reserves", "fred:WRESBAL", "/1e6", "$T", 2, 1, "pct", "fred:WRESBAL", "Cash banks keep at the Fed. The repo trouble of 2019 came after it had shrunk for years."),
    ("tga", "Money and liquidity", "The Treasury's cash", "fred:WTREGEN", "/1e3", "$bn", 0, -1, "diff", "fred:WTREGEN", "When this account fills up it takes cash out of markets."),
    ("m2", "Money and liquidity", "M2 money supply on a year", "fred:M2SL", "yoy", "%", 1, 1, "diff", "fred:M2SL", "How fast the money people and companies hold is growing."),
    ("mmf", "Money and liquidity", "Cash in money market funds", "mmf", "level", "$T", 2, 0, "pct", "", "Cash waiting on the side, earning the overnight rate. In-house funds of companies are counted."),
    ("margin", "Money and liquidity", "Margin debt", "margin", "level", "$bn", 0, 0, "pct", "", "What investors have borrowed against their stocks. Fast growth has come near market tops."),

    ("gdp", "Economy", "GDP growth, yearly rate", "fred:A191RL1Q225SBEA", "level", "%", 1, 1, "diff", "fred:A191RL1Q225SBEA", "How fast the US economy grew in the last reported quarter."),
    ("now", "Economy", "GDP this quarter, Atlanta Fed", "fred:GDPNOW", "level", "%", 1, 1, "", "fred:GDPNOW", "A running estimate from the reports so far."),
    ("pay", "Economy", "Jobs added in the month", "fred:PAYEMS", "step", "K", 0, 1, "diff", "fred:PAYEMS", "Jobs employers added, from the monthly jobs report."),
    ("un", "Economy", "Unemployment rate", "fred:UNRATE", "level", "%", 1, -1, "diff", "fred:UNRATE", "The share of people who want work and have none."),
    ("claims", "Economy", "New jobless claims", "fred:ICSA", "/1e3", "K", 0, -1, "pct", "fred:ICSA", "People who asked for benefits for the first time last week. The quickest look at layoffs."),
    ("cpi", "Economy", "Inflation (CPI)", "fred:CPIAUCSL", "yoy", "%", 1, -1, "diff", "fred:CPIAUCSL", "What prices rose over twelve months."),
    ("core", "Economy", "Core inflation (CPI)", "fred:CPILFESL", "yoy", "%", 1, -1, "diff", "fred:CPILFESL", "Inflation without food and energy."),
    ("pce", "Economy", "Core inflation the Fed watches (PCE)", "fred:PCEPILFE", "yoy", "%", 1, -1, "diff", "fred:PCEPILFE", "The Fed's own measure. Its goal is 2%."),
    ("retail", "Economy", "Retail sales on a year", "fred:RSAFS", "yoy", "%", 1, 1, "diff", "fred:RSAFS", "What people spend in shops and online, prices included."),
    ("ip", "Economy", "Factory output on a year", "fred:INDPRO", "yoy", "%", 1, 1, "diff", "fred:INDPRO", "What factories, mines and power plants make."),
    ("mood", "Economy", "Consumer mood, Michigan", "fred:UMCSENT", "level", "", 1, 1, "diff", "fred:UMCSENT", "How people feel about their money and the economy."),
    ("sahm", "Economy", "Recession sign (Sahm rule)", "fred:SAHMREALTIME", "level", "", 2, -1, "diff", "fred:SAHMREALTIME", "At 0.50 or more unemployment has risen the way it does early in a recession."),
    ("surp", "Economy", "US reports against forecasts", "surprise", "level", "", 0, 1, "diff", "", "Above zero, reports beat what was expected."),

    ("pe", "Prices of stocks", "S&P 500 price to earnings", "spx:pe", "level", "x", 1, 0, "diff", "", "What you pay for a dollar of the last year's profit."),
    ("cape", "Prices of stocks", "Shiller price to earnings", "cape", "level", "x", 1, 0, "diff", "", "Price against ten years of profit after inflation. High has meant thinner returns over the next ten years."),
    ("dy", "Prices of stocks", "S&P 500 dividend yield", "spx:dy", "level", "%", 2, 0, "diff", "", "Dividends of the last year against the price."),
    ("erp", "Prices of stocks", "Earnings yield minus 10-year", "erp", "level", "%", 2, 1, "diff", "", "Profit per dollar of stock less the 10-year yield. Below zero, bonds pay more than stocks earn."),
    ("top10", "Prices of stocks", "Ten largest, share of the S&P 500", "spx:top10", "level", "%", 1, 0, "diff", "", "How much of the index hangs on ten companies."),

    ("a200", "How many stocks take part", "S&P 500 stocks above their 200-day line", "breadth:200", "level", "%", 0, 1, "diff", "", "Under half, most stocks are falling even if the index holds up."),
    ("a50", "How many stocks take part", "S&P 500 stocks above their 50-day line", "breadth:50", "level", "%", 0, 1, "diff", "", "The same over two months. Under 20% has often been near a low."),
]
FRED_MORE = sorted({r[3][5:] for r in ROWS if r[3].startswith("fred:")} | {"RRPONTSYD"})
DOCS = {"crisis": "data/crisis-score.json", "crisis_history": "data/crisis-scorecard-history.json", "riskon": "data/risk-on-off/history.json", "riskon_now": "data/risk-on-off.json", "mmf": "data/money-fund-flows/history.json", "margin": "data/leverage-pulse.json",
        "surprise": "data/surprise-index.json", "money": "data/sp500-money.json", "breadth": "data/sp500-breadth.json",
        "boom": "data/boom-signs.json", "hide": "data/where-to-hide.json", "his": "data/khalid-indicators.json", "cycle": "data/market-cycle.json", "theme": "data/theme-heat.json", "dates": "data/flow-dates.json"}


def iso(d):
    """"2026-11" is a month: its first day, as FRED dates them."""
    return d + "-01" if len(d) == 7 else d[:10]


def back(rows, d, slack=45):
    """The reading a year before day d: the last one at or before it, None when the record has a hole there."""
    want = (date.fromisoformat(d) - timedelta(days=365)).isoformat()
    i = bisect_right(rows, (want, float("inf"))) - 1
    if i < 0 or (date.fromisoformat(want) - date.fromisoformat(rows[i][0])).days > slack:
        return None
    return rows[i][1]


def yoy(rows):
    """Per cent on a year for a monthly series: the same month a year before, by its own date."""
    at = dict(rows)
    out = []
    for d, v in rows:
        p = at.get(f"{int(d[:4]) - 1}{d[4:]}")
        if p:
            out.append((d, (v / p - 1) * 100))
    return out


def step_of(rows):
    """How often a series comes: d, w, m or q, from the middle distance of its last readings."""
    g = sorted((date.fromisoformat(b[0]) - date.fromisoformat(a[0])).days for a, b in zip(rows[-25:], rows[-24:]))
    m = g[len(g) // 2] if g else 1
    return "d" if m <= 4 else "w" if m <= 10 else "m" if m <= 45 else "q"


def netliq(fred):
    """The Fed's balance sheet less the Treasury's cash and the reverse repo, on the balance sheet's own Wednesdays, in trillions."""
    a, t, r = (sorted(fred.get(k) or []) for k in ("WALCL", "WTREGEN", "RRPONTSYD"))
    out = []
    for d, v in a:
        i, j = bisect_right(t, (d, float("inf"))) - 1, bisect_right(r, (d, float("inf"))) - 1
        if i < 0 or d < "2003-02-07":               # the reverse repo starts then; before, it was not in use
            continue
        out.append((d, v / 1e6 - t[i][1] / 1e6 - (r[j][1] / 1e3 if j >= 0 else 0)))
    return out


def rows_of(where, fred, docs):
    """[(day, reading)] of one row's source, oldest first."""
    if where.startswith("fred:"):
        return fred.get(where[5:]) or []
    g = lambda k: docs.get(k) or {}                                     # noqa: E731
    if where == "netliq":
        return netliq(fred)
    if where == "crisis":
        h, now = g("crisis_history"), g("crisis")
        out = [(d, v) for d, v in zip(h.get("weeks") or [], h.get("crisis_score") or []) if v is not None]
        raw = (now.get("without_lists") or {}).get("score", now.get("score"))
        if raw is not None and now.get("as_of"):                        # held against its own past without his watchlists: that past has none
            out = [x for x in out if x[0] < now["as_of"]] + [(now["as_of"], raw)]
        return out
    if where == "riskon":
        h, now = g("riskon"), g("riskon_now").get("call") or {}
        sc, of = h.get("score") or [], now.get("of") or 22              # score = (on - off) / of; the count itself is kept for today only
        out = [(d, round((s + 1) / 2 * of)) for d, s in zip(h.get("d") or [], sc) if s is not None]
        day = g("riskon_now").get("as_of")
        return [x for x in out if x[0] < day] + [(day, now["on"])] if day and now.get("on") is not None else out
    if where == "margin":
        return [(iso(x[0]), x[1]) for x in (g("margin").get("margin") or {}).get("series") or [] if x[1] is not None]
    if where == "surprise":
        h = g("surprise").get("history") or {}
        out = [(d, v) for d, v in zip(h.get("days") or [], ((h.get("series") or {}).get("US") or {}).get("g") or []) if v is not None]
        now = g("surprise").get("head") or {}
        return [x for x in out if x[0] < now["as_of"]] + [(now["as_of"], now["us_growth"])] if now.get("as_of") and now.get("us_growth") is not None else out
    if where == "mmf":
        return mmf(g("mmf"))
    m = g("money")
    col = {c: i for i, c in enumerate(m.get("cols") or [])}
    if where.startswith("spx:") and where[4:] in col:
        return [(r[0], r[col[where[4:]]]) for r in m.get("rows") or [] if r[col[where[4:]]] is not None]
    if where == "cape":
        return [(iso(r[0]), r[4]) for r in m.get("shiller") or [] if len(r) > 4 and r[4]]
    if where == "erp" and "pe" in col:
        y = sorted(fred.get("DGS10") or [])
        out = []
        for r in m.get("rows") or []:
            i = bisect_right(y, (r[0], float("inf"))) - 1
            if r[col["pe"]] and i >= 0:
                out.append((r[0], 100 / r[col["pe"]] - y[i][1]))
        return out
    if where.startswith("breadth:"):
        b = g("breadth")
        c = {x: i for i, x in enumerate(b.get("cols") or [])}
        a, n = c.get("a" + where[8:]), c.get("n" + where[8:])
        return [(r[0], 100 * r[a] / r[n]) for r in b.get("rows") or [] if a and r[n] and r[n] > 250] if a else []
    return []


def mmf(h):
    """What all money market funds hold in trillions at each month's end, from their own filings. The industry's weekly total leaves out
    companies' in-house funds, so the two are never put on one line."""
    cols = (h.get("cols") or {}).get("m") or []
    return [(end_of(r[0]), r[cols.index("a_all")] / 1e3) for r in h.get("m") or [] if r[cols.index("a_all")]] if "a_all" in cols else []


def end_of(m):
    y, k = int(m[:4]), int(m[5:7])
    return (date(y + k // 12, k % 12 + 1, 1) - timedelta(days=1)).isoformat()


def work(rows, how):
    rows = sorted((d, v) for d, v in rows if v is not None)
    if how == "yoy":
        return yoy(rows)
    if how == "step":
        return [(b[0], b[1] - a[1]) for a, b in zip(rows, rows[1:])]
    if how.startswith("/"):
        return [(d, v / float(how[1:])) for d, v in rows]
    return rows


def thin(rows, most):
    """At most so many readings, evenly spread, the last one always in."""
    if len(rows) <= most:
        return rows
    k = (len(rows) - 1) / (most - 1)
    return [rows[round(i * k)] for i in range(most)]


def monthly(rows, start="1996-01"):
    """The last reading of each month since 1996 as [first month, values], a month without one is empty."""
    last = {}
    for d, v in rows:
        if d[:7] >= start:
            last[d[:7]] = v
    if not last:
        return None
    y, m = map(int, min(last).split("-"))
    out, z = [], max(last)
    first = f"{y}-{m:02d}"
    while f"{y}-{m:02d}" <= z:
        out.append(last.get(f"{y}-{m:02d}"))
        y, m = (y, m + 1) if m < 12 else (y + 1, 1)
    return [first, out]


def heads(docs):
    """One line for each daily call whose own document is large, so the phone opens those only when he taps."""
    g, out = lambda k: docs.get(k) or {}, {}                              # noqa: E731
    ind = [x for x in g("boom").get("industries") or [] if x.get("s") is not None]
    if ind:
        ind.sort(key=lambda x: -x["s"])
        out["boom"] = {"d": g("boom").get("as_of"), "best": [[x["n"], x["s"]] for x in ind[:3]], "worst": [[x["n"], x["s"]] for x in ind[::-1][:3]]}
    a = [x for x in g("hide").get("assets") or [] if x.get("cr") and x.get("id") != "SP500"]
    ok = sorted(((x["n"], sum(c[0] >= 0 for c in x["cr"] if c), sum(1 for c in x["cr"] if c), sum(c[0] for c in x["cr"] if c)) for x in a), key=lambda r: (-r[1] / max(1, r[2]), -r[3] / max(1, r[2])))
    if ok:
        out["hide"] = {"d": g("hide").get("as_of"), "best": [[r[0], r[1], r[2]] for r in ok if r[2] >= 8][:3]}
    i = [x for x in g("his").get("items") or [] if (x.get("today") or {}).get("v") is not None]
    if i:
        hi = g("his").get("high") or 80
        out["his"] = {"d": g("his").get("as_of"), "n": len(i), "danger": sum(x["kind"] == "danger" and x["today"]["v"] >= hi for x in i), "chance": sum(x["kind"] == "chance" and x["today"]["v"] >= hi for x in i), "of_danger": sum(x["kind"] == "danger" for x in i), "of_chance": sum(x["kind"] == "chance" for x in i)}
    r = g("cycle").get("rows") or []
    us = next((x for x in r if x.get("id") == "SPX"), None)
    if us:
        out["cycle"] = {"d": us.get("asof"), "state": us["state"], "since": us["since"], "age": us["age"], "gain": us["gain"], "flip": us.get("to_flip"), "bulls": sum(x.get("state") == "bull" for x in r), "of": len(r)}
    t = sorted((x for x in g("theme").get("themes") or [] if x.get("kind") == "theme"), key=lambda x: -(x.get("heat") or 0))
    if t:
        out["theme"] = {"d": g("theme").get("as_of"), "best": [[x["name"], round(x["heat"])] for x in t[:3]], "worst": [[x["name"], round(x["heat"])] for x in t[::-1][:2]]}
    return out


def dates(doc, today, days=45):
    """Market days the calendar of reports does not know: options expiries, index changes, quarter ends. [day, kind, title, what happens]."""
    end = (date.fromisoformat(today) + timedelta(days=days)).isoformat()
    return [[e["date"], e.get("kind"), e["title"], e.get("sub") or ""] for e in (doc or {}).get("events") or [] if today <= e.get("date", "") <= end and e.get("kind") != "month_end"]


def build(fred, docs, today):
    """(the board, the long lines)."""
    out, hist, miss = [], {}, []
    for rid, grp, name, where, how, unit, dec, side, ykind, sym, say in ROWS:
        rows = work(rows_of(where, fred, docs), how)
        if len(rows) < 5:
            miss.append(name)
            continue
        d, v = rows[-1]
        s = step_of(rows)
        prev = rows[-6 if s == "d" and len(rows) > 6 else -2]              # a daily reading is held against the week before
        y = back(rows, d, 45 if s in "dw" else 100)
        since = [x for x in rows if x[0] >= "1996"]
        below = sum(x[1] < v for x in since) + sum(x[1] == v for x in since) / 2
        year0 = (date.fromisoformat(d) - timedelta(days=730 if s != "q" else 3650)).isoformat()
        line = thin([x for x in rows if x[0] >= year0], 60)
        r = {"id": rid, "g": grp, "n": name, "v": round(v, dec + 1), "u": unit, "dec": dec, "d": d, "s": s, "side": side, "chg": round(v - prev[1], dec + 2), "was": prev[0],
             "yr": None if y is None or not ykind else round(v - y, dec + 1) if ykind == "diff" else round((v / y - 1) * 100, 1) if y else None, "yk": ykind or None, "rank": round(100 * below / len(since)) if len(since) >= 20 else None, "from": since[0][0][:4] if since else None,
             "sp": [round(x[1], dec + 1) for x in line], "say": say}
        if sym:
            r["sym"] = sym
        if rid == "crisis" and (docs.get("crisis") or {}).get("without_lists"):          # the score he sees everywhere, with his watchlists in it
            r["v"] = docs["crisis"]["score"]
        out.append(r)
        m = monthly(rows)
        if m:
            hist[rid] = [m[0], [None if x is None else round(x, dec + 1) for x in m[1]]]
    return {"groups": GROUPS, "rows": out, "calls": heads(docs), "dates": dates(docs.get("dates"), today), "missing": miss, "as_of": max((r["d"] for r in out), default=today)}, {"series": hist}
