"""Pure shaping for the Sharadar desk: a day's board, a ticker's tables and a page of raw rows. No network, no storage."""
import re

TICKER = re.compile(r"^[A-Z][A-Z0-9.\-]{0,11}$")
DAY = re.compile(r"^(19|20)\d\d-(0[1-9]|1[0-2])-(0[1-9]|[12]\d|3[01])$")
# Form 4 codes for a trade on the open market; everything else is a grant, an option, a gift, tax ...
CODES = {"P": "bought", "S": "sold", "A": "granted", "M": "option used", "F": "kept back for tax", "G": "gift", "D": "returned to the company",
         "C": "converted", "X": "option used", "J": "other", "W": "inherited", "I": "plan trade", "U": "tendered", "L": "small purchase"}
KEYS = {"SEP": "date", "SFP": "date", "DAILY": "date", "METRICS": "date", "SF1": "datekey", "SF2": "filingdate", "SF3": "calendardate", "SF3A": "calendardate",
        "SF3B": "calendardate", "ACTIONS": "date", "EVENTS": "date", "SP500": "date", "TICKERS": None, "INDICATORS": None}
FIN_TEXT = {"ticker", "dimension", "calendardate", "date", "datekey", "reportperiod", "fiscalperiod", "lastupdated"}
BOARD = ("t", "name", "sector", "kind", "sp", "price", "d1", "y1", "ytd", "y5", "mcap", "pe", "ps", "pb", "evebitda", "dy", "hi", "lo", "beta", "ma200")


def num(x):
    if x in (None, ""):
        return None
    try:
        v = float(x)
    except (TypeError, ValueError):
        return None
    if v != v or v in (float("inf"), float("-inf")):
        return None
    return int(v) if v.is_integer() and abs(v) < 1e15 else round(v, 6)


def ratio(a, b):
    return round(a / b - 1, 5) if isinstance(a, (int, float)) and isinstance(b, (int, float)) and b > 0 else None


def names(tickers):
    """The company list as {ticker: (name, sector, kind, delisted, first day, last day, exchange, category)}; stocks win over filers."""
    cols = {c: i for i, c in enumerate(tickers.get("columns") or [])}
    out = {}
    for want in ("SEP", "SFP"):
        for r in tickers.get("rows") or []:
            t = r[cols["ticker"]]
            if r[cols["table"]] != want or not t or t in out:
                continue
            out[t] = (r[cols["name"]], r[cols["sector"]], "stock" if want == "SEP" else "fund", str(r[cols["isdelisted"]]).upper() == "Y",
                      r[cols["firstpricedate"]], r[cols["lastpricedate"]], r[cols["exchange"]], r[cols["category"]])
    return out


def find(who, q, rank=None, n=20):
    q = (q or "").strip().upper()
    if not q:
        return []
    rank, hit = rank or {}, []
    for t, x in who.items():
        nm = str(x[0] or "").upper()
        s = 0 if t == q else 1 if t.startswith(q) else 2 if nm.startswith(q) else 3 if len(q) > 2 and q in nm else None
        if s is not None:
            hit.append((s, x[3], -(rank.get(t) or 0), len(t), t))
    return [{"t": h[4], "name": who[h[4]][0], "kind": who[h[4]][2], "gone": who[h[4]][3], "last": who[h[4]][5]} for h in sorted(hit)[:n]]


def part(v):
    """Sharadar's METRICS table gives returns and yields in percent (measured Dec 24 2026); the page takes a share."""
    v = num(v)
    return None if v is None else round(v / 100, 6)


def board(day, today, before, funds, funds_before, value, metrics, who, sp500, floor=300, n_funds=250):
    """One row a name. S&P 500 fund first, then members by market value, then other companies, then funds by money traded."""
    sp, rows = set(sp500), []
    m = {}
    for r in metrics:
        if str(r.get("date") or "") >= str((m.get(r.get("ticker")) or {}).get("date") or ""):
            m[r.get("ticker")] = r

    def one(t, bars, old, kind):
        b, x, v, w = bars[t], m.get(t) or {}, value.get(t) or [None] * 7, who.get(t) or (None,) * 8
        dy = part(x.get("dividendyieldtrailing"))
        return [t, w[0], w[1], kind, 1 if t in sp else 0, b[3], ratio(b[5], (old.get(t) or [None] * 7)[5]), part(x.get("return1y")), part(x.get("returnytd")),
                part(x.get("return5y")), v[0], v[2], v[4], v[3], v[6], dy, num(x.get("high52w")), num(x.get("low52w")), num(x.get("beta5y")) if num(x.get("beta5y")) is not None else num(x.get("beta1y")),
                num(x.get("ma200d"))]

    stocks = [one(t, today, before, "stock") for t in today]
    members = sorted((r for r in stocks if r[4]), key=lambda r: -(r[10] or 0))
    rest = sorted((r for r in stocks if not r[4] and (r[10] or 0) >= floor), key=lambda r: -(r[10] or 0))
    traded = sorted(funds, key=lambda t: -((funds[t][3] or 0) * (funds[t][4] or 0)))[:n_funds]
    fr = [one(t, funds, funds_before, "fund") for t in traded if t != "SPY"]
    if "SPY" in funds:
        rows.append(one("SPY", funds, funds_before, "fund"))
    return {"day": day, "columns": list(BOARD), "rows": rows + members + rest + fr, "members": len(members), "others": len(rest), "funds": len(fr)}


def bars(rows):
    """Daily bars oldest first: day, open, high, low, close, volume (split adjusted), close with dividends put back, close as traded."""
    out = {}
    for r in rows:
        d = (r.get("date") or "")[:10]
        if d:
            out[d] = [d] + [num(r.get(c)) for c in ("open", "high", "low", "close", "volume", "closeadj", "closeunadj")]
    return {"columns": ["day", "open", "high", "low", "close", "volume", "closeadj", "closeunadj"], "rows": [out[d] for d in sorted(out)]}


def values(rows):
    cols = ("marketcap", "ev", "pe", "pb", "ps", "evebit", "evebitda")
    out = {(r.get("date") or "")[:10]: [num(r.get(c)) for c in cols] for r in rows if r.get("date")}
    return {"columns": ["day"] + list(cols), "rows": [[d] + out[d] for d in sorted(out)]}


def statements(rows, guide=None):
    """Every column Sharadar sends, by dimension, oldest first. AR = as first reported, MR = as later restated; Q, T, Y = quarter, trailing year, year."""
    rows = [r for r in rows if r.get("dimension")]
    drop = {"ticker", "dimension", "date", "lastupdated"}
    cols = ["calendardate", "datekey", "reportperiod", "fiscalperiod"]
    have = {}
    for r in rows:
        for k, v in r.items():
            if k not in drop and k not in cols and num(v) is not None:
                have[k] = 1
    order = [k for k in (guide or []) if k in have] + sorted(k for k in have if k not in (guide or []))
    out = {}
    for r in rows:
        out.setdefault(r["dimension"], {})[(str(r.get("calendardate"))[:10], str(r.get("datekey"))[:10])] = [r.get(c) for c in cols] + [num(r.get(k)) for k in order]
    return {"columns": cols + order, "dims": {d: [x[k] for k in sorted(x)] for d, x in sorted(out.items())}}


def insiders(rows, keep=400):
    """Newest filings, and open-market buying and selling by the month filed since the record begins."""
    seen, by = {}, {}
    for r in rows:
        seen[(r.get("filingdate"), r.get("ownername"), r.get("formtype"), r.get("rownum"), r.get("transactiondate"))] = r
    al = sorted(seen.values(), key=lambda r: (str(r.get("filingdate")), str(r.get("transactiondate"))), reverse=True)
    for r in al:
        c = str(r.get("transactioncode") or "")[:1]
        if c in ("P", "S") and str(r.get("securityadcode") or "N").startswith("N"):
            m = by.setdefault(str(r.get("filingdate"))[:7], [set(), set(), 0, 0])
            i = 0 if c == "P" else 1
            m[i].add(r.get("ownername"))
            m[2 + i] += abs(num(r.get("transactionvalue")) or 0)
    cols = ["filed", "traded", "who", "role", "what", "shares", "price", "value", "left", "form"]

    def role(r):
        x = [r.get("officertitle")] if r.get("officertitle") else []
        if str(r.get("isdirector")).upper() == "Y":
            x.append("director")
        if str(r.get("istenpercentowner")).upper() == "Y":
            x.append("10% owner")
        return ", ".join(x) or None

    def what(r):
        c = str(r.get("transactioncode") or "")[:1]
        return CODES.get(c, "holds" if not c else c)

    return {"total": len(al), "first": str(al[-1].get("filingdate"))[:10] if al else None, "columns": cols,
            "rows": [[r.get("filingdate"), r.get("transactiondate"), r.get("ownername"), role(r), what(r), num(r.get("transactionshares")),
                      num(r.get("transactionpricepershare")), num(r.get("transactionvalue")), num(r.get("sharesownedfollowingtransaction")), r.get("formtype")] for r in al[:keep]],
            "months": [[m, len(x[0]), len(x[1]), round(x[2]), round(x[3])] for m, x in sorted(by.items())]}


def positions(text, ticker):
    """{fund id: [units, value]} of the shares held in one ticker, and the puts and calls, from a quarter's file (ticker first column)."""
    head, _, body = text.partition(b"\n")
    cols = {c: i for i, c in enumerate(head.decode("utf-8-sig").strip().split(","))}
    out = {"SHR": {}, "PUT": {}, "CLL": {}}                      # a fund's own units (FND) are shares here
    ti, ii, si, ui, vi = (cols[c] for c in ("ticker", "investorid", "securitytype", "units", "value"))
    want = ticker.encode()
    rx = re.compile(rb"^[^\n]*(?<![^,\n])" + re.escape(want) + rb"(?=,)[^\n]*$", re.M) if ti else re.compile(rb"^" + re.escape(want) + rb",[^\n]*$", re.M)
    for hit in rx.finditer(body):
        p = hit.group(0).decode("utf-8", "replace").strip().split(",")
        kind = "SHR" if len(p) == len(cols) and p[si] == "FND" else p[si] if len(p) == len(cols) else None
        if kind not in out or p[ti] != ticker:
            continue
        x = out[kind].setdefault(p[ii], [0, 0])
        x[0] += num(p[ui]) or 0
        x[1] += num(p[vi]) or 0
    return out


def split_factor(now, old):
    """A split moves every fund's shares by the same factor: the middle fund's change, when it is far from one."""
    r = sorted(now[i][0] / old[i][0] for i in now if i in old and old[i][0])
    m = r[len(r) // 2] if len(r) >= 5 else 1.0
    return m if m >= 1.3 or m <= 0.77 else 1.0


def plain(x):
    """A fund's line is filed in thousands of shares and millions of dollars; here in shares and dollars."""
    return [None if x[0] is None else round(x[0] * 1e3), None if x[1] is None else round(x[1] * 1e6)]


def holders(now, before, year, names_of, keep=150):
    """Biggest holders first: shares, value, change on the quarter and on the year (None = that fund did not file then)."""
    filed_q, filed_y = before.get("filers"), year.get("filers")
    cur, q, y = now["SHR"], before.get("SHR") or {}, year.get("SHR") or {}

    fq, fy = split_factor(cur, q), split_factor(cur, y)

    def ch(i, old, filed, f):
        if filed is None or i not in filed:
            return None
        o = (old.get(i) or [0])[0]
        return "new" if not o else round(cur[i][0] / (o * f) - 1, 4)

    top = sorted(cur, key=lambda i: -cur[i][1])
    gone = sorted((i for i in q if i not in cur and (now.get("filers") is None or i in now["filers"])), key=lambda i: -q[i][1])[:25]
    return {"n": len(cur), "n_year": len(y), "columns": ["fund", "shares", "value", "on_quarter", "on_year"],
            "rows": [[names_of.get(i) or i] + plain(cur[i]) + [ch(i, q, filed_q, fq), ch(i, y, filed_y, fy)] for i in top[:keep]],
            "sold_out": [[names_of.get(i) or i] + plain(q[i]) for i in gone]}


def fund_totals(rows):
    """Quarter by quarter: funds holding it, shares, value, and options. An ETF is reported as fund units (fnd), a company as shares (shr)."""
    out = {}
    for r in rows:
        q = str(r.get("calendardate"))[:10]
        both = lambda k, how: how([v for v in (num(r.get("shr" + k)), num(r.get("fnd" + k))) if v is not None] or [0]) or None  # noqa: B023,E731
        out[q] = [q, both("holders", max), both("units", sum), both("value", sum)] + [num(r.get(c)) for c in ("putvalue", "cllvalue", "totalvalue", "percentoftotal")]
    return {"columns": ["quarter", "holders", "shares", "value", "puts", "calls", "total", "share_of_all"], "rows": [out[q] for q in sorted(out)]}


def news(actions, events, codes):
    """Company actions and filed events in one list, newest first."""
    a = [[str(r.get("date"))[:10], "action", str(r.get("action") or "").replace("_", " "), num(r.get("value")), r.get("contraticker") or None, r.get("contraname") or None] for r in actions]
    e = []
    for r in events:
        ks = [k for k in re.split(r"[|,; ]+", str(r.get("eventcodes") or "")) if k]
        e.append([str(r.get("date"))[:10], "event", "; ".join(codes.get(k) or "code " + k for k in ks), None, None, None])
    return {"columns": ["day", "from", "what", "value", "other", "other_name"], "rows": sorted(a + e, key=lambda x: x[0], reverse=True)}


def table_page(table, rows, limit, guide=None, rank=None, max_bytes=3_600_000):
    """A page of raw rows newest first (on one day the S&P 500 fund, its members, then the rest by size), columns in Sharadar's order. Cut to `limit` rows and to a size the page can carry."""
    rows = list(rows)
    twins = {"datekey", "filingdate", "calendardate"} if table != "SF1" else {"datekey"}
    cols = []
    for r in rows[:50]:
        for k in r:
            if k not in cols and not (k in twins and "date" in r):
                cols.append(k)
    if guide:
        cols = [c for c in cols if c in guide or c in FIN_TEXT] + [c for c in cols if c not in guide and c not in FIN_TEXT]
    day = KEYS.get(table)
    if day:
        rk = rank or {}
        rows.sort(key=lambda r: (str(r.get(day) or r.get("date") or "")[:10], rk.get(r.get("ticker"), (0, 0)), num(r.get("totalvalue")) or 0), reverse=True)
    got, size = [], 0
    for r in rows[:limit]:
        x = [r.get(c) if r.get(c) != "" else None for c in cols]
        size += sum(len(str(v)) + 3 for v in x)
        if size > max_bytes:
            break
        got.append(x)
    return {"table": table, "columns": cols, "rows": got, "of": len(rows)}
