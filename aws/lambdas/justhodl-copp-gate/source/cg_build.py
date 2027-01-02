"""The pure half of justhodl-copp-gate: what a name is, the weekly bank, and the two documents. No network, no clock."""
import re

import copp_gate as G

KEEP_WEEKS = 260                       # five years: two for the first reading, the rest to say since when
CASH = {"BIL", "BILS", "SGOV", "SHV", "TBIL", "GBIL", "USFR", "TFLO", "CLTL", "XHLF", "XBIL", "TBLL", "BILZ", "OBIL", "VBIL", "CLIP", "SGVT", "TBUX", "BOXX", "WEEK", "MMKT", "JMMF"}
CASH_NAME = re.compile(r"\b(t-?bills?|treasury bills?|0-3 month|1-3 month|3-month bill|0-1 year treasury|(treasury|government) money market|floating rate (treasury|t))\b", re.I)
NOT_STOCKS = re.compile(r"\b(bond|bonds|municipal|muni|credit|debt|loan|loans|income opportunit|high yield|mortgage|treasury|fixed income|floating rate|preferred|gold|silver|bitcoin|ether|commodit)", re.I)
OTHER_CLASS = {"Fixed Income", "Currency", "Commodities"}
STOCK, FUND, OTHER, CASHY = "s", "f", "o", "c"


def kinds(tickers, funds):
    """{ticker: (kind, sector fund or None, name)} for everything listed now. tickers = Sharadar's list, funds = data/screen/funds.json"""
    C, F = ({n: i for i, n in enumerate(d["columns"])} for d in (tickers, funds))
    known = {r[F["t"]]: r for r in funds["rows"]}
    out = {}
    for r in tickers["rows"]:
        table, t = r[C["table"]], r[C["ticker"]]
        if r[C["isdelisted"]] == "Y" or table not in ("SEP", "SFP") or not t:
            continue
        name = r[C["name"]] or ""
        if table == "SEP":
            out[t] = (STOCK, G.SECTOR_FUND.get(r[C["sector"]]), name)
            continue
        f = known.get(t)
        cls, name = (f[F["cls"]], f[F["name"]] or name) if f else (None, name)
        cash = t in CASH or (cls in (None, "Fixed Income") and bool(CASH_NAME.search(name)))
        other = cls in OTHER_CLASS or (cls is None and bool(NOT_STOCKS.search(name)))
        out.setdefault(t, (CASHY if cash else OTHER if other else FUND, None, name))
    return out


def extend(bank, days, tail, splits, renames):
    """New sessions into the weekly bank, in place. bank = {"day", "weeks": [Mondays], "names": {t: [first week's place, [closes]]}} in the share
    count of bank["day"]; tail = {day: {t: [o, h, l, close, volume, close with dividends, close as traded]}}; splits = {t: [(day, new for one old)]}
    dated after bank["day"]; renames = {new: old}."""
    names, weeks = bank["names"], bank["weeks"]
    for new, old in renames.items():
        if old in names and new not in names and days and new in tail[days[-1]]:
            names[new] = names.pop(old)
    for t, sp in splits.items():
        if t in names:
            f = 1.0
            for d, v in sp:
                if days and bank["day"] < d <= days[-1] and v > 0:
                    f *= v
            if f != 1.0:
                names[t][1] = [None if c is None else c / f for c in names[t][1]]
    for day in days:
        m = G.monday(G.day_number(day))
        while not weeks or weeks[-1] < m:
            weeks.append(weeks[-1] + 7 if weeks else m)
        w = weeks.index(m)
        for t, x in tail[day].items():
            px = x[6] if len(x) > 6 and x[6] else x[3]
            if not px or px <= 0:
                continue
            if len(x) > 6 and x[6]:
                for d, v in splits.get(t, ()):
                    if day < d <= days[-1] and v > 0:
                        px /= v
            row = names.get(t)
            if row is None:
                names[t] = [w, [px]]
                continue
            have = w - row[0]
            if have < 0:
                continue
            while len(row[1]) <= have:
                row[1].append(None)
            row[1][have] = px
    if days:
        bank["day"] = max(bank["day"], days[-1])
    cut = len(weeks) - KEEP_WEEKS
    if cut > 0:
        bank["weeks"] = weeks[cut:]
        for t in list(names):
            i, c = names[t]
            i -= cut
            if i < 0:
                c, i = c[-i:], 0
            names[t] = [i, c]
            if not any(v is not None for v in c):
                del names[t]
    return bank


def rows_of(bank, t):
    i, c = bank["names"][t]
    return [(bank["weeks"][i + k], v) for k, v in enumerate(c) if v is not None]


def sig(v):
    return None if v is None else float("%.5g" % v)


def names_doc(bank, kind, today, made):
    """data/copp-gate/names.json: {t: [kind, sector fund, 'r' | 'f' | 'y' (too new) | None, since, Copp now, four weeks ago]}"""
    rows, last = {}, None
    for t in sorted(kind):
        k, fund, _ = kind[t]
        if t not in bank["names"]:
            continue
        r = rows_of(bank, t)
        q = G.reading(r, today)
        if q["s"] is None:
            rows[t] = [k, fund, "y", None]
            continue
        last = max(last or q["w"], q["w"])
        rows[t] = [k, fund, q["s"], q["since"], q["v"], q["v4"], q["w"]]
    for t, r in rows.items():
        if len(r) > 4:
            if r.pop() != last:                     # no price in the newest finished week: no reading
                rows[t] = [r[0], fund_of(r), None, None]
    return {"engine": "justhodl-copp-gate", "version": G.VERSION, "generated_at": made, "week": last,
            "cols": ["kind: s stock, f fund of stocks, o other fund, c cash", "sector fund", "r rising, f falling, y under two years of prices", "since (Friday)", "Copp", "four weeks earlier"],
            "rows": rows}


def fund_of(r):
    return r[1]


def line(t, name, rows, today, full=False):
    """one market line: the reading, its changes of direction, and with full the weekly Copp for the page"""
    q = G.reading(rows, today)
    c = G.copp(G.weekly(rows, today))
    live = G.copp(G.weekly(rows))
    out = {"t": t, "name": name, **q, "turns": G.switches(rows, today)}
    if live and (not c or live[-1][0] > c[-1][0]):
        out["so_far"] = round(live[-1][1], 2)
    if full:
        out["hist"] = [G.iso(c[0][0]), [round(v, 1) for _, v in c]]
    return out


def document(lines, names, today, made, sources, extra=None):
    """data/copp-gate.json. lines = {"spx": line, "dxy": line, "sectors": [lines]}"""
    spx, dxy, sectors = lines["spx"], lines["dxy"], lines["sectors"]
    weeks = [x["w"] for x in (spx, dxy) if x.get("w")]
    week = min(weeks) if len(weeks) == 2 else None
    until = G.iso(G.day_number(week) + G.SLACK_DAYS) + "T23:59:00Z" if week else None
    head = {"engine": "justhodl-copp-gate", "version": G.VERSION, "generated_at": made, "week": week, "good_until": until,
            "rule": "Copp is rising once it stood higher than four weeks earlier on three Fridays in a row, and falling once it stood lower on three Fridays in a row.",
            "needs": {"stock": ["S&P 500 rising", "its sector's fund rising", "its own rising", "the dollar not rising"],
                      "fund of stocks": ["S&P 500 rising", "its own rising", "the dollar not rising"], "any other fund": ["its own rising", "the dollar not rising"]},
            "not_covered": "Treasury bill funds (cash), coins, currencies, futures and single bonds", "market": {"spx": spx, "dxy": dxy}, "sectors": sectors, "sources": sources}
    g = G.Gate(head, names, now=G._dt.datetime.fromisoformat(made.replace("Z", "+00:00")).timestamp())
    n = {"s": [0] * 5, "f": [0] * 5, "o": [0] * 5}                 # names, own rising, own and sector rising, open, without a reading
    for t, r in names["rows"].items():
        if r[0] not in n:
            continue
        v, c = g.of(t), n[r[0]]
        c[0] += 1
        c[1] += r[2] == "r"
        c[2] += r[2] == "r" and v.get("sector", "rising") == "rising"
        c[3] += v["open"]
        c[4] += r[2] not in ("r", "f")
    head["counts"] = {{"s": "stocks", "f": "stock_funds", "o": "other_funds"}[k]: dict(zip(("names", "own_rising", "own_and_sector_rising", "open", "no_reading"), v)) for k, v in n.items()}
    head["now"] = g.market()
    head.update(extra or {})
    return head
