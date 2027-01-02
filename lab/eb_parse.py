"""What fund issuers publish about their own funds, read into one shape. Pure: text in, rows out.

A fund's net flow on a day is the shares it created or redeemed times its NAV. The issuer is the one that knows
its shares outstanding, and most of the large ones publish it every day:

  iShares        one catalogue of every fund (NAV and net assets; shares = net assets / NAV), and one workbook a
                 fund with its holdings and every day's NAV and shares outstanding since inception
  State Street   one catalogue of every fund (NAV, net assets in $ millions), and one workbook a fund with every
                 day's NAV, shares outstanding and net assets since inception
  Invesco        one small document a fund (NAV, shares outstanding, net assets), one of its holdings, and one list
                 of every day's NAV and net assets since inception
  ProShares      one file a fund, newest day first (NAV, shares outstanding in thousands, net assets)
  Direxion       one file a fund: shares outstanding, then the holdings
  FMP            (not an issuer) its market value / price for every US-listed fund - the issuer's shares as of a
                 day some days back, refreshed every few days: the tier below, for funds no issuer file covers

Every reader returns ledger rows [date, nav, shares, net assets] and refuses a file whose shape it does not know.
No holding row keeps a CUSIP, ISIN or SEDOL.

The day a count belongs to (measured against ETF Global over 39 sessions, ops 7115): a fund's own books count a
day's creations in the NEXT day's shares, so most funds' histories run one session behind ETF Global's dating of the
same count (State Street 140 funds of 188, Invesco 207 of 251); a trust that holds metal, and some others, are
dated the same day. A row here keeps the issuer's own date. Over the days both have, the two sources' flows sum to
within half a percent of a fund's assets on 93% of funds.
"""
from datetime import date
import csv
import html
import io
import json
import math
import re
import zipfile

SCHEMA = "etf-bank.v1"
VERSION = "1.1.0"
KEEP_ROWS = 420                 # days of ledger kept per fund and source
MONTHS = {m: i + 1 for i, m in enumerate("jan feb mar apr may jun jul aug sep oct nov dec".split())}
ISSUER_WORDS = {"ishares": "iShares", "invesco": "Invesco", "proshares": "ProShares", "direxion": "Direxion", "state": "State Street", "spdr": "State Street",
                "vanguard": "Vanguard", "first": "First Trust", "ft": "First Trust", "global": "Global X", "schwab": "Schwab", "jpmorgan": "JPMorgan",
                "fidelity": "Fidelity", "wisdomtree": "WisdomTree", "vaneck": "VanEck", "dimensional": "Dimensional", "avantis": "Avantis", "ark": "ARK",
                "innovator": "Innovator", "pacer": "Pacer", "franklin": "Franklin Templeton", "goldman": "Goldman Sachs", "pgim": "PGIM", "xtrackers": "DWS",
                "graniteshares": "GraniteShares", "yieldmax": "YieldMax", "roundhill": "Roundhill", "amplify": "Amplify", "simplify": "Simplify",
                "defiance": "Defiance", "kraneshares": "KraneShares", "calamos": "Calamos", "harbor": "Harbor", "capital": "Capital Group", "pimco": "PIMCO",
                "t.": "T. Rowe Price", "american": "American Century", "nuveen": "Nuveen", "columbia": "Columbia", "bny": "BNY Mellon", "victoryshares": "VictoryShares",
                "northern": "Northern Trust", "flexshares": "Northern Trust", "allianzim": "Allianz", "hartford": "Hartford", "virtus": "Virtus", "alps": "ALPS",
                "neos": "NEOS", "tradr": "Tradr", "leverage": "Leverage Shares", "themes": "Themes", "corgi": "Corgi", "ipath": "iPath", "microsectors": "MicroSectors",
                "etracs": "ETRACS", "ubs": "UBS", "john": "John Hancock", "advisorshares": "AdvisorShares", "putnam": "Putnam", "principal": "Principal"}
DROP = re.compile(r"cusip|isin|sedol|figi", re.I)


class NotHandled(Exception):
    """The file is not the shape this reader was written for."""


def num(x):
    """'1,158,450,000.00', '$716.71', {'r': 731.39} -> float; '--', '' or text -> None."""
    if isinstance(x, dict):
        x = x.get("r")
    if isinstance(x, (int, float)):
        return float(x) if math.isfinite(x) else None
    s = re.sub(r"[,$%\s]", "", str(x or ""))
    if not s or s in ("-", "--", "N/A", "n/a"):
        return None
    try:
        v = float(s)
    except ValueError:
        return None
    return v if math.isfinite(v) else None


def iso(text):
    """20261127, '2026-11-27', '11/27/2026', '11/27/2026 12:00:00 AM', 'Nov 27, 2026', 'Nov 25 2026', '27-Nov-2026' -> '2026-11-27'; else None."""
    if isinstance(text, dict):
        text = text.get("r")
    s = str(text or "").strip()
    m = re.fullmatch(r"(\d{4})(\d{2})(\d{2})", s)
    if not m:
        m = re.match(r"(\d{4})-(\d{2})-(\d{2})", s)
    if m:
        y, mo, d = int(m.group(1)), int(m.group(2)), int(m.group(3))
    else:
        m = re.match(r"(\d{1,2})/(\d{1,2})/(\d{4})", s)
        if m:
            y, mo, d = int(m.group(3)), int(m.group(1)), int(m.group(2))
        else:
            m = re.match(r"([A-Za-z]{3})[a-z]*\.? (\d{1,2}),? (\d{4})", s)
            if m and m.group(1).lower() in MONTHS:
                y, mo, d = int(m.group(3)), MONTHS[m.group(1).lower()], int(m.group(2))
            else:
                m = re.match(r"(\d{1,2})-([A-Za-z]{3})-(\d{4})$", s)                       # State Street's history writes 27-Nov-2026
                if not m or m.group(2).lower() not in MONTHS:
                    return None
                y, mo, d = int(m.group(3)), MONTHS[m.group(2).lower()], int(m.group(1))
    try:
        return date(y, mo, d).isoformat()
    except ValueError:
        return None


def issuer_of(name):
    """The fund family from the first word of a fund's name (FMP's spelling), or None."""
    words = str(name or "").replace("®", "").split()
    if not words:
        return None
    return ISSUER_WORDS.get(words[0].lower())


def row(day, nav, shares, aum=None):
    """A ledger row, or None when it is not a day's reading of a fund."""
    if not day or not nav or not shares or nav <= 0 or shares <= 0:
        return None
    return [day, round(nav, 6), round(shares, 2), round(aum if aum else nav * shares, 2)]


# ---------------------------------------------------------------------------------------------------------- catalogues
def clean_ticker(ticker):
    """A ticker as an exchange writes it: State Street's catalogue prints a trademark sign after some."""
    return re.sub(r"[^A-Z0-9.\-]", "", str(ticker or "").upper())


def is_etf(entry):
    """iShares' US catalogue also lists BlackRock's index mutual funds: an entry a share class, each with the whole fund's assets."""
    view = entry.get("productView")
    views = [str(x).lower() for x in (view if isinstance(view, (list, tuple)) else [view] if view else [])]
    if views:
        return "etf" in views
    return "MUTUAL" not in str(entry.get("productType") or "").upper()


def ishares_screener(text):
    """{ticker: {name, pid, page, asset_class, row, etf}} for every entry of iShares' US catalogue; `etf` is the catalogue's own word."""
    doc = json.loads(text)
    if not isinstance(doc, dict) or not 50 <= len(doc) <= 3000:
        raise NotHandled("iShares catalogue size")
    out = {}
    for pid, v in doc.items():
        if not isinstance(v, dict):
            continue
        t = str(v.get("localExchangeTicker") or "").strip().upper()
        if not t or t in out:
            continue
        nav, aum = num(v.get("navAmount")), num(v.get("totalNetAssetsFund") or v.get("totalNetAssets"))
        nd = iso(v.get("navAmountAsOf"))
        ad = iso(v.get("totalNetAssetsFundAsOf") or v.get("totalNetAssetsAsOf")) or nd
        r = row(nd, nav, (aum / nav) if nav and aum and nd == ad else None, aum)
        out[t] = {"name": str(v.get("fundName") or "")[:90], "pid": str(v.get("portfolioId") or pid), "page": v.get("productPageUrl"),
                  "asset_class": v.get("aladdinAssetClass"), "row": r, "etf": is_etf(v)}
    if sum(1 for v in out.values() if v["row"] and v["etf"]) < 50:
        raise NotHandled("iShares catalogue carries no NAV and net assets")
    return out


def ssga_finder(text):
    """{ticker: {name, row}} for every US fund of State Street's catalogue (net assets come in $ millions)."""
    try:
        rows = json.loads(text)["data"]["funds"]["etfs"]["datas"]
    except (KeyError, TypeError, ValueError):
        raise NotHandled("State Street catalogue structure")
    if not isinstance(rows, list) or not 20 <= len(rows) <= 2000:
        raise NotHandled("State Street catalogue size")
    out = {}
    for v in rows:
        t = clean_ticker(v.get("fundTicker"))
        if not t or v.get("domicile") != "US":
            continue
        try:
            nav, aum_m, day = float(v["nav"][1]), float(v["aum"][1]), iso(v["asOfDate"][1])
        except (KeyError, IndexError, TypeError, ValueError):
            continue
        if not str(v["aum"][0]).strip().endswith("M"):
            continue
        aum = aum_m * 1e6
        out[t] = {"name": str(v.get("fundName") or "").replace("®", "")[:90], "row": row(day, nav, aum / nav if nav else None, aum)}
    if len(out) < 20:
        raise NotHandled("State Street catalogue carries no NAV and net assets")
    return out


# ------------------------------------------------------------------------------------------------------- one fund each
def invesco_prices(text, ticker):
    """Invesco's price document of one fund -> ledger row (NAV, shares outstanding and net assets as published)."""
    doc = json.loads(text)
    if not isinstance(doc, dict) or str(doc.get("cusip") or "").upper() != ticker.upper():      # the document echoes the ticker asked for
        raise NotHandled("Invesco document is not this fund's")
    return row(iso(doc.get("effectiveDate")), num(doc.get("nav")), num(doc.get("sharesOutstanding")), num(doc.get("marketValue")))


def invesco_history(text, known=None):
    """Invesco's list of a fund's days -> rows newest first. A day gives the NAV (six places) and the net assets (to the
    cent); their quotient is the share count within a few shares in hundreds of millions (measured, ops 7115: QQQ and
    RSP to the share, PGX five shares off 373 million). The list counts every day of the calendar: a
    Saturday, a Sunday, and a day that repeats the day before to the cent (a holiday carried over) are left out.

    The list does not name its fund. `known` is a row of the same fund read from its own document: the list must hold
    that day at that NAV, or it is refused."""
    doc = json.loads(text)
    if not isinstance(doc, list) or not doc or not isinstance(doc[0], dict):
        raise NotHandled("Invesco history is not a list of days")
    days = []
    for x in doc:
        day, nav = iso(x.get("effectiveDate")), num(x.get("netAssetValue"))
        aum = num(x.get("shareclassTotalNetAssets")) or num(x.get("totalNetAssets"))
        if day and nav and aum and nav > 0 and aum > 0:
            days.append((day, nav, aum))
    days.sort()
    if known:
        same = [d for d in days if d[0] == known[0]]
        if not same or abs(same[0][1] / known[1] - 1) > 1e-4:
            raise NotHandled("Invesco history is not this fund's")
    out, prev = [], None
    for day, nav, aum in days:
        carried = prev is not None and prev[1] == nav and prev[2] == aum
        prev = (day, nav, aum)
        if carried or date.fromisoformat(day).weekday() >= 5:
            continue
        out.append(row(day, nav, float(round(aum / nav)), aum))
    if not out:
        raise NotHandled("Invesco history: no day read")
    out.reverse()
    return out


def invesco_holdings(text, ticker):
    doc = json.loads(text)
    if not isinstance(doc, dict) or str(doc.get("cusip") or "").upper() != ticker.upper() or not isinstance(doc.get("holdings"), list):
        raise NotHandled("Invesco holdings are not this fund's")
    rows = []
    for h in doc["holdings"]:
        rows.append({"t": (h.get("ticker") or None), "n": str(h.get("issuerName") or "")[:70], "w": num(h.get("percentageOfTotalNetAssets")), "q": num(h.get("units")),
                     "type": h.get("securityTypeName")})
    return {"as_of": iso(doc.get("effectiveBusinessDate") or doc.get("effectiveDate")), "rows": rows}


def proshares_nav(text, ticker):
    """The head of ProShares' NAV file of one fund -> ledger rows, newest first. A cut last line is dropped."""
    lines = text.replace("\r", "").split("\n")
    if not lines or not lines[0].startswith("Date,ProShares Name,Ticker,NAV"):
        raise NotHandled("ProShares NAV columns")
    out = []
    for rec in csv.reader(lines[1:-1] if not text.endswith("\n") else lines[1:]):
        if len(rec) < 9 or rec[2].strip().upper() != ticker.upper():
            continue
        sh = num(rec[7])
        r = row(iso(rec[0]), num(rec[3]), sh * 1000.0 if sh else None, num(rec[8]))
        if r:
            out.append(r)
    return out


def direxion_csv(text, ticker):
    """Direxion's daily file of one fund -> (shares outstanding, holdings date, holdings). No NAV in it."""
    lines = text.replace("\r", "").split("\n")
    if len(lines) < 6 or lines[1].strip().upper() != ticker.upper():
        raise NotHandled("Direxion file is not this fund's")
    m = re.match(r"Shares Outstanding:\s*([\d,\.]+)", lines[2])
    shares = num(m.group(1)) if m else None
    start = next((i for i, ln in enumerate(lines) if ln.startswith('"TradeDate"')), None)
    if start is None:
        raise NotHandled("Direxion holdings columns")
    rows, day = [], None
    for rec in csv.DictReader(io.StringIO("\n".join(lines[start:]))):
        day = day or iso(rec.get("TradeDate"))
        rows.append({"t": (rec.get("StockTicker") or "").strip() or None, "n": (rec.get("SecurityDescription") or "").strip()[:70], "q": num(rec.get("Shares")),
                     "px": num(rec.get("Price")), "mv": num(rec.get("MarketValue")), "w": num(rec.get("HoldingsPercent"))})
    return {"shares": shares, "as_of": day, "rows": rows}


# --------------------------------------------------------------------------------------------------- iShares' workbook
def _sheets(text):
    """{sheet name: [[cell, ...], ...]} of a SpreadsheetML 2003 workbook (the iShares fund download)."""
    out = {}
    for m in re.finditer(r'<(?:ss:)?Worksheet[^>]*?(?:ss:)?Name="([^"]+)"[^>]*>(.*?)</(?:ss:)?Worksheet>', text, re.S):
        rows = []
        for rw in re.findall(r"<(?:ss:)?Row[^>]*>(.*?)</(?:ss:)?Row>", m.group(2), re.S):
            cells = []
            for cm in re.finditer(r"<(?:ss:)?Cell([^>]*)>(.*?)</(?:ss:)?Cell>|<(?:ss:)?Cell([^>]*)/>", rw, re.S):
                attrs = cm.group(1) if cm.group(1) is not None else (cm.group(3) or "")
                idx = re.search(r'(?:ss:)?Index="(\d+)"', attrs)
                if idx:
                    while len(cells) < int(idx.group(1)) - 1:
                        cells.append("")
                dm = re.search(r"<(?:ss:)?Data[^>]*>(.*?)</(?:ss:)?Data>", cm.group(2) or "", re.S)
                val = re.sub(r"<[^>]+>", "", dm.group(1)) if dm else ""
                cells.append(val.replace("&amp;", "&").replace("&lt;", "<").replace("&gt;", ">").replace("&quot;", '"').replace("&#39;", "'").strip())
            rows.append(cells)
        out[m.group(1)] = rows
    return out


HOLDING_FIELDS = (("t", ("Ticker",)), ("n", ("Name",)), ("sector", ("Sector",)), ("cls", ("Asset Class",)), ("mv", ("Market Value",)),
                  ("w", ("Market Weight", "Weight (%)", "Notional Weight")), ("q", ("Quantity", "Shares", "Par Value", "Nominal")), ("px", ("Price",)),
                  ("loc", ("Location", "Location of Risk")), ("exch", ("Exchange",)), ("ccy", ("Currency", "Market Currency")), ("mat", ("Maturity",)), ("cpn", ("Coupon (%)",)))
NUMERIC = {"mv", "w", "q", "px", "cpn"}
HOLDING_FIELDS_SET = 2          # 2: the exchange a line trades on is kept. When the set grows, every workbook is due again, the largest first


def ishares_workbook(raw):
    """One iShares fund's download -> {as_of, shares, holdings rows, history rows (newest first)}."""
    text = raw.decode("utf-8", "replace") if isinstance(raw, (bytes, bytearray)) else raw
    if "<" not in text[:200] or "Worksheet" not in text:
        raise NotHandled("iShares download is not a workbook")
    sheets = _sheets(text)
    hold, hist = sheets.get("Holdings"), sheets.get("Historical")
    if hold is None and hist is None:
        raise NotHandled("iShares workbook sheets")
    hold = hold or []                    # a trust that holds metal has no holdings sheet; its history of shares is read all the same
    as_of = shares = None
    head_at = None
    for i, cells in enumerate(hold[:25]):
        if len(cells) >= 2 and cells[0].lower().startswith("fund holdings as of"):
            as_of = iso(cells[1])
        elif len(cells) >= 2 and cells[0].lower().startswith("shares outstanding"):
            shares = num(cells[1])
        elif cells and cells[0] in ("Ticker", "Name", "Issuer Ticker") and len(cells) >= 5:
            head_at = i
            break
    rows = []
    if head_at is not None:
        cols = hold[head_at]
        pick = {}
        for key, names in HOLDING_FIELDS:
            for nm in names:
                if nm in cols:
                    pick[key] = cols.index(nm)
                    break
        for cells in hold[head_at + 1:]:
            if len(cells) < len(cols) - 2 or not any(cells):
                continue
            rec = {}
            for key, j in pick.items():
                v = cells[j] if j < len(cells) else ""
                rec[key] = num(v) if key in NUMERIC else (iso(v) if key == "mat" else (v if v not in ("", "-", "--") else None))
            if rec.get("n") or rec.get("t"):
                rows.append(rec)
    history = []
    if hist and hist[0][:4] == ["As Of", "NAV per Share", "Ex-Dividends", "Shares Outstanding"]:
        for cells in hist[1:]:
            if len(cells) >= 4:
                r = row(iso(cells[0]), num(cells[1]), num(cells[3]))
                if r:
                    history.append(r)
    elif hist:
        raise NotHandled("iShares history columns")
    return {"as_of": as_of, "shares": shares, "rows": rows, "history": history}


# ---------------------------------------------------------------------------------------------------------- the ledger
def xlsx_rows(raw, limit=None):
    """The first sheet of a workbook as rows of text, each cell in its own column (a workbook leaves empty cells out),
    whatever prefix its writer gave the tags. No library."""
    try:
        zf = zipfile.ZipFile(io.BytesIO(raw))
    except zipfile.BadZipFile as exc:
        raise NotHandled("not a workbook") from exc
    tag = lambda name: r"(?:\w+:)?" + name                                      # noqa: E731
    shared = []
    if "xl/sharedStrings.xml" in zf.namelist():
        for si in re.findall(r"<%s\b[^>]*>(.*?)</%s>" % (tag("si"), tag("si")), zf.read("xl/sharedStrings.xml").decode("utf-8", "replace"), re.S):
            shared.append(html.unescape("".join(re.findall(r"<%s\b[^>]*>(.*?)</%s>" % (tag("t"), tag("t")), si, re.S))))
    sheets = sorted(n for n in zf.namelist() if re.match(r"xl/worksheets/[^/]+\.xml$", n))
    if not sheets:
        raise NotHandled("the workbook has no sheet")
    text = zf.read(sheets[0]).decode("utf-8", "replace")
    rows = []
    for body in re.findall(r"<%s\b[^>]*>(.*?)</%s>" % (tag("row"), tag("row")), text, re.S):
        cells = {}
        at = 0
        for attrs, inner in re.findall(r"<%s\b([^>]*?)(?:/>|>(.*?)</%s>)" % (tag("c"), tag("c")), body, re.S):
            ref = re.search(r'\br="([A-Z]+)\d+"', attrs)
            if ref:
                at = 0
                for ch in ref.group(1):
                    at = at * 26 + (ord(ch) - 64)
                at -= 1
            v = re.search(r"<%s\b[^>]*>(.*?)</%s>" % (tag("v"), tag("v")), inner or "", re.S)
            inline = re.findall(r"<%s\b[^>]*>(.*?)</%s>" % (tag("t"), tag("t")), inner or "", re.S)
            val = v.group(1) if v else html.unescape("".join(inline))
            if v and re.search(r'\bt="s"', attrs):
                val = shared[int(val)] if val.isdigit() and int(val) < len(shared) else ""
            elif v:
                val = html.unescape(val)
            cells[at] = val.strip()
            at += 1
        rows.append([cells.get(i, "") for i in range(max(cells) + 1)] if cells else [])
        if limit and len(rows) >= limit:
            break
    return rows


AGREE = 0.03                    # a day's NAV x shares against the net assets printed beside it: further apart than this and the columns are not what they say


def ssga_history(raw, ticker=None):
    """State Street's NAV history workbook of a fund -> (the ticker it names, rows newest first): each day's NAV, shares
    outstanding and net assets as the fund counted them, back to its first day. The lines under the table are the
    issuer's notice and are left out; a workbook that names another fund, or whose columns do not multiply out, is refused."""
    rows = xlsx_rows(raw)
    named = head_at = None
    for i, cells in enumerate(rows[:20]):
        low = [c.strip().lower().rstrip(":") for c in cells]
        if low and low[0] == "ticker symbol" and len(cells) > 1:
            named = clean_ticker(cells[1])
        if "date" in low and "nav" in low and "shares outstanding" in low:
            head_at, head = i, low
            break
    if head_at is None:
        raise NotHandled("State Street history: no table of days")
    if ticker and named and named != clean_ticker(ticker):
        raise NotHandled("State Street history names another fund")
    at = {name: head.index(name) for name in ("date", "nav", "shares outstanding")}
    at_assets = head.index("total net assets") if "total net assets" in head else None
    cell = lambda cells, i: cells[i] if i is not None and i < len(cells) else None      # noqa: E731
    out = []
    for cells in rows[head_at + 1:]:
        day = iso(cell(cells, at["date"]))
        if not day:
            continue
        r = row(day, num(cell(cells, at["nav"])), num(cell(cells, at["shares outstanding"])), num(cell(cells, at_assets)))
        if r:
            out.append(r)
    if not out:
        raise NotHandled("State Street history: no day read")
    out.sort(reverse=True)
    newest = out[0]
    if abs(newest[1] * newest[2] / newest[3] - 1) > AGREE:
        raise NotHandled("State Street history: NAV x shares is not the net assets beside it")
    return named, out


def merge(ledger, ticker, rows, name=None, exact=False):
    """Put rows into a source's ledger {ticker: {name, rows newest-first, exact days}}. A day already held is
    replaced only by an exact reading over a derived one, or by a different value (counted as a restatement).
    -> (added, restated)."""
    f = ledger.setdefault(ticker, {"name": name or "", "rows": [], "exact": []})
    if name:
        f["name"] = name
    held = {r[0]: r for r in f["rows"]}
    exact_days = set(f.get("exact") or [])
    added = restated = 0
    for r in rows:
        if not r:
            continue
        old = held.get(r[0])
        if old is None:
            held[r[0]] = r
            added += 1
        elif old[1:] != r[1:] and (exact or r[0] not in exact_days):
            if abs(old[2] - r[2]) > max(1.0, 1e-6 * old[2]):
                restated += 1
            held[r[0]] = r
        if exact:
            exact_days.add(r[0])
    f["rows"] = [held[d] for d in sorted(held, reverse=True)[:KEEP_ROWS]]
    f["exact"] = sorted(d for d in exact_days if d in held)[-KEEP_ROWS:]
    return added, restated


def changed_only(ledger, ticker, r, name=None):
    """For a reading that repeats until its source refreshes (FMP's shares): keep a row only when the shares moved."""
    f = ledger.setdefault(ticker, {"name": name or "", "rows": [], "exact": []})
    if name:
        f["name"] = name
    if not r:
        return 0
    if f["rows"] and (f["rows"][0][0] >= r[0] or abs(f["rows"][0][2] - r[2]) <= max(1.0, 1e-7 * r[2])):
        return 0
    f["rows"] = ([r] + f["rows"])[:KEEP_ROWS]
    return 1


TICKER = re.compile(r"^[A-Z0-9]{1,6}(?:[.\-/][A-Z0-9]{1,4}){0,2}$")


def id_shaped(word):
    """A word shaped like a securities identifier: nine characters ending in a digit, or twelve starting with two
    letters, with three digits or more."""
    bare = re.sub(r"[^0-9A-Za-z]", "", str(word or "")).upper()
    digits = sum(ch.isdigit() for ch in bare)
    return (len(bare) == 9 and bare[-1].isdigit() and digits >= 3) or (len(bare) == 12 and bare[:2].isalpha() and bare[-1].isdigit() and digits >= 3)


def clean_rows(rows):
    """Holdings rows without identifiers: no identifier column (no reader above keeps one), no identifier standing in
    the ticker's place (a swap or a bond line: it keeps its name and carries no ticker), none typed into a name."""
    out = []
    for r in rows:
        r = {k: v for k, v in r.items() if not DROP.search(k)}
        if "t" in r:
            t = str(r["t"] or "").strip().upper()
            r["t"] = t if TICKER.match(t) and not id_shaped(t) else None
        if r.get("n") is not None:
            r["n"] = " ".join(w for w in str(r["n"]).split() if not id_shaped(w))
        out.append(r)
    return out


def workbook_order(assets, asked):
    """The funds whose workbook is asked for next: those never asked first (the largest first), then the longest ago.

    `asked` holds the time each fund was last asked, read or not: a fund that refused waits its lap like the others."""
    return sorted(assets, key=lambda t: (asked.get(t) or "", -(assets[t] or 0), t))
