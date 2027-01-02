"""Readers of fund issuers' own holdings files. Pure - no I/O: bytes or text in, rows out.

Each reader returns {"as_of": 'YYYY-MM-DD', "rows": [...], and where the file says so "net_assets", "shares"} or raises
NotHandled. A row is a line of the fund:
  t ticker (None when the file gives none or gives a foreign code), n name, w weight %, q shares / par / contracts,
  mv market value $, px price, sector, cpn coupon %, mat maturity, ccy currency, loc where it is placed (when told),
  cls what it is - Equity, Fixed Income, Cash, Swaps, Futures, Options, Funds, Other - and sub, the kind of bond.
No reader keeps a CUSIP, an ISIN or a SEDOL: those columns are never read, and a word shaped like one is taken out of
a name.
"""
from datetime import date
import csv
import html
import io
import json
import math
import re
import zipfile

SCHEMA = "etf-holdings.v1"
VERSION = "1.0.0"
FIELDS_SET = 3                # 3: every line carries what it is (cls) and, for a bond, its kind (sub)
MONTHS = {m: i + 1 for i, m in enumerate("jan feb mar apr may jun jul aug sep oct nov dec".split())}
DROP = re.compile(r"cusip|isin|sedol|figi|identifier", re.I)
TICKER = re.compile(r"^[A-Z0-9]{1,6}(?:[.\-/][A-Z0-9]{1,4}){0,2}$")
# ARK names a fund's file by the fund's name, and has renamed funds: each is tried under the names it has carried
ARK_FILES = {"ARKK": ("ARK_INNOVATION_ETF_ARKK_HOLDINGS.csv",), "ARKW": ("ARK_NEXT_GENERATION_INTERNET_ETF_ARKW_HOLDINGS.csv",), "ARKG": ("ARK_GENOMIC_REVOLUTION_ETF_ARKG_HOLDINGS.csv",),
             "ARKF": ("ARK_BLOCKCHAIN_&_FINTECH_INNOVATION_ETF_ARKF_HOLDINGS.csv", "ARK_FINTECH_INNOVATION_ETF_ARKF_HOLDINGS.csv"),
             "ARKQ": ("ARK_AUTONOMOUS_TECH._&_ROBOTICS_ETF_ARKQ_HOLDINGS.csv", "ARK_AUTONOMOUS_TECHNOLOGY_&_ROBOTICS_ETF_ARKQ_HOLDINGS.csv"),
             "ARKX": ("ARK_SPACE_&_DEFENSE_INNOVATION_ETF_ARKX_HOLDINGS.csv", "ARK_SPACE_EXPLORATION_&_INNOVATION_ETF_ARKX_HOLDINGS.csv"),
             "PRNT": ("THE_3D_PRINTING_ETF_PRNT_HOLDINGS.csv",), "IZRL": ("ARK_ISRAEL_INNOVATIVE_TECHNOLOGY_ETF_IZRL_HOLDINGS.csv",)}
TREASURY = re.compile(r"TREASURY|\bT-?BILLS?\b|\bUST\b|US TREAS|U\.S\. TREAS|^B \d\d/\d\d/\d\d|\bTNOTE\b|\bTBOND\b|\bTIPS\b|\bSTRIPS?\b|\bWI TREASURY", re.I)
AGENCY = re.compile(r"\bFNMA\b|FANNIE|FREDDIE|\bFHLMC\b|\bGNMA\b|GINNIE|FEDERAL NATIONAL MORTGAGE|FEDERAL HOME LOAN|\bUMBS\b|\bFHLB\b|FARM CREDIT|TENNESSEE VALLEY", re.I)
CASH = re.compile(r"^CASH\b|\bCASH\b.*(COLLATERAL|EQUIVALENT)|PAYABLE|RECEIVABLE|MONEY MARKET|MMKT|LIQUIDITY (FUND|RATE)|^US DOLLARS?$|^U\.?S\.? DOLLAR|GOVT? MONEY|TREASURY OBLIGATIONS FUND|GOVERNMENT OBLIGATIONS FUND|\bTRSY OBLIG|^OTHER/CASH$"
                  r"|^NET OTHER ASSETS|OTHER ASSETS (AND|LESS) LIABILITIES|^DERIVATIVES? COLLATERAL", re.I)
# a bond named the way a desk writes it: its coupon, then the day it is repaid ("MTN 4 1/8 01/10/27", "4.9 03/12/27")
BONDNAME = re.compile(r"\b\d{1,2}(?:\.\d+)?(?: \d/\d{1,2})?%? (?:due )?\d{1,2}/\d{1,2}/\d{2,4}\s*$|\b\d{1,2}(?:\.\d+)?% (?:due )?\d{1,2}/\d{1,2}/\d{2,4}\b", re.I)
SECTOR = re.compile(r"^(information technology|technology|financials?|health ?care|industrials?|consumer (discretionary|staples|cyclical|defensive)|energy|materials|basic materials|utilities|real estate"
                    r"|communication services|telecommunication services|stock)$", re.I)
MONEY_FUND = re.compile(r"^[A-Z]{3}XX$")          # a money market fund's ticker: five letters, the last two XX
ABROAD = re.compile(r"[A-Z0-9][A-Z0-9/.\-]{0,9} [A-Z][A-Z0-9]")     # a listing abroad as issuers write it: its code, then its market ("2454 TT", "688702 C1")
OPTION = re.compile(r"\b\d{1,2}/\d{1,2}/\d{2,4}\s+\$?[\d.,]+\s*[CP]\b|\b\d{1,2}/\d{1,2}/\d{2,4}\s+[CP]\s?\$?\d[\d.,]*\b|\b(CALL|PUT)\b.*\d|\b[A-Z]{1,6}\s*\d{6}[CP]\d{6,8}\b", re.I)
# a currency held as such ("KOREAN WON", "EURO"): a line of one to three words that ends in a currency's name and has no ticker
CURRENCY = re.compile(r"^(?:[A-Z.]+ ){0,2}(?:DOLLARS?|EUROS?|YEN|POUNDS?|STERLING|FRANCS?|WON|RIYAL|RUPEES?|PESOS?|REAL|REAIS|KRONA|KRONE|KRONER|RAND|YUAN|RENMINBI|BAHT|RINGGIT|SHEKELS?|ZLOTY|DIRHAMS?|LIRA|DINAR|RUPIAH|DONG|FORINT|KORUNA)$", re.I)


class NotHandled(Exception):
    """The file is not the shape this reader was written for."""


def num(x):
    """'1,158,450,000.00', '$716.71', '13.14%', '(1,200)' -> float; '--', '' or text -> None."""
    if isinstance(x, (int, float)):
        return float(x) if math.isfinite(x) else None
    s = re.sub(r"[,$%\s]", "", str(x or ""))
    if s.startswith("(") and s.endswith(")"):
        s = "-" + s[1:-1]
    if not s or s in ("-", "--", "N/A", "n/a"):
        return None
    try:
        v = float(s)
    except ValueError:
        return None
    return v if math.isfinite(v) else None


def iso(text):
    """20261127, '2026-11-27', '11/27/2026', '27-Nov-2026', 'Nov 27, 2026', '2026-10-31T00:00:00-04:00' -> '2026-11-27'; else None."""
    s = str(text or "").strip()
    m = re.fullmatch(r"(\d{4})(\d{2})(\d{2})", s) or re.search(r"(?<!\d)(\d{4})-(\d{2})-(\d{2})(?!\d)", s)
    if m:
        y, mo, d = int(m.group(1)), int(m.group(2)), int(m.group(3))
    else:
        m = re.search(r"(\d{1,2})/(\d{1,2})/(\d{4})", s)
        if m:
            y, mo, d = int(m.group(3)), int(m.group(1)), int(m.group(2))
        else:
            m = re.search(r"(\d{1,2})-([A-Za-z]{3})[a-z]*-(\d{4})", s)
            if m and m.group(2).lower() in MONTHS:
                y, mo, d = int(m.group(3)), MONTHS[m.group(2).lower()], int(m.group(1))
            else:
                m = re.search(r"([A-Za-z]{3})[a-z]*\.? (\d{1,2}),? (\d{4})", s)
                if not m or m.group(1).lower() not in MONTHS:
                    return None
                y, mo, d = int(m.group(3)), MONTHS[m.group(1).lower()], int(m.group(2))
    try:
        return date(y, mo, d).isoformat()
    except ValueError:
        return None


def id_shaped(word):
    """A word shaped like a securities identifier: nine characters ending in a digit, or twelve starting with two
    letters, or seven with a digit and no vowel run, with three digits or more."""
    bare = re.sub(r"[^0-9A-Za-z]", "", str(word or "")).upper()
    digits = sum(ch.isdigit() for ch in bare)
    return (len(bare) == 9 and bare[-1].isdigit() and digits >= 3) or (len(bare) == 12 and bare[:2].isalpha() and bare[-1].isdigit() and digits >= 3)


def ticker_of(text):
    """A plain ticker, or None: a foreign code with its country ('7779 JP'), an option's symbol, an identifier are not."""
    t = str(text or "").strip().upper()
    return t if t and TICKER.match(t) and not id_shaped(t) else None


def classify(row, hint=None):
    """(cls, sub) for a line: what the file says where it says it, else what the line's own words and figures say.
    hint: 'stock', 'bond', 'cash' - what the file or its section holds."""
    name = str(row.get("n") or "")
    if hint == "cash" or CASH.search(name) or MONEY_FUND.match(str(row.get("t") or "")) or (not row.get("t") and not row.get("loc") and CURRENCY.match(name.strip())):
        return "Cash", None
    if re.search(r"\bSWAP\b|\bAUTOCALL\b", name, re.I):          # an autocall is a note written with a bank: counted with the swaps
        return "Swaps", None
    if re.search(r"\bFUTURES?\b|\bFUT\b", name, re.I):
        return "Futures", None
    if OPTION.search(name) or OPTION.search(str(row.get("raw_t") or "")):
        return "Options", None
    bondish = hint == "bond" or row.get("mat") or (hint != "stock" and (row.get("cpn") is not None or TREASURY.search(name) or (BONDNAME.search(name) and not row.get("t"))))
    if bondish:
        if TREASURY.search(name):
            return "Fixed Income", "Treasury"
        if AGENCY.search(name):
            return "Fixed Income", "Agency and mortgage"
        return "Fixed Income", row.get("sub") or "Other bonds"
    if re.search(r"\bETF\b|\bFUND\b|\bTRUST\b.*\bSHARES\b", name, re.I) and hint != "stock":
        return "Funds", None
    if row.get("t") or row.get("loc") or hint == "stock":      # a line listed abroad is a stock all the same
        return "Equity", None
    if SECTOR.match(str(row.get("sector") or "").strip()):      # a file that gives a line's industry sector and no ticker (a stock listed abroad)
        return "Equity", None
    return "Other", None


def finish(rows, hint=None):
    """Rows without identifiers and with what each line is: no identifier column, no identifier in the ticker's place or in a name."""
    out = []
    for r in rows:
        r = {k: v for k, v in r.items() if not DROP.search(k) and v is not None and v != ""}
        raw_t = r.pop("t", None)
        r["raw_t"] = raw_t
        t = ticker_of(raw_t)
        if r.get("n") is not None:
            r["n"] = " ".join(w for w in html.unescape(str(r["n"])).split() if not id_shaped(w))[:90]
        if not r.get("n") and not t:
            continue
        if t:
            r["t"] = t
        elif raw_t and ABROAD.fullmatch(str(raw_t).strip().upper()):
            r["loc"] = str(raw_t).strip().upper().rsplit(" ", 1)[1]            # a foreign listing's code with its country
        cls, sub = classify(r, hint)
        r["cls"] = cls
        if sub:
            r["sub"] = sub
        ccy = str(r.get("ccy") or "").strip().upper()
        if ccy and ccy != "USD" and "loc" not in r:
            r["loc"] = ccy                                                     # a line in another currency is placed abroad
        r.pop("raw_t", None)
        out.append(r)
    return out


# ------------------------------------------------------------------------------------------------------- workbooks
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


WANT = (("n", r"^(security )?name$|^holding name$|^company( name)?$|^security description$|^holding$|^description$"), ("t", r"^ticker$|^security ticker$|^stockticker$|^symbol$"),
        ("w", r"^weight|% of net assets|^weightings?$|% of fund|^% ?net"), ("q", r"^shares( held)?$|^shares ?/ ?quantity$|^number of shares|^par value$|^shares/contracts$|^quantity$|^par$|^notional"),
        ("mv", r"^market value|^marketvalue$"), ("px", r"^price$|^market price"), ("sector", r"^sector$|^classification$|^asset class$"), ("cpn", r"^coupon"), ("mat", r"^maturity"),
        ("ccy", r"^local currency$|^currency$"), ("exp", r"^exposure value"))


def table(rows, need=("n", "w")):
    """A sheet's or a file's rows under its header: (header index, [dict by the names above]). The header is the first
    row that names what is needed; identifier columns are never mapped."""
    for i, head in enumerate(rows[:40]):
        cols = {}
        for j, cell in enumerate(head):
            label = re.sub(r"\s+", " ", str(cell or "")).strip().lower()
            if not label or DROP.search(label):
                continue
            for key, rx in WANT:
                if key not in cols and re.search(rx, label):
                    cols[key] = j
                    break
        if all(k in cols for k in need):
            out = []
            for r in rows[i + 1:]:
                if not any(str(c).strip() for c in r):
                    continue
                out.append({k: (r[j] if j < len(r) else "") for k, j in cols.items()})
            return i, out
    raise NotHandled("no header row with %s" % ", ".join(need))


def figures(row):
    """A mapped row with its numbers read."""
    out = {"n": str(row.get("n") or "").strip(), "t": str(row.get("t") or "").strip() or None}
    for k in ("w", "q", "mv", "px", "cpn", "exp"):
        if k in row:
            out[k] = num(row[k])
    for k in ("sector", "ccy"):
        if str(row.get(k) or "").strip() not in ("", "-", "--"):
            out[k] = str(row[k]).strip()[:40]
    if row.get("mat"):
        out["mat"] = iso(row["mat"]) or (str(row["mat"]).strip()[:24] if re.search(r"\d", str(row["mat"])) else None)
    return out


def rows_csv(text):
    return list(csv.reader(io.StringIO(text.lstrip("﻿"))))


# --------------------------------------------------------------------------------------------------------- issuers
def ssga_workbook(raw, ticker, net_assets=None):
    """State Street's daily holdings workbook. A stock fund's file gives weights and shares and no market value: with the
    fund's net assets (the bank's own ledger) a line is worth its weight of them."""
    rows = xlsx_rows(raw)
    top = " | ".join(" ".join(r) for r in rows[:8])
    m = re.search(r"Ticker Symbol:?\s*\|?\s*([A-Z0-9.]+)", top)
    if not m or m.group(1).upper() != ticker.upper():
        raise NotHandled("not this fund's workbook")
    as_of = iso((re.search(r"As of ([0-9A-Za-z\- ,/]+)", top) or [None, None])[1])
    _i, mapped = table(rows)
    bond = any("cpn" in r or "mat" in r for r in mapped[:1])
    out = []
    for r in mapped:
        f = figures(r)
        if f.get("w") is None or not f["n"] or f["n"].lower().startswith(("past performance", "the fund", "holdings are", "weights may")):
            continue
        if f.get("mv") is None and net_assets and f.get("w") is not None:
            f["mv"] = round(net_assets * f["w"] / 100.0, 2)
        out.append(f)
    if not as_of or not out:
        raise NotHandled("no dated holdings in the workbook")
    return {"as_of": as_of, "rows": finish(out, "bond" if bond else "stock")}


def globalx_csv(text, ticker):
    rows = rows_csv(text)
    as_of = iso(" ".join(rows[1]) if len(rows) > 1 else "")
    _i, mapped = table(rows)
    out = [figures(r) for r in mapped]
    out = [f for f in out if f.get("w") is not None and (f["n"] or f["t"])]
    if not as_of or not out:
        raise NotHandled("no dated holdings")
    return {"as_of": as_of, "rows": finish(out)}


def ark_csv(text, ticker):
    rows = rows_csv(text)
    _i, mapped = table(rows, need=("n", "t"))
    head = [c.strip().lower() for c in rows[_i]]
    i_date, i_fund = head.index("date"), head.index("fund")
    body = [r for r in rows[_i + 1:] if len(r) > i_fund and r[i_fund].strip().upper() == ticker.upper()]
    if not body:
        raise NotHandled("not this fund's file")
    as_of = iso(body[0][i_date])
    out = [figures(r) for r in mapped if num(r.get("w")) is not None]
    return {"as_of": as_of, "rows": finish(out)}


def kraneshares_csv(text, ticker):
    rows = rows_csv(text)
    top = " ".join(rows[0]) if rows else ""
    if ticker.upper() not in top.upper():
        raise NotHandled("not this fund's file")
    as_of = iso(top)
    _i, mapped = table(rows)
    out = [f for f in (figures(r) for r in mapped) if f.get("w") is not None]
    if not as_of or not out:
        raise NotHandled("no dated holdings")
    return {"as_of": as_of, "rows": finish(out)}


def proshares_csv(text, ticker):
    rows = [[c.strip() for c in r] for r in rows_csv(text)]
    as_of = next((iso(r[0]) for r in rows[:6] if r and r[0].upper().startswith("AS OF")), None)
    _i, mapped = table(rows, need=("n", "q"))
    head = [c.lower() for c in rows[_i]]
    i_fund = head.index("fund ticker")
    if not any(len(r) > i_fund and r[i_fund].upper() == ticker.upper() for r in rows[_i + 1:_i + 4]):
        raise NotHandled("not this fund's file")
    out = []
    for r in mapped:
        f = figures(r)
        if not f["n"] or (f.get("q") is None and f.get("mv") is None and f.get("exp") is None):
            continue
        out.append(f)
    if not as_of or not out:
        raise NotHandled("no dated holdings")
    return {"as_of": as_of, "rows": finish(out)}


def tidal_csv(text, only=None):
    """A Tidal-administered family's file (YieldMax a fund a file, Innovator every fund in one): {fund: reading}."""
    rows = rows_csv(text)
    if not rows:
        raise NotHandled("empty file")
    head = [c.strip().lower() for c in rows[0]]
    need = ("date", "account", "stockticker", "securityname", "shares", "price", "marketvalue", "weightings")
    if any(k not in head for k in need):
        raise NotHandled("columns differ")
    at = {k: head.index(k) for k in need}
    i_net, i_sh = (head.index("netassets") if "netassets" in head else None), (head.index("sharesoutstanding") if "sharesoutstanding" in head else None)
    out = {}
    for r in rows[1:]:
        if len(r) <= at["weightings"]:
            continue
        fund = r[at["account"]].strip().upper()
        if not fund or (only and fund != only.upper()):
            continue
        d = out.setdefault(fund, {"as_of": iso(r[at["date"]]), "rows": [], "net_assets": num(r[i_net]) if i_net is not None and i_net < len(r) else None,
                                  "shares": num(r[i_sh]) if i_sh is not None and i_sh < len(r) else None})
        d["rows"].append({"n": r[at["securityname"]].strip(), "t": r[at["stockticker"]].strip() or None, "q": num(r[at["shares"]]), "px": num(r[at["price"]]), "mv": num(r[at["marketvalue"]]),
                          "w": num(r[at["weightings"]])})
    for d in out.values():
        d["rows"] = finish(d["rows"])
    out = {f: d for f, d in out.items() if d["as_of"] and d["rows"]}
    if not out:
        raise NotHandled("no fund in the file" if not only else "not this fund's file")
    return out


def first_trust_page(text, ticker):
    """First Trust's holdings page: the table of holdings, and the day it is for."""
    as_of = iso((re.search(r"Holdings of the Fund as of\s*([0-9/]+)", text) or [None, None])[1])
    for attrs, body in re.findall(r"<table([^>]*)>(.*?)</table>", text, re.S | re.I):
        if "<table" in body.lower():
            continue
        rows = [[re.sub(r"\s+", " ", html.unescape(re.sub(r"<[^>]+>", " ", c))).strip() for c in re.findall(r"<t[dh][^>]*>(.*?)</t[dh]>", row, re.S | re.I)] for row in re.findall(r"<tr[^>]*>(.*?)</tr>", body, re.S | re.I)]
        rows = [r for r in rows if r]
        if len(rows) < 2 or "security name" not in " ".join(rows[0]).lower() or "weighting" not in " ".join(rows[0]).lower():
            continue
        head = [c.lower() for c in rows[0]]
        i_tick = head.index("identifier") if "identifier" in head else None          # First Trust calls the ticker so; the CUSIP column beside it is never read
        _i, mapped = table([["ticker" if j == i_tick else c for j, c in enumerate(rows[0])]] + rows[1:])
        out = []
        for r in mapped:
            f = figures(r)
            m = re.search(r"([\d.]+)%,? due (\d{1,2}/\d{1,2}/\d{4})", f["n"])
            if m:
                f["cpn"], f["mat"] = num(m.group(1)), iso(m.group(2))
            if f.get("w") is not None and f["n"]:
                out.append(f)
        if as_of and out:
            return {"as_of": as_of, "rows": finish(out)}
    raise NotHandled("no holdings table on the page")


def vanguard_json(text, kind):
    """One answer of Vanguard's holdings service: (as of, rows, entries the fund has of this kind). kind: stock, bond, short-term-reserve."""
    try:
        d = json.loads(text)
    except ValueError as exc:
        raise NotHandled("not a document") from exc
    if not isinstance(d, dict) or ("fund" not in d and "message" in d):
        raise NotHandled("the service answered an error")          # status 200 around an error document (VXUS, 2026-11-30)
    fund = d.get("fund") or {}
    entries = fund.get("entity") or []
    # the date stands on the answer; where a fund's answer leaves it there empty, on the fund or on its first line
    as_of = iso(d.get("asOfDate")) or iso(fund.get("asOfDate")) or iso(fund.get("date")) or next((iso(e.get("asOfDate")) for e in entries[:3] if isinstance(e, dict) and e.get("asOfDate")), None)
    if not as_of:
        raise NotHandled("no date")
    rows = []
    for e in entries:
        f = {"n": e.get("longName") or e.get("shortName"), "t": e.get("ticker") or None, "w": num(e.get("percentWeight")), "mv": num(e.get("marketValue")),
             "q": num(e.get("faceAmount")) if kind != "stock" else num(e.get("sharesHeld"))}
        if kind == "bond":
            f["cpn"] = num(e.get("couponRate"))
            f["mat"] = iso(str(e.get("maturityDate") or "").split("-")[-1]) or (str(e.get("maturityDate"))[:24] if e.get("maturityDate") else None)
            f["t"] = None                                                        # a bond's line names its kind there (TNOTE), not a stock
        rows.append(f)
    return as_of, finish(rows, {"stock": "stock", "bond": "bond"}.get(kind, "cash")), int(num(d.get("size")) or len(entries))


def vaneck_slugs(text):
    """{ticker: the fund page's slug} from VanEck's fund finder."""
    return {t.upper(): slug for slug, t in re.findall(r'/us/en/investments/([a-z0-9\-]+-etf-([a-z0-9]{2,6}))/', text)}


def vaneck_workbook(raw, ticker):
    rows = xlsx_rows(raw)
    top = " | ".join(" ".join(r) for r in rows[:12])
    as_of = next((d for d in (iso(c) for r in rows[:12] for c in r) if d), None)
    if not as_of and re.search(r"\b4\d{4}\b", top):                              # a date kept as a day count
        serial = int(re.search(r"\b(4\d{4})\b", top).group(1))
        as_of = date.fromordinal(date(1899, 12, 30).toordinal() + serial).isoformat()
    _i, mapped = table(rows)
    out = [f for f in (figures(r) for r in mapped) if f.get("w") is not None and (f["n"] or f["t"])]
    if not as_of or not out:
        raise NotHandled("no dated holdings in the workbook")
    return {"as_of": as_of, "rows": finish(out)}


def worth(rows):
    """(what the lines are worth, the weights' sum) of a reading."""
    return sum(r["mv"] for r in rows if r.get("mv")), sum(r["w"] for r in rows if r.get("w") is not None)
