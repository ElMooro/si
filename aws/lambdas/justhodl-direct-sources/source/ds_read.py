"""ds_read - each publisher's own file, turned into dated numbers (pure: bytes or lines in, series out; no network, no AWS).

Every reader yields (native id, [[YYYY-MM-DD, value], ...]) with the date FRED uses for the same period: the first day of a
month, quarter or year; the published day of a week or a day. wanted = the native ids to read (None reads them all)."""
import csv
from datetime import date
import io
import json
import re
import zipfile

MON = {m: i + 1 for i, m in enumerate("jan feb mar apr may jun jul aug sep oct nov dec".split())}


def num(v):
    try:
        x = float(str(v).replace(",", "").strip())
    except (TypeError, ValueError):
        return None
    return x if x == x and abs(x) != float("inf") else None


def period(y, p):
    """(2026, 'M03' | 'Q02' | 'A01' | 'S01') -> first day, None for yearly averages inside a monthly series."""
    k, n = p[0], int(p[1:])
    if k == "M" and 1 <= n <= 12:
        return "%s-%02d-01" % (y, n)
    if k == "Q" and 1 <= n <= 4:
        return "%s-%02d-01" % (y, n * 3 - 2)
    if k == "A" and n == 1:
        return "%s-01-01" % y
    if k == "S" and n in (1, 2):
        return "%s-%02d-01" % (y, n * 6 - 5)
    return None


def start(day, freq):
    """the first day of the month / quarter / year a period-end date belongs to; weekly and daily dates stay."""
    if freq == "M":
        return day[:7] + "-01"
    if freq == "Q":
        return "%s-%02d-01" % (day[:4], (int(day[5:7]) - 1) // 3 * 3 + 1)
    if freq == "A":
        return day[:4] + "-01-01"
    return day


# ------------------------------------------------------------------ Federal Reserve Board: data download packages
SER, OBS, ATT = re.compile(rb"<(?:\w+:)?Series\b([^>]*)>"), re.compile(rb"<(?:\w+:)?Obs\b([^>]*?)/?>"), re.compile(rb'(\w+)="([^"]*)"')


def spacing(days):
    """how far apart the newest dates are: D, W, M, Q or A."""
    o = [date.fromisoformat(d).toordinal() for d in sorted(days)[-24:]]
    g = sorted(b - a for a, b in zip(o, o[1:]))
    g = g[len(g) // 2] if g else 1
    return "D" if g < 5 else "W" if g < 25 else "M" if g < 40 else "Q" if g < 100 else "A" if g > 300 else "W"


def frb(raw, wanted=None, names=None):
    """every wanted series of one release package. names, when given, is filled with {id: (unit, multiplier, description)}."""
    z = zipfile.ZipFile(io.BytesIO(raw))
    for member in [n for n in z.namelist() if n.lower().endswith("_data.xml")]:
        with z.open(member) as f:
            buf = b""
            while True:
                part = f.read(4 << 20)
                buf += part
                blocks = re.split(rb"</(?:\w+:)?Series>", buf)
                buf = blocks.pop()
                for b in blocks:
                    m = SER.search(b)
                    if not m:
                        continue
                    at = dict(ATT.findall(m.group(1)))
                    sid = at.get(b"SERIES_NAME", b"").decode()
                    if not sid or (wanted is not None and sid not in wanted):
                        continue
                    if names is not None:
                        d = re.search(rb"Long Description</[^>]*>\s*<[^>]*>([^<]*)<", b)
                        names[sid] = (at.get(b"UNIT", b"").decode(), at.get(b"UNIT_MULT", b"1").decode(), d.group(1).decode("utf-8", "replace").strip() if d else "")
                    out = {}
                    for o in OBS.finditer(b, m.end()):
                        a = dict(ATT.findall(o.group(1)))
                        v = num(a.get(b"OBS_VALUE", b"").decode())
                        t = a.get(b"TIME_PERIOD", b"").decode()[:10]
                        if v is None or len(t) != 10 or a.get(b"OBS_STATUS") in (b"ND", b"NC", b"NA") or v == -9999:
                            continue
                        out[t] = v
                    q = spacing(out)
                    if q == "Q" and {d[5:7] for d in out} - {"03", "06", "09", "12"}:
                        q = "M"                                     # read four times a year, for the month itself (card and car loan rates)
                    yield sid, sorted([start(d, q), v] for d, v in out.items())
                if not part:
                    break


# ------------------------------------------------------------------ Bureau of Economic Analysis: flat files
def bea(lines, wanted=None):
    """NipaDataM/Q/A.txt: %SeriesCode,Period,Value; one series after the other."""
    cur, out = None, []
    rd = csv.reader(lines)
    for r in rd:
        if len(r) < 3 or r[0].startswith("%"):
            continue
        if r[0] != cur:
            if cur is not None and out:
                yield cur, out
            cur, out = r[0], []
        if wanted is not None and cur not in wanted:
            continue
        p, v = r[1], num(r[2])
        if v is None:
            continue
        d = p + "-01-01" if len(p) == 4 else period(p[:4], p[4] + p[5:].zfill(2))
        if d:
            out.append([d, v])
    if cur is not None and out:
        yield cur, out


# ------------------------------------------------------------------ Bureau of Labor Statistics: time series files
def bls(lines, wanted=None, since=None):
    """<survey>.data.*: series_id, year, period, value, footnotes, tab separated; one series after the other."""
    cur, out, take = None, {}, False
    for ln in lines:
        p = ln.split("\t")
        if len(p) < 4:
            continue
        sid = p[0].strip()
        if sid != cur:
            if cur is not None and out:
                yield cur, sorted(map(list, out.items()))
            cur, out = sid, {}
            take = sid != "series_id" and (wanted is None or sid in wanted)
        if not take or (since and p[1].strip() < since):
            continue
        d, v = period(p[1].strip(), p[2].strip()), num(p[3])
        if d and v is not None:
            out[d] = v
    if cur is not None and out:
        yield cur, sorted(map(list, out.items()))


# ------------------------------------------------------------------ Census Bureau: economic indicator files
def census_day(name):
    """Jan1992 | Q11992 | 1Q1992 | 1992 -> first day."""
    s = name.strip().replace("-", "").replace(" ", "")
    m = re.fullmatch(r"([A-Za-z]{3})[a-z]*(\d{4})", s)
    if m and m.group(1).lower() in MON:
        return "%s-%02d-01" % (m.group(2), MON[m.group(1).lower()])
    m = re.fullmatch(r"Q([1-4])(\d{4})", s) or re.fullmatch(r"([1-4])Q(\d{4})", s)
    if m:
        return "%s-%02d-01" % (m.group(2), int(m.group(1)) * 3 - 2)
    return s + "-01-01" if re.fullmatch(r"\d{4}", s) else None


COLS = ["per_idx", "cat_idx", "dt_idx", "et_idx", "geo_idx", "is_adj", "val"]


def census(raw, wanted=None, names=None):
    """one economic indicator program: <category>.<data type>.<place>.<SA|NSA>."""
    z = zipfile.ZipFile(io.BytesIO(raw))
    for member in [n for n in z.namelist() if n.lower().endswith(".csv")]:
        sec, tab, acc, cols = None, {}, {}, COLS
        for r in csv.reader(io.TextIOWrapper(z.open(member), "utf-8", "replace")):
            if not r:
                continue
            if len(r) == 1 or not "".join(r[1:]).strip():
                h = r[0].strip().upper()
                if h in ("CATEGORIES", "DATA TYPES", "ERROR TYPES", "GEO LEVELS", "TIME PERIODS", "NOTES", "DATA", "DATA UPDATED ON"):
                    sec = h
                    continue
            if sec in ("CATEGORIES", "DATA TYPES", "GEO LEVELS", "TIME PERIODS") and r[0].strip().isdigit():
                tab.setdefault(sec, {})[r[0].strip()] = [x.strip() for x in r[1:]]
            elif sec == "DATA" and r[0].strip() == "per_idx":
                cols = [x.strip() for x in r]                              # some programs have no place column
            elif sec == "DATA" and r[0].strip().isdigit() and len(r) >= len(cols):
                w = dict(zip(cols, [x.strip() for x in r]))
                per, cat, dt, et, geo, adj, val = (w.get(c, "") for c in COLS)
                if et not in ("0", ""):
                    continue
                v, day = num(val), census_day((tab.get("TIME PERIODS", {}).get(per) or [""])[0])
                if v is None or not day:
                    continue
                c, t, g = tab["CATEGORIES"].get(cat, [cat]), tab["DATA TYPES"].get(dt, [dt]), tab.get("GEO LEVELS", {}).get(geo, [geo or "US"])
                sid = "%s.%s.%s.%s" % (c[0], t[0], g[0], "SA" if adj == "1" else "NSA")
                if wanted is not None and sid not in wanted:
                    continue
                if names is not None and sid not in names:
                    names[sid] = (" ".join(t[1:3]), "1", " ".join(c[1:2] + g[1:2]))
                acc.setdefault(sid, {})[day] = v
        for sid, o in acc.items():
            yield sid, sorted(map(list, o.items()))


# ------------------------------------------------------------------ plain tables
def day_of(s, order="mdy"):
    s = str(s).strip().strip('"')
    m = re.fullmatch(r"(\d{4})-(\d{1,2})-(\d{1,2})(?:[T ].*)?", s)
    if m:
        return "%s-%02d-%02d" % (m.group(1), int(m.group(2)), int(m.group(3)))
    m = re.fullmatch(r"(\d{1,2})/(\d{1,2})/(\d{4})", s)
    if m:
        a, b = (m.group(1), m.group(2)) if order == "mdy" else (m.group(2), m.group(1))
        return "%s-%02d-%02d" % (m.group(3), int(a), int(b))
    m = re.fullmatch(r"(\d{4})[/-](\d{1,2})", s) or re.fullmatch(r"(\d{4})(\d{2})", s)
    if m and 1 <= int(m.group(2)) <= 12:
        return "%s-%02d-01" % (m.group(1), int(m.group(2)))
    m = re.fullmatch(r"([A-Za-z]{3})[a-z]*[- ]?(\d{2}|\d{4})", s)
    if m and m.group(1).lower() in MON:
        y = m.group(2)
        y = y if len(y) == 4 else ("19" if int(y) > 45 else "20") + y
        return "%s-%02d-01" % (y, MON[m.group(1).lower()])
    m = re.fullmatch(r"(\d{1,2}) ([A-Za-z]{3})[a-z]* (\d{4})", s)
    if m and m.group(2).lower() in MON:
        return "%s-%02d-%02d" % (m.group(3), MON[m.group(2).lower()], int(m.group(1)))
    m = re.fullmatch(r"(\d{4})-?Q([1-4])", s)
    if m:
        return "%s-%02d-01" % (m.group(1), int(m.group(2)) * 3 - 2)
    return None


def table(rows, wanted=None, dates=(0,), order="mdy", skip=()):
    """a header row, then a date column (or month + year columns) and one series a column. dates = (column,) or
    ("Month", "YYYY") or ("day", "month", "year")."""
    head, acc = None, {}
    for r in rows:
        r = ["" if x is None else x for x in r]
        if head is None:
            if len(r) > 1 and isinstance(r[1], str) and num(r[1]) is None and (not isinstance(dates[0], str) or dates[0] in [str(x).strip() for x in r]):
                head = [str(x).strip() for x in r]
                ix = [head.index(d) if isinstance(d, str) else d for d in dates]
            continue
        if len(r) <= max(ix):
            continue
        if len(ix) == 3:
            p = [num(r[i]) for i in ix]
            d = "%04d-%02d-%02d" % (p[2], p[1], p[0]) if None not in p else None
        elif len(ix) == 2:
            d = day_of("%s %s" % (str(r[ix[0]]).strip()[:3], str(r[ix[1]]).strip()))
        else:
            d = day_of(r[ix[0]], order)
        if not d:
            continue
        for i, h in enumerate(head):
            if i in ix or not h or i >= len(r) or h in skip or (wanted is not None and h not in wanted):
                continue
            v = num(r[i])
            if v is not None:
                acc.setdefault(h, {})[d] = v
    for h, o in acc.items():
        q = spacing(o)
        yield h, sorted([start(d, q) if q in "MQ" else d, v] for d, v in o.items())


def table_csv(raw, **kw):
    return table(csv.reader(io.StringIO(raw.decode("utf-8-sig", "replace"))), **kw)


def customs_jp(raw, wanted=None):
    """Japan Customs' month table: Years/Months, Exp-Total, Imp-Total in thousand yen; months still to come stand as 0."""
    rows = list(csv.reader(io.StringIO(raw.decode("cp932", "replace"))))
    head = next(r for r in rows if r and r[0].strip() == "Years/Months")
    for i, name in enumerate(head[1:], 1):
        if wanted is None or name.strip() in wanted:
            yield name.strip(), [["%s-%s-01" % (r[0][:4], r[0][5:7]), float(r[i])] for r in rows
                                 if len(r) > i and re.fullmatch(r"\d{4}/\d{2}", r[0].strip()) and num(r[i].strip())]


PLUMBING = {"DATAFLOW", "STRUCTURE", "STRUCTURE_ID", "STRUCTURE_NAME", "ACTION", "LAST UPDATE", "KEY"}


def sdmx_csv(raw, wanted=None):
    """SDMX as csv (ECB, OECD, BIS, Eurostat): the series key is the column KEY when there is one, else every dimension
    before TIME_PERIOD joined by dots. A week is dated by its Friday, as FRED dates the ECB's."""
    rd = csv.reader(io.StringIO(raw.decode("utf-8-sig", "replace")))
    head = next(rd)
    it, iv = head.index("TIME_PERIOD"), head.index("OBS_VALUE")
    ks = [head.index("KEY")] if "KEY" in head else [i for i, h in enumerate(head[:it]) if h not in PLUMBING and ":" not in h]
    acc, days = {}, {}
    for r in rd:
        if len(r) <= max(it, iv):
            continue
        k = r[ks[0]] if len(ks) == 1 else ".".join(r[i] for i in ks)
        if wanted is not None and k not in wanted:
            continue
        t, v = r[it], num(r[iv])
        if v is None:
            continue
        if t not in days:
            m = re.fullmatch(r"(\d{4})-W(\d{2})", t)
            days[t] = date.fromisocalendar(int(m.group(1)), int(m.group(2)), 5).isoformat() if m else (t + "-01-01" if re.fullmatch(r"\d{4}", t) else day_of(t))
        if days[t]:
            acc.setdefault(k, {})[days[t]] = v
    for k, o in acc.items():
        yield k, sorted(map(list, o.items()))


def worldbank(raw, wanted=None):
    """one indicator for every country: <indicator>.<ISO3>."""
    acc = {}
    for r in json.loads(raw)[1]:
        k = "%s.%s" % (r["indicator"]["id"], r.get("countryiso3code") or r["country"]["id"])
        if r.get("value") is None or (wanted is not None and k not in wanted):
            continue
        d = r["date"]
        d = d + "-01-01" if len(d) == 4 else day_of(d.replace("M", "-")) or d
        acc.setdefault(k, {})[d] = float(r["value"])
    for k, o in acc.items():
        yield k, sorted(map(list, o.items()))


def eia_xls(raw, wanted=None):
    """EIA history workbook: sheet Data 1, row 2 the source key, dates down the first column. Months are mid-month dates there."""
    import xlrd
    b = xlrd.open_workbook(file_contents=raw)
    for sh in b.sheets():
        if not sh.name.startswith("Data"):
            continue
        for c in range(1, sh.ncols):
            k = str(sh.cell_value(1, c)).strip()
            if not k or (wanted is not None and k not in wanted):
                continue
            out = {}
            for r in range(3, sh.nrows):
                v = num(sh.cell_value(r, c)) if sh.cell_value(r, c) != "" else None
                if v is None:
                    continue
                y, m, d = xlrd.xldate_as_tuple(sh.cell_value(r, 0), b.datemode)[:3]
                out["%04d-%02d-%02d" % (y, m, d)] = v
            o = sorted(map(list, out.items()))
            gap = sorted(date.fromisoformat(b_[0]).toordinal() - date.fromisoformat(a[0]).toordinal() for a, b_ in zip(o[-20:], o[-19:]))
            if gap and 25 < gap[len(gap) // 2] < 40:
                o = [[start(d, "M"), v] for d, v in o]
            yield k, o


def named(raw, wanted=None, columns=None, **kw):
    """a table whose columns are asked for by a name of ours: columns = {name: header}."""
    back = {v: k for k, v in (columns or {}).items()}
    for h, o in table_csv(raw, wanted=set(back), **kw):
        yield back[h], o


def after_notes(raw, wanted=None, head="date"):
    """a csv with notes above its header row (the Board's yield curve files)."""
    t = raw.decode("latin-1").splitlines()
    i = next(i for i, x in enumerate(t) if x.lower().lstrip('"').startswith(head))
    return table(csv.reader(t[i:]), wanted=wanted)


def nyfed_rates(raw, wanted=None):
    """the New York Fed's reference rates: <type>.<field>, e.g. SOFR.percentRate, EFFR.volumeInBillions."""
    acc = {}
    for r in json.loads(raw).get("refRates") or []:
        for f, v in r.items():
            k = "%s.%s" % (r.get("type"), f)
            if f in ("effectiveDate", "type") or (wanted is not None and k not in wanted) or num(v) is None:
                continue
            acc.setdefault(k, {})[r["effectiveDate"]] = num(v)
    for k, o in acc.items():
        yield k, sorted(map(list, o.items()))


def claims(raw, wanted=None):
    """the Labor Department's weekly claims report (r539cy, xml): InitialClaims.SA, ContinuedClaims.NSA, IUR.SA ... by the
    Saturday each week ends on."""
    acc = {}
    for w in re.findall(r"<week>(.*?)</week>", raw.decode("latin-1"), re.S):
        d = day_of(re.search(r"<weekEnded>([^<]*)<", w).group(1))
        for g, body in re.findall(r"<(InitialClaims|ContinuedClaims|IUR)>(.*?)</\1>", w, re.S):
            for k, v in re.findall(r"<(\w+)>([^<]*)<", body):
                if num(v) is not None and (wanted is None or g + "." + k in wanted):
                    acc.setdefault(g + "." + k, {})[d] = num(v)
        m = re.search(r"<CoveredEmployment>([^<]*)<", w)
        if m and num(m.group(1)) is not None and (wanted is None or "CoveredEmployment" in wanted):
            acc.setdefault("CoveredEmployment", {})[d] = num(m.group(1))
    for k, o in acc.items():
        yield k, sorted(map(list, o.items()))


def desk_operations(raw, wanted=None):
    """the New York Fed's repo and reverse repo operations added up by day, in billions: total, and by kind of security; the
    rate of the day's overnight operations."""
    acc = {}

    def add(k, d, v, how="sum"):
        if v is not None and (wanted is None or k in wanted):
            x = acc.setdefault(k, {})
            x[d] = v if how == "last" else round(x.get(d, 0) + v, 6)
    for o in ((json.loads(raw).get("repo") or {}).get("operations")) or []:
        d, kind = o["operationDate"], "RRP" if "everse" in o.get("operationType", "") else "RP"
        term = "ON" if (o.get("term") or "Overnight") == "Overnight" else "TERM"
        if num(o.get("totalAmtAccepted")) is None:
            continue
        for g in (kind + ".all", "%s.%s" % (kind, term)):
            add(g, d, num(o["totalAmtAccepted"]) / 1e9)
        for x in o.get("details") or []:
            s = str(x.get("securityType")).split(" ")[0].split("-")[0]
            if num(x.get("amtAccepted")) is not None:
                add("%s.%s.%s" % (kind, term, s), d, num(x["amtAccepted"]) / 1e9)
                add("%s.%s" % (kind, s), d, num(x["amtAccepted"]) / 1e9)
            if term == "ON":
                add("%s.rate" % kind, d, num(x.get("percentOfferingRate") or x.get("percentAwardRate")), "last")
    for k, v in acc.items():
        yield k, sorted(map(list, v.items()))


def fhfa(raw, wanted=None):
    """the house price master file: <type>.<flavor>.<frequency>.<place>.<NSA|SA>."""
    acc = {}
    for r in csv.DictReader(io.StringIO(raw.decode("utf-8-sig", "replace"))):
        k = ".".join((r["hpi_type"], r["hpi_flavor"], r["frequency"], r["place_id"]))
        q = "Q" if r["frequency"].startswith("q") else "M"
        for c, nm in (("index_nsa", "NSA"), ("index_sa", "SA")):
            if (wanted is None or "%s.%s" % (k, nm) in wanted) and num(r.get(c)) is not None:
                acc.setdefault("%s.%s" % (k, nm), {})[period(r["yr"], q + r["period"].zfill(2))] = num(r[c])
    for k, o in acc.items():
        yield k, sorted(map(list, o.items()))


def xlsx_sheets(raw):
    """{sheet name: rows}, blanks kept in place (plain zip and text, no spreadsheet library)."""
    from html import unescape
    z = zipfile.ZipFile(io.BytesIO(raw))
    ss = []
    if "xl/sharedStrings.xml" in z.namelist():
        ss = [unescape("".join(re.findall(r"<t[^>]*>([^<]*)</t>", x))) for x in re.findall(r"<si>(.*?)</si>", z.read("xl/sharedStrings.xml").decode("utf-8", "replace"), re.S)]
    rel = dict(re.findall(r'<Relationship\b(?=[^>]*Id="([^"]+)")(?=[^>]*Target="([^"]+)")', z.read("xl/_rels/workbook.xml.rels").decode("utf-8", "replace")))
    out = {}
    for m in re.finditer(r"<sheet\b([^>]*)/>", z.read("xl/workbook.xml").decode("utf-8", "replace")):
        a = dict(re.findall(r'([\w:]+)="([^"]*)"', m.group(1)))
        path = rel.get(a.get("r:id"), "")
        path = path[1:] if path.startswith("/") else "xl/" + path
        if path not in z.namelist():
            continue
        rows = []
        for rm in re.finditer(r"<row\b[^>]*?(?:/>|>(.*?)</row>)", z.read(path).decode("utf-8", "replace"), re.S):
            row = []
            for cm in re.finditer(r"<c\b([^>]*?)(?:/>|>(.*?)</c>)", rm.group(1) or "", re.S):
                b = dict(re.findall(r'(\w+)="([^"]*)"', cm.group(1)))
                col = 0
                for ch in re.match(r"[A-Z]+", b.get("r", "A")).group(0):
                    col = col * 26 + ord(ch) - 64
                row += [None] * (col - 1 - len(row))
                v = re.search(r"<v>([^<]*)</v>", cm.group(2) or "")
                if b.get("t") == "s" and v:
                    row.append(ss[int(v.group(1))])
                elif b.get("t") == "inlineStr":
                    row.append(unescape("".join(re.findall(r"<t[^>]*>([^<]*)</t>", cm.group(2) or ""))))
                else:
                    row.append(unescape(v.group(1)) if v else None)
            rows.append(row)
        out[unescape(a.get("name", ""))] = rows
    return out


def sheets(raw):
    if raw[:2] == b"PK":
        return xlsx_sheets(raw)
    import xlrd
    b = xlrd.open_workbook(file_contents=raw)
    return {s.name: [[s.cell_value(r, c) if s.cell_value(r, c) != "" else None for c in range(s.ncols)] for r in range(s.nrows)] for s in b.sheets()}


def cell_day(v):
    """a workbook's date: an Excel day number between 1919 and 2064, or words day_of reads."""
    x = num(v)
    if x is not None and 7000 < x < 60000 and x == int(x):
        return date.fromordinal(693594 + int(x)).isoformat()
    return day_of(v) if v is not None and x is None or (x is not None and 190000 < x < 206000) else None


def book(raw, wanted=None, freq=None):
    """every sheet of a workbook with dates down one of its first three columns: <sheet>|<header>, or <sheet>|#<column> when
    the header is blank or repeats."""
    for name, rows in sheets(raw).items():
        for r in rows:                                                  # month and year in two columns become one date
            a, b = (r + [None, None])[:2]
            if a is None or b is None:
                continue
            m, y = MON.get(str(a).strip()[:3].lower()), num(b)
            if not m and num(a) and 1900 < num(a) < 2100 and num(b) and 1 <= num(b) <= 12:
                m, y = int(num(b)), num(a)
            if m and y and 1900 < y < 2100:
                r[0], r[1] = "%d-%02d" % (y, m), None
        best = max(((sum(1 for r in rows if len(r) > c and cell_day(r[c])), -c) for c in (0, 1, 2)), default=(0, 0))
        c = -best[1]
        if best[0] < 8:
            continue
        top = next(i for i, r in enumerate(rows) if len(r) > c and cell_day(r[c]))
        days = [cell_day(r[c]) if len(r) > c else None for r in rows]
        o = [date.fromisoformat(d).toordinal() for d in days if d][-30:]
        gap = sorted(b - a for a, b in zip(o, o[1:]))[len(o) // 2 - 1]
        q = freq or ("M" if 25 < gap < 40 else "Q" if 80 < gap < 100 else "A" if 350 < gap < 380 else "D")
        width = max(len(r) for r in rows[top:])
        heads = []
        for j in range(width):
            h = next((str(rows[i][j]).strip() for i in range(top - 1, -1, -1) if len(rows[i]) > j and rows[i][j] not in (None, "")), "")
            heads.append(h)
        for j in range(width):
            if j == c:
                continue
            k = "%s|%s" % (name, heads[j] if heads[j] and heads.count(heads[j]) == 1 else "#%d" % j)
            if wanted is not None and k not in wanted:
                continue
            out = {}
            for r, d in zip(rows, days):
                v = num(r[j]) if d and len(r) > j and r[j] is not None else None
                if v is not None:
                    out[start(d, q)] = v
            if out:
                yield k, sorted(map(list, out.items()))


def hqm(raw, wanted=None):
    """the Treasury's high quality corporate bond spot rates: maturities down the side, months across. <maturity in years>."""
    for rows in sheets(raw).values():
        acc, months = {}, {}
        for i, r in enumerate(rows):
            if not months:
                m = {j: MON[str(x).strip()[:3].lower()] for j, x in enumerate(r) if x is not None and str(x).strip()[:3].lower() in MON}
                if len(m) >= 1 and i:
                    yr = None
                    for j in range(max(m) + 1):
                        y = num(rows[i - 1][j]) if len(rows[i - 1]) > j else None
                        yr = int(y) if y and 1980 < y < 2100 else yr
                        if j in m and yr:
                            months[j] = "%d-%02d-01" % (yr, m[j])
                continue
            k = num(r[0]) if r else None
            if k is None or (wanted is not None and "%g" % k not in wanted):
                continue
            for j, d in months.items():
                if len(r) > j and num(r[j]) is not None:
                    acc.setdefault("%g" % k, {})[d] = num(r[j])
        for k, o in acc.items():
            yield k, sorted(map(list, o.items()))


def cslt(raw, wanted=None):
    """the Treasury's cross-border flows (TIC): cslt.json inside cslt.zip, one list of dated numbers a series."""
    z = zipfile.ZipFile(io.BytesIO(raw))
    for s in json.loads(z.read(next(n for n in z.namelist() if n.lower().endswith(".json"))))["series"]:
        if wanted is None or s["source_id"] in wanted:
            o = [[d[:10], num(v)] for d, v in s["observations"] if num(v) is not None]
            if o:
                yield s["source_id"], sorted(o)


def sdmx_xml(raw, wanted=None):
    """SDMX as xml (IMF): the series' own code attributes joined by dots."""
    for b in re.split(rb"</(?:[\w.-]+:)?Series>", raw):
        m = re.search(rb"<(?:[\w.-]+:)?Series\b([^>]*)>", b)
        if not m:
            continue
        a = dict((k.decode(), v.decode()) for k, v in ATT.findall(m.group(1)))
        k = ".".join(a[c] for c in ("FREQUENCY", "FREQ", "COUNTRY", "REF_AREA", "INDICATOR", "DATA_TRANSFORMATION", "UNIT", "TYPE_OF_TRANSFORMATION") if c in a)
        if wanted is not None and k not in wanted:
            continue
        out = {}
        for o in re.finditer(rb"<(?:[\w.-]+:)?Obs\b([^>]*?)/?>", b):
            x = dict(ATT.findall(o.group(1)))
            tp, v = x.get(b"TIME_PERIOD", b"").decode(), num(x.get(b"OBS_VALUE", b"").decode())
            d = tp + "-01-01" if re.fullmatch(r"\d{4}", tp) else day_of(tp.replace("-M", "-"))
            if d and v is not None:
                out[d] = v
        if out:
            yield k, sorted(map(list, out.items()))


def boj(raw, wanted=None):
    """the Bank of Japan's own interface."""
    for s in json.loads(raw).get("RESULTSET") or []:
        k, v = s.get("SERIES_CODE"), s.get("VALUES") or {}
        if wanted is None or k in wanted:
            o = [[day_of(str(d)), num(x)] for d, x in zip(v.get("SURVEY_DATES") or [], v.get("VALUES") or []) if num(x) is not None and day_of(str(d))]
            if o:
                yield k, sorted(o)


def fiscal(raw, wanted=None, last="", by=""):
    """the Treasury's Fiscal Data: every number column by record date. last="Q": the last reading of each quarter.
    by="month": the monthly statement's row of the month itself, with receipts minus outlays as `balance`."""
    acc = {}
    rows = sorted(json.loads(raw)["data"], key=lambda r: (r["record_date"], int(num(r.get("src_line_nbr")) or 0)))     # last year's row of a month comes first
    end = rows[-1]["record_date"] if rows else ""
    for r in rows:
        d, vals = r["record_date"], {k: num(v) for k, v in r.items() if k.endswith("_amt") and num(v) is not None}
        if by == "owner":                                              # the Treasury Bulletin's table of who owns the debt; a later issue replaces an earlier one
            v = num(r.get("securities_bil_amt"))
            if v is not None and (wanted is None or r["securities_owner"] in wanted):
                acc.setdefault(r["securities_owner"], {})[start(r["end_of_month"], "Q")] = v
            continue
        if by == "month":
            m = str(r.get("classification_desc")).strip()[:3].lower()
            if MON.get(m) != int(d[5:7]):
                continue
            a, b = vals.get("current_month_gross_rcpt_amt"), vals.get("current_month_gross_outly_amt")
            if a is not None and b is not None:
                vals["balance"] = round(a - b, 2)
            d = d[:7] + "-01"
        elif last:
            d = start(d, last)
            if d == start(end, last) and int(end[8:]) < 28 or d == start(end, last) and last == "Q" and int(end[5:7]) % 3:
                continue                                                  # the running quarter isn't over yet
        for k, v in vals.items():
            if wanted is None or k in wanted:
                acc.setdefault(k, {})[d] = v
    for k, o in acc.items():
        yield k, sorted(map(list, o.items()))


def recessions(raw, wanted=None):
    """the NBER's business cycle dates: 1 from the month after a peak through the trough, 0 otherwise, up to last month."""
    spans, last = [], None
    for rows in sheets(raw).values():
        for r in rows:
            ds = []
            for c in r:
                m = re.search(r"([A-Z][a-z]{2,8})\.?\s+(1[89]\d\d|20\d\d)", str(c or ""))
                d = "%s-%02d" % (m.group(2), MON[m.group(1)[:3].lower()]) if m and m.group(1)[:3].lower() in MON else (cell_day(c) or "")[:7]
                if d:
                    ds.append(d)
            if len(ds) >= 2 and ds[0] < ds[1] and int(ds[1][:4]) - int(ds[0][:4]) < 7:
                spans.append((ds[0], ds[1]))
        if spans:
            break
    if len(spans) < 20:
        return
    now, out, y, m = date.today().strftime("%Y-%m"), [], 1854, 12
    while "%d-%02d" % (y, m) < now:
        k = "%d-%02d" % (y, m)
        out.append([k + "-01", 1.0 if any(a < k <= b for a, b in spans) else 0.0])
        y, m = y + (m == 12), m % 12 + 1
    yield "USREC", out
    yield "USRECM", [[d, 1.0 if any(a <= d[:7] <= b for a, b in spans) else 0.0] for d, _ in out]          # from the peak month itself


def html_table(raw, wanted=None):
    """a page's table of dates and one number, as `value` (the Board's real dollar indexes)."""
    out = {}
    for a, b in re.findall(r"<th[^>]*>\s*([^<]+?)\s*</th>\s*<td[^>]*>\s*([^<]*?)\s*</td>", raw.decode("latin-1"), re.S):
        if day_of(a.title()) and num(b) is not None:
            out[day_of(a.title())] = num(b)
    if out:
        yield "value", sorted(map(list, out.items()))


def long_csv(raw, wanted=None, by=(), cols=(), day="date", only=None):
    """one reading a row: the series is the `by` columns and the value column's name joined by |."""
    acc = {}
    for r in csv.DictReader(io.StringIO(raw.decode("utf-8-sig", "replace"))):
        d = day_of(r.get(day))
        if not d or (only and any(r.get(k) != v for k, v in only.items())):
            continue
        for c in cols:
            sid, v = "|".join([r[b].strip() for b in by] + [c]), num(r.get(c))
            if v is not None and (wanted is None or sid in wanted):
                acc.setdefault(sid, {})[d] = v
    for sid, o in acc.items():
        yield sid, sorted(map(list, o.items()))


def wide_csv(raw, wanted=None, name="RegionName", only=None):
    """one series a row, one month a column (Zillow)."""
    rd = csv.DictReader(io.StringIO(raw.decode("utf-8-sig", "replace")))
    for r in rd:
        if (wanted is None or r[name] in wanted) and (not only or r[name] == only):
            o = [[day_of(k)[:7] + "-01", num(v)] for k, v in r.items() if k and day_of(k) and num(v) is not None]
            if o:
                yield r[name], sorted(o)


def dfa(raw, wanted=None):
    """the Board's distributional accounts: file|group|column; Top1 = the top 0.1% and the rest of the top 1% together."""
    z = zipfile.ZipFile(io.BytesIO(raw))
    for n in z.namelist():
        f = n.rsplit("/", 1)[-1][:-4]
        if not re.fullmatch(r"dfa-networth-(levels|shares)(-detail)?", f):
            continue
        acc = {}
        for r in csv.DictReader(io.StringIO(z.read(n).decode("utf-8-sig", "replace"))):
            d, g = day_of(r["Date"].replace(":", "-")), r["Category"]
            for h, v in r.items():
                if d and h not in ("Date", "Category") and num(v) is not None:
                    acc.setdefault("%s|%s|%s" % (f, g, h), {})[d] = num(v)
                    if g in ("TopPt1", "RemainingTop1"):
                        o = acc.setdefault("%s|Top1|%s" % (f, h), {})
                        o[d] = o.get(d, 0) + num(v)
        for sid, o in acc.items():
            if wanted is None or sid in wanted:
                yield sid, sorted(map(list, o.items()))


def panel(raw, wanted=None, sheet="Data", key="countrycode", year="year", cols=()):
    """a workbook with one row a country and year (Penn World Table)."""
    head, acc = None, {}
    for r in sheets(raw)[sheet]:
        if head is None:
            if key in r:
                head = {h: i for i, h in enumerate(r)}
            continue
        if len(r) <= max(head[key], head[year]) or not r[head[key]] or num(r[head[year]]) is None:
            continue
        for c in cols:
            sid, v = "%s|%s" % (r[head[key]], c), num(r[head[c]]) if head[c] < len(r) else None
            if v is not None and (wanted is None or sid in wanted):
                acc.setdefault(sid, []).append(["%04d-01-01" % int(float(r[head[year]])), v])
    for sid, o in acc.items():
        yield sid, sorted(o)


def partners(raw, wanted=None):
    """Census goods trade by country: one row a country and year, a column a month (IJAN.., EJAN..)."""
    head, acc = None, {}
    for r in next(iter(sheets(raw).values())):
        u = [str(c or "").strip().upper() for c in r]
        if head is None:
            if "CTY_CODE" in u and "IJAN" in u:
                head = {h: i for i, h in enumerate(u)}
            continue
        code, y = u[head["CTY_CODE"]].split(".")[0], num(u[head["YEAR"]])
        for way in "IE":
            sid = "%s|%s" % (code, way)
            if y and (wanted is None or sid in wanted):
                for i, mo in enumerate("JAN FEB MAR APR MAY JUN JUL AUG SEP OCT NOV DEC".split()):
                    v = num(r[head[way + mo]]) if way + mo in head and head[way + mo] < len(r) else None
                    if v:
                        acc.setdefault(sid, []).append(["%04d-%02d-01" % (int(y), i + 1), v])
    for sid, o in acc.items():
        yield sid, sorted(o)


def bis_wide(raw, wanted=None, dims=()):
    """the BIS's own bulk file, one row a series and one column a month or quarter; the id is its codes joined by dots."""
    z = zipfile.ZipFile(io.BytesIO(raw))
    with z.open(z.namelist()[0]) as f:
        rd = csv.reader(io.TextIOWrapper(f, encoding="utf-8-sig"))
        head = next(rd)
        ix, days = [head.index(d) for d in dims], [(i, day_of(h.replace("-Q", "Q"))) for i, h in enumerate(head) if re.fullmatch(r"\d{4}-(\d\d|Q\d)", h)]
        for r in rd:
            sid = ".".join(r[i] for i in ix)
            if wanted is None or sid in wanted:
                o = [[d, num(r[i])] for i, d in days if i < len(r) and num(r[i]) is not None]
                if o:
                    yield sid, o


def eia_api(raw, wanted=None):
    """EIA's own data service, already joined page by page: [{series, period, value}]."""
    acc = {}
    for r in json.loads(raw):
        d, v = day_of(r["period"]), num(r.get("value"))
        if d and v is not None and (wanted is None or r["series"] in wanted):
            acc.setdefault(r["series"], {})[d] = v
    for sid, o in acc.items():
        yield sid, sorted(map(list, o.items()))


def bea_api(raw, wanted=None):
    """BEA's own data service (balance of payments, investment position), one answer: [{TimeSeriesId, TimePeriod, DataValue}]."""
    acc = {}
    for r in json.loads(raw):
        k, t = r.get("TimeSeriesId"), str(r.get("TimePeriod"))
        v = num(str(r.get("DataValue")).replace(",", ""))
        g = re.fullmatch(r"(\d{4})Q([1-4])", t)
        if v is not None and (g or re.fullmatch(r"\d{4}", t)) and (wanted is None or k in wanted):
            acc.setdefault(k, {})["%s-%02d-01" % (g.group(1), 3 * int(g.group(2)) - 2) if g else t + "-01-01"] = v
    for k, o in acc.items():
        yield k, sorted(map(list, o.items()))


def dol_api(raw, wanted=None):
    """the Labor Department's open data service, national weekly claims since 1967, one row a week by the Saturday it ends on:
    c3 covered employment, c4/c5 initial claims plain and adjusted, c6/c7 continued claims, c8/c9 their four-week averages.
    IUR = adjusted continued claims as a percent of covered employment, the insured unemployment rate as it is published."""
    acc = {}
    for r in json.loads(raw):
        d = day_of(str(r.get("rptdate"))[:10])
        if not d:
            continue
        v = {k: num(r.get(k)) for k in ("c3", "c4", "c5", "c6", "c7", "c8", "c9")}
        if v["c7"] and v["c3"]:
            v["IUR"] = round(100.0 * v["c7"] / v["c3"], 1)
        for k, x in v.items():
            if x and (wanted is None or k in wanted):                     # the averages stand at 0 until there are four weeks
                acc.setdefault(k, {})[d] = x
    for k, o in acc.items():
        yield k, sorted(map(list, o.items()))


READERS = {"customs_jp": customs_jp, "dol_api": dol_api, "bea_api": bea_api, "table_csv": table_csv, "sdmx": sdmx_csv, "worldbank": worldbank, "eia": eia_xls, "after_notes": after_notes, "named": named, "nyfed_rates": nyfed_rates, "claims": claims, "desk": desk_operations, "fhfa": fhfa, "book": book, "hqm": hqm, "cslt": cslt, "sdmx_xml": sdmx_xml, "boj": boj, "fiscal": fiscal, "recessions": recessions, "html_table": html_table, "long_csv": long_csv, "wide_csv": wide_csv, "dfa": dfa, "panel": panel, "partners": partners, "bis_wide": bis_wide, "eia_api": eia_api}
