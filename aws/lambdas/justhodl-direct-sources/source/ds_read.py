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


def frb_freq(sid):
    """the ending of the Board's series name says how often it is published: .B business days, .D days, .W* weeks, .M, .Q, .A."""
    t = sid.rsplit(".", 1)[-1][:1]
    return {"B": "D", "D": "D", "W": "W", "T": "W", "M": "M", "Q": "Q", "A": "A"}.get(t, "D")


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
                    q, out = frb_freq(sid), {}
                    for o in OBS.finditer(b, m.end()):
                        a = dict(ATT.findall(o.group(1)))
                        v = num(a.get(b"OBS_VALUE", b"").decode())
                        t = a.get(b"TIME_PERIOD", b"").decode()[:10]
                        if v is None or len(t) != 10 or a.get(b"OBS_STATUS") in (b"ND", b"NC", b"NA") or v == -9999:
                            continue
                        out[start(t, q)] = v
                    yield sid, sorted(map(list, out.items()))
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


def census(raw, wanted=None, names=None):
    """one economic indicator program: <category>.<data type>.<place>.<SA|NSA>."""
    z = zipfile.ZipFile(io.BytesIO(raw))
    for member in [n for n in z.namelist() if n.lower().endswith(".csv")]:
        sec, tab, acc = None, {}, {}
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
            elif sec == "DATA" and r[0].strip().isdigit() and len(r) >= 7:
                per, cat, dt, et, geo, adj, val = [x.strip() for x in r[:7]]
                if et not in ("0", ""):
                    continue
                v, day = num(val), census_day((tab.get("TIME PERIODS", {}).get(per) or [""])[0])
                if v is None or not day:
                    continue
                c, t, g = tab["CATEGORIES"].get(cat, [cat]), tab["DATA TYPES"].get(dt, [dt]), tab.get("GEO LEVELS", {}).get(geo, [geo])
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
        yield h, sorted(map(list, o.items()))


def table_csv(raw, **kw):
    return table(csv.reader(io.StringIO(raw.decode("utf-8-sig", "replace"))), **kw)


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
