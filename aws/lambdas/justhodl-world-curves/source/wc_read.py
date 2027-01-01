"""Readers of the publishers' files (text or bytes in, rows out; no network here)."""
import csv
import io
import re
import zipfile
from datetime import date, timedelta
from xml.etree import ElementTree

import wc_core as C

ES = {"ENE": 1, "FEB": 2, "MAR": 3, "ABR": 4, "MAY": 5, "JUN": 6, "JUL": 7, "AGO": 8, "SEP": 9, "OCT": 10, "NOV": 11, "DIC": 12}


def num(x):
    try:
        v = float(str(x).strip())
        return v if C.fin(v) else None
    except (TypeError, ValueError):
        return None


def bde(raw):
    """a table of the Bank of Spain: {series code: rows}, monthly averages or daily"""
    text = raw.decode("latin-1") if isinstance(raw, bytes) else raw
    codes, out, kind = [], {}, "M"
    for r in csv.reader(io.StringIO(text)):
        if not r:
            continue
        if not codes:
            codes = [x.strip() for x in r[1:]]
            continue
        if r[0].startswith("FRECUENCIA"):
            kind = "D" if "DIARIA" in r[1:] else "M"
        m = re.match(r"^(?:(\d{1,2}) )?([A-Z]{3}) (\d{4})$", r[0].strip())
        if not m or m.group(2) not in ES:
            continue
        d = "%s-%02d-%s" % (m.group(3), ES[m.group(2)], ("%02d" % int(m.group(1))) if m.group(1) else "15")
        for c, x in zip(codes, r[1:]):
            v = num(x)
            if v is not None:
                out.setdefault(c, []).append((d, v))
    return {c: C.rows(q, kind) for c, q in out.items()}


def bundesbank(raw, kind):
    text = raw.decode("utf-8-sig") if isinstance(raw, bytes) else raw
    out = []
    for line in text.splitlines():
        x = line.split(";")
        if re.match(r"^\d{4}-\d{2}(-\d{2})?$", x[0]) and len(x) > 1:
            v = num(x[1].replace(",", "."))
            if v is not None:
                out.append((x[0], v))
    return C.rows(out, kind)


def oecd(raw):
    """{(country, measure): rows}: monthly averages"""
    text = raw.decode("utf-8-sig") if isinstance(raw, bytes) else raw
    out = {}
    for x in csv.DictReader(io.StringIO(text)):
        if x.get("FREQ", "M") == "M" and x.get("MEASURE") in ("IRLT", "IR3TIB", "IRSTCI") and len(x.get("TIME_PERIOD") or "") == 7:
            v = num(x.get("OBS_VALUE"))
            if v is not None:
                out.setdefault((x["REF_AREA"], x["MEASURE"]), []).append((x["TIME_PERIOD"], v))
    return {k: C.rows(q, "M") for k, q in out.items()}


def ecb(raw, kind="D"):
    """{series key: rows} of an ECB csv answer"""
    text = raw.decode("utf-8-sig") if isinstance(raw, bytes) else raw
    out = {}
    for x in csv.DictReader(io.StringIO(text)):
        v = num(x.get("OBS_VALUE"))
        if v is not None:
            out.setdefault(x["KEY"], []).append((x["TIME_PERIOD"], v))
    return {k: C.rows(q, kind) for k, q in out.items()}


def hkma(records):
    """daily yields of Hong Kong: Exchange Fund bills and notes ("91d", "2y", "10y") or government bonds ("g10y")"""
    out = {}
    for r in records or []:
        for k, v in r.items():
            m = re.match(r"^ef[bn]_(\d+[dy])$", k)
            g = re.match(r"^closing_ref_rate_(\d+y)", k)
            if (m or g) and C.fin(v) and v:
                out.setdefault(m.group(1) if m else "g" + g.group(1), []).append((r["end_of_day"], v))
    return {k: C.rows(q, "D") for k, q in out.items()}


def statcan(raw, want):
    """{vector: rows} of a Statistics Canada table"""
    z = zipfile.ZipFile(io.BytesIO(raw))
    out = {}
    with z.open(next(n for n in z.namelist() if "MetaData" not in n)) as fh:
        for x in csv.DictReader(io.TextIOWrapper(fh, "utf-8-sig")):
            if x.get("VECTOR") in want:
                v = num(x.get("VALUE"))
                if v is not None:
                    out.setdefault(x["VECTOR"], []).append((x["REF_DATE"], v))
    return {k: C.rows(q, "W" if len(q[0][0]) == 10 else "M") for k, q in out.items()}


NS = "{http://schemas.openxmlformats.org/spreadsheetml/2006/main}"
REL = "{http://schemas.openxmlformats.org/officeDocument/2006/relationships}"


def boe_book(raw, keep=(1, 2, 3, 5, 7, 10, 15, 20, 25, 30), short=False):
    """{day: {years: yield}} of the spot curve sheet of a Bank of England workbook (short: the sheet by months)"""
    z = zipfile.ZipFile(io.BytesIO(raw))
    names = z.namelist()
    words = []
    if "xl/sharedStrings.xml" in names:
        words = ["".join(t.text or "" for t in si.iter(NS + "t")) for si in ElementTree.fromstring(z.read("xl/sharedStrings.xml"))]
    rels = {r.get("Id"): r.get("Target") for r in ElementTree.fromstring(z.read("xl/_rels/workbook.xml.rels"))}
    path = None
    for s in ElementTree.fromstring(z.read("xl/workbook.xml")).iter(NS + "sheet"):
        name = s.get("name", "").lower()
        if (("spot" in name and "short" in name) if short else ("spot curve" in name and "short" not in name)):
            path = "xl/" + rels[s.get(REL + "id")].lstrip("/").replace("xl/", "")
    if not path:
        return {}
    mats, out = None, {}
    for _ev, row in ElementTree.iterparse(io.BytesIO(z.read(path))):
        if row.tag != NS + "row":
            continue
        q = {}
        for c in row:
            v = c.find(NS + "v")
            if v is not None and v.text is not None:
                q[re.match(r"[A-Z]+", c.get("r")).group(0)] = words[int(v.text)] if c.get("t") == "s" else v.text
        head = str(q.get("A", "")).strip().lower()
        if head.startswith("years"):
            mats = {k: round(num(v), 4) for k, v in q.items() if num(v) is not None and round(num(v), 4) in keep}
        elif mats and num(q.get("A")) and num(q["A"]) > 20000:
            d = (date(1899, 12, 30) + timedelta(days=int(num(q["A"])))).isoformat()
            y = {"%g" % m: round(num(q[k]), 4) for k, m in mats.items() if num(q.get(k)) is not None}
            if y:
                out[d] = y
        row.clear()
    return out


def boe_zip(raw, newest=False):
    """the gilt curve of every workbook in the archive (newest: only the one that is still being added to)"""
    z = zipfile.ZipFile(io.BytesIO(raw))
    out = {}
    for n in z.namelist():
        if re.search(r"nominal", n, re.I) and n.lower().endswith(".xlsx") and (not newest or "present" in n.lower()):
            out.update(boe_book(z.read(n)))
    return out


def boe_ois(raw):
    """{day: 3-month rate} the sterling overnight swap curve prices"""
    z = zipfile.ZipFile(io.BytesIO(raw))
    out = {}
    for n in z.namelist():
        if re.search(r"\bOIS\b", n) and n.lower().endswith(".xlsx"):
            out.update({d: q["0.25"] for d, q in boe_book(z.read(n), (0.25,), True).items() if "0.25" in q})
    return out


def snb(raw):
    """{years: rows} of the Swiss National Bank's Confederation curve"""
    text = raw.decode("utf-8-sig") if isinstance(raw, bytes) else raw
    out = {}
    for r in csv.reader(io.StringIO(text), delimiter=";"):
        if len(r) == 4 and r[1] == "CHF" and re.match(r"^\d+J$", r[2]) and num(r[3]) is not None:
            out.setdefault(r[2][:-1], []).append((r[0], num(r[3])))
    return {k: C.rows(q, "D") for k, q in out.items()}


def mof(*books):
    """{years: rows} of Japan's Ministry of Finance: every maturity since September 1974, then the running month"""
    out = {}
    for raw in books:
        head = None
        for r in csv.reader(io.StringIO(raw.decode("shift_jis", "replace") if isinstance(raw, bytes) else raw)):
            if r and r[0].strip() == "Date":
                head = [x.strip().rstrip("Y") for x in r]
            elif head and r and re.match(r"^\d{4}/\d{1,2}/\d{1,2}$", r[0].strip()):
                day = "%04d-%02d-%02d" % tuple(int(x) for x in r[0].strip().split("/"))
                for y, v in zip(head[1:], r[1:]):
                    if num(v) is not None:
                        out.setdefault(y, {})[day] = num(v)
    return {y: C.rows(list(q.items()), "D") for y, q in out.items()}


def boc(raw):
    """{years: rows} of the Bank of Canada's benchmark yields"""
    text = raw.decode("utf-8-sig") if isinstance(raw, bytes) else raw
    rs = list(csv.reader(io.StringIO(text)))
    i = next(k for k, r in enumerate(rs) if r and r[0] == "date")
    out = {}
    for j, h in enumerate(rs[i][1:], 1):
        m = re.match(r"BD\.CDN\.(2YR|5YR|10YR|LONG)\.", h)
        if m:
            out[{"2YR": "2", "5YR": "5", "10YR": "10", "LONG": "30"}[m.group(1)]] = C.rows([(r[0], num(r[j])) for r in rs[i + 1:] if len(r) > j], "D")
    return out


def imf(raw, want):
    """{country: rows} of an IMF answer (monthly averages)"""
    text = raw.decode("utf-8", "replace") if isinstance(raw, bytes) else raw
    out = {}
    for attrs, body in re.findall(r"<Series\s([^>]*)>(.*?)</Series>", text, re.S):
        c = re.search(r'COUNTRY="([A-Z]{3})"', attrs)
        if c and c.group(1) in want:
            q = [(p.replace("-M", "-"), num(v)) for p, v in re.findall(r'TIME_PERIOD="([^"]+)" OBS_VALUE="([^"]+)"', body)]
            out[c.group(1)] = C.rows([x for x in q if x[1] is not None], "M")
    return out


def sedlabanki(raw, want):
    """the Central Bank of Iceland's XML: {maturity: rows} for the series numbers in want {maturity: number}"""
    text, by, out = raw.decode("utf-8", "replace"), {v: k for k, v in want.items()}, {}
    for number, body in re.findall(r'<TimeSeries ID="(\d+)">(.*?)</TimeSeries>', text, re.S):
        if number in by:
            q = re.findall(r"<Date>(\d+)/(\d+)/(\d{4})[^<]*</Date>\s*<Value>([^<]+)</Value>", body)          # month first
            out[by[number]] = C.rows([("%s-%02d-%02d" % (y, int(m), int(d)), num(v)) for m, d, y, v in q], "D")
    return out


def bill_as_bond(rs):
    """a 3-month Treasury bill's discount rate as the yield a bond would show (the New York Fed's conversion)"""
    return [[d, round(100 * 365 * v / 100 / (360 - 91 * v / 100), 4), k] for d, v, k in rs]


def fred(doc):
    return C.rows([(o.get("date"), num(o.get("value"))) for o in (doc or {}).get("observations") or []], "D")


def tv(doc):
    return C.rows([(o.get("date"), num(o.get("value"))) for o in (doc or {}).get("observations") or []], "D")
