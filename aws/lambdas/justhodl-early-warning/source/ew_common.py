"""Shared pieces of justhodl-early-warning: the honest client, a spreadsheet reader, and the arithmetic every reading uses."""
from datetime import date
import io
import math
import re
import xml.etree.ElementTree as ET
import zipfile

NS = {"m": "http://schemas.openxmlformats.org/spreadsheetml/2006/main"}
REL = "{http://schemas.openxmlformats.org/officeDocument/2006/relationships}id"


class Refused(RuntimeError):
    """A publisher did not answer a request."""


class Shape(RuntimeError):
    """A publisher answered, but not in the layout the reader knows."""


class Waiting(RuntimeError):
    """A reading that is switched off until something it needs exists (a key the owner stores himself)."""


def number(text):
    """A float from a cell or a CSV field; None for blanks, NA, x, '-' and the like."""
    if text is None:
        return None
    if isinstance(text, (int, float)):
        return None if (isinstance(text, float) and math.isnan(text)) else float(text)
    s = str(text).strip().replace(",", "")
    if not s or s in ("-", "x", "X", "NA", "N/A", "na", "..", "(D)", "(S)", "(NA)"):
        return None
    try:
        return float(s)
    except ValueError:
        return None


def workbook(raw):
    """{sheet name: [[cell text, ...], ...]} for an .xlsx, read with the standard library only."""
    if raw[:2] != b"PK":
        raise Shape("not an .xlsx workbook")
    z = zipfile.ZipFile(io.BytesIO(raw))
    shared = []
    if "xl/sharedStrings.xml" in z.namelist():
        for si in ET.fromstring(z.read("xl/sharedStrings.xml")).findall("m:si", NS):
            shared.append("".join(t.text or "" for t in si.iter("{%s}t" % NS["m"])))
    book = ET.fromstring(z.read("xl/workbook.xml"))
    rels = ET.fromstring(z.read("xl/_rels/workbook.xml.rels"))
    target = {x.get("Id"): x.get("Target") for x in rels}
    out = {}
    for sheet in book.find("m:sheets", NS):
        path = target[sheet.get(REL)].lstrip("/")
        path = path if path.startswith("xl/") else "xl/" + path
        rows = []
        for row in ET.fromstring(z.read(path)).iter("{%s}row" % NS["m"]):
            cells = {}
            for c in row.findall("m:c", NS):
                ref = re.match(r"[A-Z]+", c.get("r") or "A").group(0)
                col = 0
                for ch in ref:
                    col = col * 26 + ord(ch) - 64
                v = c.find("m:v", NS)
                if c.get("t") == "s" and v is not None:
                    val = shared[int(v.text)]
                elif c.get("t") == "inlineStr":
                    val = "".join(t.text or "" for t in c.iter("{%s}t" % NS["m"]))
                else:
                    val = v.text if v is not None else ""
                cells[col] = val
            if cells:
                rows.append([cells.get(i, "") for i in range(1, max(cells) + 1)])
        out[sheet.get("name")] = rows
    return out


def pct(now, before):
    if now is None or before in (None, 0):
        return None
    return round((now / before - 1.0) * 100.0, 2)


def zscore(value, history):
    """How unusual `value` is against `history` (standard deviations from its mean); None with too little history."""
    xs = [x for x in history if x is not None]
    if value is None or len(xs) < 8:
        return None
    mean = sum(xs) / len(xs)
    sd = math.sqrt(sum((x - mean) ** 2 for x in xs) / (len(xs) - 1))
    return None if sd == 0 else round((value - mean) / sd, 2)


def month_key(year, month):
    return "%04d-%02d" % (int(year), int(month))


def shift_month(key, by):
    y, m = int(key[:4]), int(key[5:7])
    n = y * 12 + (m - 1) + by
    return "%04d-%02d" % (n // 12, n % 12 + 1)


def rolling_yoy(series, span=3):
    """{month: % change of the `span`-month sum on the same months a year earlier} for a {month: value} series."""
    out = {}
    for key in sorted(series):
        now = [series.get(shift_month(key, -i)) for i in range(span)]
        then = [series.get(shift_month(key, -12 - i)) for i in range(span)]
        if None in now or None in then:
            continue
        out[key] = pct(sum(now), sum(then))
    return out


def quarter_key(text):
    """'2026-Q2', '2026Q2', '2026-04-01' (a quarter's first month) -> '2026-Q2'."""
    s = str(text).strip()
    m = re.match(r"^(\d{4})-?Q([1-4])$", s)
    if m:
        return "%s-Q%s" % (m.group(1), m.group(2))
    m = re.match(r"^(\d{4})-(\d{2})(?:-\d{2})?$", s)
    if m:
        return "%s-Q%d" % (m.group(1), (int(m.group(2)) - 1) // 3 + 1)
    return None


def shift_quarter(key, by):
    y, q = int(key[:4]), int(key[-1])
    n = y * 4 + (q - 1) + by
    return "%04d-Q%d" % (n // 4, n % 4 + 1)


def iso(d):
    return d.isoformat() if isinstance(d, date) else d
