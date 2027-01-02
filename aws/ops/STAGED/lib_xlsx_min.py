"""A small reader of .xlsx workbooks with the standard library only: sheet names and each sheet's rows.

A workbook is a zip of XML parts. This reads the shared strings, the sheet list and every cell's stored value; dates are
left as the serial numbers the file stores (serial_date turns one into an ISO date). No formula is evaluated.
"""
from datetime import date, timedelta
import io
import re
import xml.etree.ElementTree as ET
import zipfile

NS = {"m": "http://schemas.openxmlformats.org/spreadsheetml/2006/main",
      "r": "http://schemas.openxmlformats.org/officeDocument/2006/relationships",
      "p": "http://schemas.openxmlformats.org/package/2006/relationships"}
MAX_PART = 64 * 1024 * 1024


def _column(ref):
    n = 0
    for ch in re.match(r"[A-Z]+", ref).group(0):
        n = n * 26 + ord(ch) - 64
    return n - 1


def serial_date(value):
    """An Excel day serial (1900 system) as an ISO date; None when it is not a plausible day."""
    try:
        days = float(value)
    except (TypeError, ValueError):
        return None
    if not 20000 <= days <= 80000:           # 1954 .. 2119
        return None
    return (date(1899, 12, 30) + timedelta(days=int(days))).isoformat()


def workbook(raw):
    """{sheet name: [row, ...]} in the workbook's order; a row is a list of str / float / None."""
    try:
        zf = zipfile.ZipFile(io.BytesIO(raw))
    except zipfile.BadZipFile as e:
        raise ValueError("not a workbook: %s" % e)
    names = set(zf.namelist())

    def part(name):
        if zf.getinfo(name).file_size > MAX_PART:
            raise ValueError("a part of the workbook is larger than expected: %s" % name)
        return ET.fromstring(zf.read(name))

    strings = []
    if "xl/sharedStrings.xml" in names:
        for si in part("xl/sharedStrings.xml").findall("m:si", NS):
            strings.append("".join(t.text or "" for t in si.iter("{%s}t" % NS["m"])))
    rels = {}
    if "xl/_rels/workbook.xml.rels" in names:
        for rel in part("xl/_rels/workbook.xml.rels").findall("p:Relationship", NS):
            target = rel.get("Target") or ""
            rels[rel.get("Id")] = target.lstrip("/") if target.startswith("/") else "xl/" + target
    out = {}
    for sheet in part("xl/workbook.xml").find("m:sheets", NS).findall("m:sheet", NS):
        path = rels.get(sheet.get("{%s}id" % NS["r"]))
        if not path or path not in names:
            continue
        rows = []
        for row in part(path).iter("{%s}row" % NS["m"]):
            cells = []
            for c in row.findall("m:c", NS):
                at = _column(c.get("r") or "A1") if c.get("r") else len(cells)
                while len(cells) < at:
                    cells.append(None)
                kind, v = c.get("t"), c.find("m:v", NS)
                if kind == "inlineStr":
                    value = "".join(t.text or "" for t in c.iter("{%s}t" % NS["m"]))
                elif v is None or v.text is None:
                    value = None
                elif kind == "s":
                    value = strings[int(v.text)]
                elif kind in ("str", "b", "e"):
                    value = v.text
                else:
                    try:
                        value = float(v.text)
                    except ValueError:
                        value = v.text
                cells.append(value)
            rows.append(cells)
        out[sheet.get("name")] = rows
    if not out:
        raise ValueError("the workbook has no readable sheet")
    return out
