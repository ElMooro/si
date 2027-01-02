"""Excel readers for the energy map (pure): xlsx by its XML parts (as justhodl-damodaran reads them), old xls by xlrd."""
from __future__ import annotations

import io
import zipfile
import xml.etree.ElementTree as ET

NS = {"m": "http://schemas.openxmlformats.org/spreadsheetml/2006/main",
      "r": "http://schemas.openxmlformats.org/officeDocument/2006/relationships",
      "p": "http://schemas.openxmlformats.org/package/2006/relationships"}


def _col(ref):
    n = 0
    for ch in ref:
        if ch.isalpha():
            n = n * 26 + (ord(ch.upper()) - 64)
    return n - 1


def xlsx_book(raw):
    z = zipfile.ZipFile(io.BytesIO(raw))
    names = set(z.namelist())
    shared = []
    if "xl/sharedStrings.xml" in names:
        for si in ET.fromstring(z.read("xl/sharedStrings.xml")).findall("m:si", NS):
            shared.append("".join(t.text or "" for t in si.iter("{%s}t" % NS["m"])))
    wb = ET.fromstring(z.read("xl/workbook.xml"))
    pr = wb.find("m:workbookPr", NS)
    d1904 = pr is not None and str(pr.get("date1904", "")).lower() in ("1", "true")
    rels = {x.get("Id"): x.get("Target") for x in ET.fromstring(z.read("xl/_rels/workbook.xml.rels")).findall("p:Relationship", NS)}
    sheets = {}
    for sh in wb.find("m:sheets", NS).findall("m:sheet", NS):
        target = rels.get(sh.get("{%s}id" % NS["r"]), "")
        path = target.lstrip("/") if target.startswith("/") else "xl/" + target
        if path not in names:
            continue
        rows = []
        for row in ET.fromstring(z.read(path)).iter("{%s}row" % NS["m"]):
            cells = {}
            for c in row.findall("m:c", NS):
                v, kind = c.find("m:v", NS), c.get("t")
                if kind == "inlineStr":
                    val = "".join(t.text or "" for t in c.iter("{%s}t" % NS["m"]))
                elif v is None or v.text is None:
                    continue
                elif kind == "s":
                    val = shared[int(v.text)]
                elif kind in ("str", "e"):
                    val = v.text
                elif kind == "b":
                    val = v.text == "1"
                else:
                    try:
                        val = float(v.text)
                    except ValueError:
                        val = v.text
                cells[_col(c.get("r") or "A")] = val
            idx = int(row.get("r") or len(rows) + 1) - 1
            while len(rows) < idx:
                rows.append([])
            rows.append([cells.get(i) for i in range(max(cells) + 1)] if cells else [])
        sheets[sh.get("name")] = rows
    return {"date1904": d1904, "sheets": sheets}


def first_sheet(raw):
    """rows of the first sheet of an xlsx or xls file"""
    if raw[:2] == b"PK":
        book = xlsx_book(raw)
        sheets = book["sheets"]
        name = max(sheets, key=lambda k: len(sheets[k])) if sheets else None
        return sheets.get(name) or []
    import xlrd
    wb = xlrd.open_workbook(file_contents=raw)
    sh = max(wb.sheets(), key=lambda s: s.nrows)
    return [sh.row_values(i) for i in range(sh.nrows)]
