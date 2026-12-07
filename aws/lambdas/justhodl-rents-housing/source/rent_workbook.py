"""rent_workbook - the Bureau of Labor Statistics' research rent workbook, read with the standard library.

The workbook (r-cpi-ntr-and-r-cpi-atr.xlsx) holds two quarterly research indexes built from the same housing survey as
the Consumer Price Index: new-tenant rent (R-CPI-NTR, from 2005q1) and all-tenant regressed rent (R-CPI-ATR, from
1999q4). One sheet each: a title row, a header row (Quarter, the index, its 4-quarter change, the lower and the upper
bound of that change's confidence interval), one row a quarter ("2005q1"), dashes where there is no figure, then a
note. An .xlsx is a zip of XML: nothing beyond zipfile and ElementTree is needed.

A shape this file does not expect raises Shape: the engine then keeps the figures it holds and says so.
"""
import io
import math
import re
import xml.etree.ElementTree as ET
import zipfile

MAIN = "http://schemas.openxmlformats.org/spreadsheetml/2006/main"
REL = "http://schemas.openxmlformats.org/officeDocument/2006/relationships"
SHEETS = {"new_tenant": "R-CPI-NTR", "all_tenant": "R-CPI-ATR"}
MOST_BYTES = 12 * 1024 * 1024          # of XML inside the zip: the real workbook unpacks to well under one
FEWEST = 40                            # quarters with a figure
QUARTER = re.compile(r"^\s*((?:19|20)\d\d)\s*[qQ]\s*([1-4])\s*$")


class Shape(ValueError):
    """The workbook is not laid out as this reader expects."""


def sheets(raw):
    """{sheet name: [[cell text, ...], ...]} of an .xlsx given as bytes."""
    try:
        z = zipfile.ZipFile(io.BytesIO(raw))
    except zipfile.BadZipFile as exc:
        raise Shape("not a workbook: %s" % exc) from None
    if sum(i.file_size for i in z.infolist()) > MOST_BYTES:
        raise Shape("the workbook unpacks to more than expected")
    names = set(z.namelist())
    if "xl/workbook.xml" not in names or "xl/_rels/workbook.xml.rels" not in names:
        raise Shape("the workbook has no sheet list")
    shared = []
    if "xl/sharedStrings.xml" in names:
        for si in ET.fromstring(z.read("xl/sharedStrings.xml")).findall("{%s}si" % MAIN):
            shared.append("".join(t.text or "" for t in si.iter("{%s}t" % MAIN)))
    target = {r.get("Id"): r.get("Target") for r in ET.fromstring(z.read("xl/_rels/workbook.xml.rels"))}
    listed = ET.fromstring(z.read("xl/workbook.xml")).find("{%s}sheets" % MAIN)
    out = {}
    for sheet in (listed if listed is not None else []):
        path = str(target.get(sheet.get("{%s}id" % REL)) or "").lstrip("/")
        path = path if path.startswith("xl/") else "xl/" + path
        if path not in names:
            raise Shape("sheet '%s' is listed and not in the workbook" % sheet.get("name"))
        rows = []
        for row in ET.fromstring(z.read(path)).iter("{%s}row" % MAIN):
            cells = {}
            for c in row.findall("{%s}c" % MAIN):
                letters = re.match(r"[A-Z]+", c.get("r") or "A")
                col = 0
                for ch in (letters.group(0) if letters else "A"):
                    col = col * 26 + ord(ch) - 64
                v = c.find("{%s}v" % MAIN)
                if c.get("t") == "s" and v is not None:
                    try:
                        text = shared[int(v.text)]
                    except (ValueError, IndexError):
                        raise Shape("a cell names a text the workbook does not hold") from None
                elif c.get("t") == "inlineStr":
                    text = "".join(t.text or "" for t in c.iter("{%s}t" % MAIN))
                else:
                    text = v.text if v is not None and v.text is not None else ""
                cells[col] = text
            if cells:
                rows.append([cells.get(i, "") for i in range(1, max(cells) + 1)])
        out[sheet.get("name")] = rows
    return out


def number(text):
    """A cell as a number; None for a dash or an empty cell."""
    text = str(text).strip()
    if text in ("", "-", "–", "—"):
        return None
    try:
        value = float(text)
    except ValueError:
        raise Shape("'%s' is neither a number nor a dash" % text[:24]) from None
    if value != value or abs(value) > 1e7:
        raise Shape("a figure out of any range")
    return value


def series(rows, code):
    """One sheet's quarters, oldest first, only quarters with an index: [{quarter, index, yoy_pct (plain percent, from
    the index), change_published (the bureau's own, a log change), low, high (the bounds of the bureau's change)}]."""
    at = next((i for i, row in enumerate(rows[:8]) if row and str(row[0]).strip() == "Quarter"), None)
    if at is None:
        raise Shape("%s: no header row" % code)
    header = [str(c).strip() for c in rows[at]] + [""] * 5
    wanted = (code, code + " 4-quarter change", "lower confidence interval", "upper confidence interval")
    if header[1] != wanted[0] or header[2] != wanted[1] or wanted[2] not in header[3] or wanted[3] not in header[4] or code not in header[3] or code not in header[4]:
        raise Shape("%s: the header reads %s" % (code, header[:5]))
    out, last = [], None
    for row in rows[at + 1:]:
        m = QUARTER.match(str(row[0]) if row else "")
        if not m:
            break                                   # the note under the table
        year, q = int(m.group(1)), int(m.group(2))
        if last is not None and (year, q) != (last[0] + (last[1] == 4), last[1] % 4 + 1):
            raise Shape("%s: %dq%d does not follow %dq%d" % (code, year, q, last[0], last[1]))
        last = (year, q)
        cells = list(row) + [""] * 5
        index, change, low, high = (number(c) for c in cells[1:5])
        if index is None:
            if out:
                raise Shape("%s: a gap at %dq%d" % (code, year, q))
            continue
        if index <= 0 or (low is not None and high is not None and low > high):
            raise Shape("%s: %dq%d is not an index with its bounds" % (code, year, q))
        out.append({"quarter": "%dQ%d" % (year, q), "index": round(index, 3), "yoy_pct": change, "low": low, "high": high})
    if len(out) < FEWEST:
        raise Shape("%s: only %d quarters" % (code, len(out)))
    # The bureau prints the 4-quarter change as a LOG change (100 x ln of the ratio), to one decimal: 12.4 at the 2022
    # peak where the plain percent change of the same index is 13.2. Each printed change must be its own index's - a
    # mixed-up column fails here - and the plain percent change is added beside it, to stand next to the price index's.
    for i, row in enumerate(out):
        row["change_published"] = row.pop("yoy_pct")
        row["yoy_pct"] = None
        if i >= 4:
            ratio = row["index"] / out[i - 4]["index"]
            if row["change_published"] is not None and abs(math.log(ratio) * 100 - row["change_published"]) > 0.2:
                raise Shape("%s: %s's change is not its index's" % (code, row["quarter"]))
            row["yoy_pct"] = round((ratio - 1) * 100, 2)
    return out


def parse(raw):
    """{"new_tenant": [...], "all_tenant": [...]} from the workbook's bytes (or from sheets() output)."""
    book = raw if isinstance(raw, dict) else sheets(raw)
    out = {}
    for key, name in SHEETS.items():
        if name not in book:
            raise Shape("no sheet '%s' (sheets: %s)" % (name, sorted(book)[:6]))
        out[key] = series(book[name], name)
    return out
