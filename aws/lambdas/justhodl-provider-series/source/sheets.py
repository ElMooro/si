"""sheets - time series inside spreadsheets (xlsx read here in pure Python, old .xls through the bundled xlrd).

Three table shapes are recognised on every sheet, wherever they sit:
  * dates down a column, a column per series (a group header row above the names is carried along)
  * dates down a column with text key columns beside them (long tables: date, group, category, value...)
  * dates across a header row, a row per series
Dates may be written out (2026-06-30, 30-09-2019, 03:Q1, Q4_2003, 2020 (June)) or stored as numbers
(YYYYMM, YYYYMMDD, years, Excel day counts).  Sheets with no time dimension are left out.
"""
import io
import re
import zipfile
import xml.etree.ElementTree as ET
from datetime import date, timedelta

import ps_core as P
import walk as W

NS = {"m": "http://schemas.openxmlformats.org/spreadsheetml/2006/main",
      "r": "http://schemas.openxmlformats.org/officeDocument/2006/relationships",
      "p": "http://schemas.openxmlformats.org/package/2006/relationships"}
SKIP_SHEETS = re.compile(r"^(disclaimer|license|licence|notes?|cover ?sheet|readme|read me|info|table of contents|contents|main_menu|readme.*|chart\d*)$", re.I)
MIN_RUN = 4


def _col(ref):
    n = 0
    for ch in ref:
        if ch.isalpha():
            n = n * 26 + (ord(ch.upper()) - 64)
    return n - 1


def xlsx_book(raw, only=None):
    """{"date1904": bool, "sheets": {name: rows}}; only = a test on the sheet name to read fewer sheets."""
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
        if only and not only(sh.get("name")):
            continue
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
                    val = None if kind == "e" else v.text
                elif kind == "b":
                    val = None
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


def xls_book(raw, only=None):
    import xlrd
    wb = xlrd.open_workbook(file_contents=raw, on_demand=True)
    sheets = {}
    for name in wb.sheet_names():
        if only and not only(name):
            continue
        sh = wb.sheet_by_name(name)
        rows = []
        for i in range(sh.nrows):
            row = []
            for j in range(sh.ncols):
                c = sh.cell(i, j)
                if c.ctype == 3:
                    try:
                        y, m, d = xlrd.xldate_as_tuple(c.value, wb.datemode)[:3]
                        row.append("%04d-%02d-%02d" % (y, m, d) if y else None)
                    except Exception:  # noqa: BLE001
                        row.append(None)
                elif c.ctype in (0, 4, 5, 6):
                    row.append(None)
                else:
                    row.append(c.value)
            rows.append(row)
        sheets[name] = rows
    return {"date1904": bool(wb.datemode), "sheets": sheets}


def book(raw, only=None):
    if raw[:2] == b"PK":
        return xlsx_book(raw, only)
    if raw[:4] == b"\xd0\xcf\x11\xe0":
        return xls_book(raw, only)
    return {"date1904": False, "sheets": {}}


# ------------------------------------------------------------------------------------------------------ dates
MONTH_WORDS = {m: i + 1 for i, m in enumerate(("january", "february", "march", "april", "may", "june", "july", "august",
                                                "september", "october", "november", "december"))}


def text_date(s):
    s = str(s).strip()
    if not s or len(s) > 32:
        return None
    m = re.fullmatch(r"(\d{2}):Q([1-4])", s)                                   # 03:Q1 (NY Fed household debt report)
    if m:
        y = int(m.group(1))
        return "%04d-%02d-01" % (2000 + y if y < 60 else 1900 + y, (int(m.group(2)) - 1) * 3 + 1)
    m = re.fullmatch(r"Q([1-4])[_\s-]?(\d{4})", s, re.I) or re.fullmatch(r"(\d{4})[_\s-]?Q([1-4])", s, re.I)
    if m:
        a, b = m.groups()
        y, q = (b, a) if len(a) == 1 else (a, b)
        return "%s-%02d-01" % (y, (int(q) - 1) * 3 + 1)
    m = re.fullmatch(r"(\d{4})\s*\(([A-Za-z]+)\)", s)                           # 2020 (June)
    if m and m.group(2).lower() in MONTH_WORDS:
        return "%s-%02d-01" % (m.group(1), MONTH_WORDS[m.group(2).lower()])
    m = re.fullmatch(r"(\d{1,2})[-.](\d{1,2})[-.](\d{4})", s)                    # 30-09-2019 (day first)
    if m:
        d = "%s-%02d-%02d" % (m.group(3), int(m.group(2)), int(m.group(1)))
        return d if W.valid(d) else None
    m = re.fullmatch(r"(\d{4})\.0", s)
    if m:
        s = m.group(1)
    return W.as_date(s, True)


def num_date(v, date1904=False, years=False, serial=False):
    if isinstance(v, bool) or not isinstance(v, (int, float)) or not float(v).is_integer():
        return None
    n = int(v)
    if 19000101 <= n <= 21001231:
        d = "%04d-%02d-%02d" % (n // 10000, n // 100 % 100, n % 100)
        return d if W.valid(d) else None
    if 190001 <= n <= 210012 and 1 <= n % 100 <= 12:
        return "%04d-%02d-01" % (n // 100, n % 100)
    if years and 1900 <= n <= 2100:
        return "%04d-01-01" % n
    if serial and 10000 <= n <= 80000:
        return ((date(1904, 1, 1) if date1904 else date(1899, 12, 30)) + timedelta(days=n)).isoformat()
    return None


def cell_date(v, date1904=False, years=False, serial=False):
    if isinstance(v, str):
        return text_date(v)
    return num_date(v, date1904, years, serial)


def _txt(v):
    if v is None:
        return ""
    if isinstance(v, float):
        return str(int(v)) if v.is_integer() else str(v)
    return re.sub(r"\s+", " ", str(v)).strip()


def _is_text(v):
    return isinstance(v, str) and v.strip() and P.num(v) is None


def _increasing(ds):
    if len(ds) < 2:
        return True
    ups = sum(1 for a, b in zip(ds, ds[1:]) if b >= a)
    return ups >= 0.8 * (len(ds) - 1)


def _steady(ds):
    """Dates stored as plain numbers must move forward in small steps (a column of balances does not)."""
    try:
        dd = [date(int(d[:4]), int(d[5:7]), int(d[8:10])) for d in ds]
    except ValueError:
        return False
    gaps = [(b - a).days for a, b in zip(dd, dd[1:])]
    pos = sorted(g for g in gaps if g > 0)
    if not pos:
        return False
    fwd = sum(1 for g in gaps if g >= 0)                                         # long tables repeat a date row after row
    return fwd >= 0.9 * len(gaps) and pos[len(pos) // 2] <= 400


# ------------------------------------------------------------------------------------------------- collecting
class Acc:
    """Series gathered from many sheets and files; the same path from two files is merged (later file wins a date)."""
    def __init__(self, limit=W.MAX_SERIES):
        self.items = {}
        self.units = {}
        self.unit = None                                                         # the unit line of the sheet being read
        self.limit = limit

    def add(self, path, obs):
        o = [p for p in P.clean_obs(obs) if W.valid(p[0])]
        if not o:
            return
        key = W.make_local(path)
        if key in self.items and self.items[key][0] != tuple(path):
            import hashlib                                                       # "<4%" and ">4%" read alike once symbols go
            key = key[:100] + "~" + hashlib.sha1("|".join(map(str, path)).encode()).hexdigest()[:6]
        if key in self.items:
            merged = dict(self.items[key][1])
            merged.update(dict(o))
            self.items[key] = (self.items[key][0], [[d, merged[d]] for d in sorted(merged)])
        elif len(self.items) < self.limit:
            self.items[key] = (tuple(path), o)
            if self.unit:
                self.units[key] = self.unit

    def done(self, min_obs=3):
        self.items = {k: v for k, v in self.items.items() if len(v[1]) >= min_obs}
        return self


def _runs(rows, j, d1904):
    """Row runs where column j holds dates (blank rows inside a run allowed): [(start, end, {row: date})]."""
    found = {}
    for i, r in enumerate(rows):
        if j < len(r) and r[j] is not None:
            d = cell_date(r[j], d1904, years=True, serial=True)
            if d:
                found[i] = d
    runs, cur, last = [], {}, None
    for i in sorted(found):
        if last is not None and i - last > 3:
            runs.append(cur)
            cur = {}
        cur[i] = found[i]
        last = i
    if cur:
        runs.append(cur)
    out = []
    for run in runs:
        nums = [i for i in run if isinstance(rows[i][j], (int, float))]
        if len(nums) * 2 > len(run):                                             # a numbers column: a text heading on top is not a date
            run = {i: run[i] for i in nums}
        else:
            run = {i: d for i, d in run.items() if i not in nums}
        idx = sorted(run)
        ds = [run[i] for i in idx]
        if len(run) < MIN_RUN:
            continue
        kinds = [type(rows[i][j]) for i in idx]
        if all(k is float for k in kinds):
            if not _steady(ds):
                continue                                                         # numbers that only look like dates (balances, counts)
            above = next((rows[i][j] for i in range(idx[0] - 1, max(-1, idx[0] - 4), -1) if j < len(rows[i]) and rows[i][j] not in (None, "")), None)
            if above is not None and cell_date(above, d1904, years=True):
                continue                                                         # a value column under a year heading
        out.append((idx[0], idx[-1], run))
    return out


def _header(rows, start, j, width):
    """The names row above a run and the group row above it (carried across)."""
    hi = None
    for i in range(start - 1, max(-1, start - 6), -1):
        r = rows[i]
        if sum(1 for c in r[j + 1:width] if _is_text(c)) >= 1 and not any(cell_date(c) for c in r[j + 1:width] if isinstance(c, str)):
            hi = i
            break
    if hi is None:
        return None, [], []
    names = [_txt(c) for c in rows[hi]]
    groups = []
    if hi >= 1:
        g, cur = rows[hi - 1], ""
        for k in range(len(names)):
            if k < len(g) and _is_text(g[k]) and k > j:
                cur = _txt(g[k])
            groups.append(cur if k > j else "")
        if sum(1 for x in groups if x) <= 1 and len([c for c in g if _is_text(c)]) == 1 and _is_text(g[0] if g else None):
            groups = []                                                          # a lone title line, not a group row
    return hi, names, groups


def down_tables(rows, path, acc, d1904):
    width = max((len(r) for r in rows), default=0)
    date_cols = []
    for j in range(width):
        for run in _runs(rows, j, d1904):
            date_cols.append((j, run))
    taken = 0
    for n, (j, (start, end, run)) in enumerate(date_cols):
        # value columns: right of the date column up to the next date column whose run overlaps these rows
        stop = width
        for j2, (s2, e2, _) in date_cols:
            if j2 > j and not (e2 < start or s2 > end):
                stop = min(stop, j2)
                break
        if any(j2 < j < stop and not (e2 < start or s2 > end) and j2 != j for j2, (s2, e2, _) in date_cols if j2 < j):
            # a date column inside another table's value columns (a repeated year column): its own table still counts
            pass
        hi, names, groups = _header(rows, start, j, stop)
        idx = sorted(run)
        key_cols, val_cols = [], []
        for k in range(j + 1, stop):
            cells = [rows[i][k] for i in idx if k < len(rows[i]) and rows[i][k] not in (None, "")]
            if not cells:
                continue
            hdr = names[k].lower() if hi is not None and k < len(names) else ""
            if hdr.endswith(("_id", " id")) or hdr in ("id", "observations", "obs", "n"):
                continue                                                         # row ids and sample counts are not series
            if sum(1 for c in cells if _is_text(c)) > 0.7 * len(cells):
                key_cols.append(k)
            elif sum(1 for c in cells if P.num(c) is not None) >= 3:
                val_cols.append(k)
        if not val_cols:
            continue
        for k in val_cols:
            nm = names[k] if hi is not None and k < len(names) and names[k] else "column %d" % (k + 1)
            grp = groups[k] if groups and k < len(groups) else ""
            if key_cols:
                series = {}
                for i in idx:
                    r = rows[i]
                    keys = tuple(_txt(r[c]) if c < len(r) else "" for c in key_cols)
                    series.setdefault(keys, []).append([run[i], r[k] if k < len(r) else None])
                for keys, obs in series.items():
                    acc.add(path + tuple(x for x in keys if x) + ((grp,) if grp else ()) + (nm,), obs)
            else:
                acc.add(path + ((grp,) if grp else ()) + (nm,), [[run[i], rows[i][k] if k < len(rows[i]) else None] for i in idx])
        taken += 1
    return taken


def across_tables(rows, path, acc, d1904):
    taken = 0
    used_until = -1
    for hi, r in enumerate(rows):
        if hi <= used_until:
            continue
        dcols = [(k, cell_date(c, d1904, years=True)) for k, c in enumerate(r)]
        dcols = [(k, d) for k, d in dcols if d and k > 0]
        if len(dcols) < MIN_RUN:
            continue
        ds = [d for _, d in dcols]
        if not _increasing(ds) and not _increasing(ds[::-1]):
            continue
        first = dcols[0][0]
        blank = 0
        i = hi + 1
        while i < len(rows) and blank <= 1:
            row = rows[i]
            label = " ".join(_txt(c) for c in row[:first] if _is_text(c))
            vals = [[d, row[k] if k < len(row) else None] for k, d in dcols]
            if not label or sum(1 for _, v in vals if P.num(v) is not None) < 3:
                blank = blank + 1 if not any(c not in (None, "") for c in row) or not label else blank
                if label and sum(1 for _, v in vals if P.num(v) is not None) == 0:
                    blank = 0                                                     # a sub-heading row
                i += 1
                continue
            blank = 0
            acc.add(path + (label,), vals)
            i += 1
        used_until = i
        taken += 1
    return taken


def title_of(rows):
    """The sheet's own title line (first text cell in the first rows that is not a source line)."""
    for r in rows[:4]:
        if sum(1 for c in r if _is_text(c)) >= 3:
            break                                                                # reached the names row
        for c in r[:4]:
            if _is_text(c) and not re.match(r"^(source|©|note|citation|link|new york fed|federal reserve bank|https?:)", c.strip(), re.I) and len(c) < 120:
                return _txt(c)
    return ""


UNIT_LINE = re.compile(r"^\(?\s*(trillions?|billions?|millions?|thousands?|percent|per ?cent|%|number|index|dollars|\$)\b.{0,60}$", re.I)


def unit_of(rows):
    """A short unit line near the top of a sheet (Trillions of $, Percent of balance, Millions)."""
    for r in rows[:5]:
        for c in r[:3]:
            if _is_text(c) and UNIT_LINE.match(c.strip()):
                return _txt(c).strip("() ")
    return None


def book_series(bk, path, acc, sheet_ok=None, use_title=False):
    for name, rows in bk["sheets"].items():
        if SKIP_SHEETS.match(name.strip()) or (sheet_ok and not sheet_ok(name)):
            continue
        acc.unit = unit_of(rows)
        p = path + (name.strip(),)
        if use_title:
            t = title_of(rows)
            if t and t.lower() != name.strip().lower():
                p = path + (name.strip(), t)
        if not down_tables(rows, p, acc, bk["date1904"]):
            across_tables(rows, p, acc, bk["date1904"])
    acc.unit = None
    return acc


def acc_series(acc, cat_of, name_of=None):
    """Acc -> adapter rows; cat_of(parts) -> (cat, cat_name); names are the path after the file label."""
    out, used = [], set()
    for key, (parts, obs) in acc.items.items():
        sid = key if key not in used else key + "-" + str(len(used))
        used.add(sid)
        cat, cname = cat_of(parts)
        name = name_of(parts) if name_of else " · ".join(W.pretty(x) if x.islower() else x for x in parts[1:][-4:])
        out.append({"id": sid, "name": name[:200], "unit": acc.units.get(key), "freq": W.freq_of(obs), "cat": cat[:60], "cat_name": cname[:120], "obs": obs})
    return out
