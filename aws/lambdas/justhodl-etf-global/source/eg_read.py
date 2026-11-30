"""Reading ETF Global's files as AWS Data Exchange hands them over. Pure: bytes in, rows out.

ETF Global publishes three products for US-listed funds - daily fund flows (shares outstanding, NAV, net flow), the
constituents of every fund, and the funds' profiles ("industry" data) - as delimited files, a file a day or a file a
year. The constituents carry identifiers of securities (CUSIP, ISIN, SEDOL, FIGI): nothing here hands one on. A
column whose NAME says identifier is left out of every row this module returns, and so is any VALUE shaped like one.
"""
import csv
import gzip
import io
import re
import zipfile
import zlib

VERSION = "0.1.0"
SECRET_COL = re.compile(r"cusip|isin|sedol|figi|\blei\b|identifier|^id$|_id$", re.I)
ID_SHAPED = re.compile(r"^(?=[A-Z0-9]*\d)[A-Z0-9]{9}$|^[A-Z]{2}[A-Z0-9]{9}\d$|^BBG[A-Z0-9]{9}$")
DATE = re.compile(r"^(\d{4}-\d\d-\d\d|\d{1,2}/\d{1,2}/\d{4}|\d{8})$")


def id_shaped(value):
    """A CUSIP (nine characters with a digit), an ISIN or a FIGI - not a ticker, a date or a number."""
    v = str(value or "").strip().upper()
    if not v or v.isdigit() and len(v) != 9:
        return False
    return bool(ID_SHAPED.match(v))


def as_text(raw, limit=600000):
    """The start of a file as text, whatever it is wrapped in (gzip, zip, nothing). A cut stream gives what it holds."""
    if raw[:2] == b"\x1f\x8b":
        try:
            return gzip.GzipFile(fileobj=io.BytesIO(raw)).read(limit).decode("utf-8", "replace")
        except Exception:                            # noqa: BLE001 - a gzip stream cut by a byte range
            try:
                return zlib.decompressobj(31).decompress(raw, limit).decode("utf-8", "replace")
            except Exception:                        # noqa: BLE001
                return ""
    if raw[:2] == b"PK":
        try:
            zf = zipfile.ZipFile(io.BytesIO(raw))
            return zf.read(zf.namelist()[0])[:limit].decode("utf-8", "replace")
        except Exception:                            # noqa: BLE001 - a zip cut by a byte range has no directory
            return ""
    return raw[:limit].decode("utf-8", "replace")


def delimiter(line):
    counts = {d: line.count(d) for d in (",", "|", "\t", ";")}
    return max(counts, key=lambda d: (counts[d], d == ","))


def rows_of(text, drop_first=False, limit=5000):
    """The lines of a part of a file as rows. `drop_first`: the part starts mid-line (the end of a file)."""
    lines = [ln for ln in text.splitlines() if ln.strip()]
    if drop_first:
        lines = lines[1:]
    if not lines:
        return [], ","
    d = delimiter(lines[0])
    return list(csv.reader(lines[:limit], delimiter=d)), d


def is_names(row):
    """Is this line the column names (words) and not a line of data (dates, numbers, tickers)?"""
    if not row:
        return False
    wordy = sum(1 for c in row if re.search(r"[A-Za-z_ ]{3,}", str(c)) and not DATE.match(str(c).strip()) and not re.fullmatch(r"-?[\d.,]+", str(c).strip()))
    return wordy >= 0.7 * len(row) and not any(DATE.match(str(c).strip()) for c in row)


def safe_row(cols, row):
    """{column: value} of a row without any identifier: not a column named as one, not a value shaped like one."""
    out = {}
    for i, v in enumerate(row):
        name = str(cols[i]) if cols and i < len(cols) else "col%d" % (i + 1)
        if SECRET_COL.search(name) or id_shaped(v):
            continue
        out[name[:32]] = str(v)[:32]
    return out


def dates_in(rows, first_cols=8):
    """{date: lines} among the first columns of some rows: which days a part of a file holds."""
    out = {}
    for row in rows:
        for v in row[:first_cols]:
            v = str(v).strip()
            if DATE.match(v):
                out[v] = out.get(v, 0) + 1
                break
    return out
