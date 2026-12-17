"""The followed hedge funds' filings out of one SEC Form 13F data set (a zip), and the filing that stands per quarter.

Reads a zip object it is given (no network, no bucket). SUBMISSION names each filing, COVERPAGE says whether an
amendment restates or adds, INFOTABLE holds the positions. Only the followed funds' rows are kept, so a window of seven
million rows becomes a few hundred thousand.

What stands for a fund's quarter, in filing order: an original report replaces what stood; an amendment marked "new
holdings" adds its lines, unless it brings back half or more of the lines that stand (then it is the list again and
restates); any other amendment restates. Long positions only: shares (SH) with no put or call. Values are in thousands
for reports filed before 2023 and in dollars after; the board only uses a fund's values against its own book (weights)
and the share counts, so the unit never mixes.
"""
import csv
import io
import re

MONTHS = {m: i + 1 for i, m in enumerate("JAN FEB MAR APR MAY JUN JUL AUG SEP OCT NOV DEC".split())}
AGAIN = 0.5


class NotHandled(Exception):
    pass


def d_iso(text):
    s = str(text or "").strip().upper()
    m = re.fullmatch(r"(\d{1,2})-([A-Z]{3})-(\d{4})", s)
    if m and m.group(2) in MONTHS:
        return "%s-%02d-%02d" % (m.group(3), MONTHS[m.group(2)], int(m.group(1)))
    m = re.fullmatch(r"(\d{4})-(\d{2})-(\d{2})", s[:10])
    return s[:10] if m else None


def is_quarter_end(iso):
    return bool(iso) and iso[5:] in ("03-31", "06-30", "09-30", "12-31")


def quarter_before(iso):
    y, m = int(iso[:4]), int(iso[5:7]) - 3
    if m <= 0:
        y, m = y - 1, m + 12
    return "%04d-%02d-%02d" % (y, m, 31 if m in (3, 12) else 30)


def _member(zf, stem):
    for info in zf.infolist():
        base = info.filename.replace("\\", "/").split("/")[-1].upper()
        if base.startswith(stem) and base.endswith(".TSV"):
            return info
    raise NotHandled("no %s table" % stem)


def _reader(zf, stem):
    fh = io.TextIOWrapper(zf.open(_member(zf, stem)), encoding="utf-8", errors="replace", newline="")
    rd = csv.reader(fh, delimiter="\t", quoting=csv.QUOTE_NONE)
    head = [h.strip().upper() for h in next(rd)]
    return head, rd


def _col(head, name):
    try:
        return head.index(name)
    except ValueError:
        raise NotHandled("column %s missing" % name)


def read_window(zf, ciks):
    """{acc: {cik, filed, type, period, amend, name, lines: {cusip: [shares, value, issuer]}}} for the followed funds'
    holdings reports in this zip (13F-HR and 13F-HR/A with a quarter-end period)."""
    ciks = {int(c) for c in ciks}
    head, rd = _reader(zf, "SUBMISSION")
    ia, ic, ifd, it, ip = (_col(head, n) for n in ("ACCESSION_NUMBER", "CIK", "FILING_DATE", "SUBMISSIONTYPE", "PERIODOFREPORT"))
    out = {}
    for r in rd:
        if len(r) <= max(ia, ic, ifd, it, ip):
            continue
        try:
            cik = int(r[ic] or 0)
        except ValueError:
            continue
        typ = r[it].strip().upper()
        period = d_iso(r[ip])
        if cik in ciks and typ in ("13F-HR", "13F-HR/A") and is_quarter_end(period):
            out[r[ia].strip()] = {"cik": cik, "filed": d_iso(r[ifd]) or "", "type": typ, "period": period, "amend": "", "name": "", "lines": {}}
    if not out:
        return out
    head, rd = _reader(zf, "COVERPAGE")
    ia = _col(head, "ACCESSION_NUMBER")
    iname = head.index("FILINGMANAGER_NAME") if "FILINGMANAGER_NAME" in head else None
    iamt = head.index("AMENDMENTTYPE") if "AMENDMENTTYPE" in head else None
    for r in rd:
        f = out.get(r[ia].strip()) if len(r) > ia else None
        if f is None:
            continue
        if iname is not None and len(r) > iname:
            f["name"] = r[iname].strip()[:80]
        if iamt is not None and len(r) > iamt:
            f["amend"] = r[iamt].strip().upper()
    head, rd = _reader(zf, "INFOTABLE")
    ia, icu, iv, ish, ik, ipc, iiss = (_col(head, n) for n in ("ACCESSION_NUMBER", "CUSIP", "VALUE", "SSHPRNAMT", "SSHPRNAMTTYPE", "PUTCALL", "NAMEOFISSUER"))
    top = max(ia, icu, iv, ish, ik, ipc, iiss)
    for r in rd:
        if len(r) <= top:
            continue
        f = out.get(r[ia].strip())
        if f is None or r[ipc].strip() or r[ik].strip().upper() != "SH":
            continue
        cusip = r[icu].strip().upper()
        if not re.fullmatch(r"[0-9A-Z]{9}", cusip):
            continue
        try:
            sh, val = float(r[ish] or 0), float(r[iv] or 0)
        except ValueError:
            continue
        if sh <= 0:
            continue
        line = f["lines"].get(cusip)
        if line:
            line[0] += sh
            line[1] += val
        else:
            f["lines"][cusip] = [sh, val, r[iiss].strip()[:60]]
    return out


def merge(bank, filings):
    """Add a window's filings to a period's bank {acc: filing}; a filing already there (same accession) is kept."""
    added = 0
    for acc, f in filings.items():
        if acc not in bank:
            bank[acc] = f
            added += 1
    return added


def standing(filings):
    """{acc: filing} of one period -> {cik: {"name", "filed", "lines": {cusip: [sh, val, issuer]}}}: what stands."""
    by = {}
    for acc, f in sorted(filings.items(), key=lambda kv: (kv[1]["filed"], kv[0])):
        if not f.get("lines"):
            continue
        by.setdefault(f["cik"], []).append(f)
    out = {}
    for cik, lst in by.items():
        lines, name, filed = {}, "", ""
        for f in lst:
            adds = f["type"] != "13F-HR" and f.get("amend", "").startswith("NEW")
            if adds and lines:
                both = sum(1 for c in f["lines"] if c in lines)
                adds = both < AGAIN * len(lines)
            if adds:
                for c, (sh, val, iss) in f["lines"].items():
                    if c in lines:
                        lines[c] = [lines[c][0] + sh, lines[c][1] + val, lines[c][2]]
                    else:
                        lines[c] = [sh, val, iss]
            else:
                lines = {c: list(v) for c, v in f["lines"].items()}
            name = f.get("name") or name
            filed = f["filed"]
        out[cik] = {"name": name, "filed": filed, "lines": lines}
    return out


def window_period(filings):
    """The quarter most of a window's filings report (None when it has none)."""
    count = {}
    for f in filings.values():
        count[f["period"]] = count.get(f["period"], 0) + 1
    return max(count, key=count.get) if count else None
