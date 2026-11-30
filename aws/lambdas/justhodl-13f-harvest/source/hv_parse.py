"""13F holdings reports as filed on EDGAR, read into the SEC's own table layout. Pure: text in, rows out.

The SEC publishes its Form 13F data sets a quarter at a time, weeks after the quarter's filings are in. The filings
themselves are public the minute they are accepted. A filing's full submission file holds its header, its cover page
(an XML document) and its information table (another): this module reads those into the three tables the data sets
carry - SUBMISSION, COVERPAGE, INFOTABLE - with the data sets' column names, so a reader of the SEC's files reads a
harvest the same way.
"""
import html
import re
import xml.etree.ElementTree as ET

VERSION = "1.0.0"
SCHEMA = "13f-harvest.v1"
FORMS = ("13F-HR", "13F-HR/A")
SUB_COLS = ("ACCESSION_NUMBER", "FILING_DATE", "SUBMISSIONTYPE", "CIK", "PERIODOFREPORT")
COVER_COLS = ("ACCESSION_NUMBER", "REPORTCALENDARORQUARTER", "ISAMENDMENT", "AMENDMENTNO", "AMENDMENTTYPE", "FILINGMANAGER_NAME", "REPORTTYPE", "FORM13FFILENUMBER")
INFO_COLS = ("ACCESSION_NUMBER", "INFOTABLE_SK", "NAMEOFISSUER", "TITLEOFCLASS", "CUSIP", "VALUE", "SSHPRNAMT", "SSHPRNAMTTYPE", "PUTCALL", "INVESTMENTDISCRETION",
             "VOTING_AUTH_SOLE", "VOTING_AUTH_SHARED", "VOTING_AUTH_NONE")


class NotHandled(Exception):
    pass


def iso8(text):
    """'20260930' -> '2026-09-30'; anything else -> None."""
    s = str(text or "").strip()
    return "%s-%s-%s" % (s[:4], s[4:6], s[6:8]) if re.fullmatch(r"\d{8}", s) else None


def iso_us(text):
    """'09-30-2026' -> '2026-09-30'; anything else -> None."""
    m = re.fullmatch(r"(\d{2})-(\d{2})-(\d{4})", str(text or "").strip())
    return "%s-%s-%s" % (m.group(3), m.group(1), m.group(2)) if m else None


def flat(text, limit=200):
    """One line of text for a tab-separated file."""
    return re.sub(r"\s+", " ", str(text or "")).strip()[:limit]


def form_index(text, since=""):
    """[(form, cik, filed, path)] for the holdings reports in EDGAR's form index (a fixed-width list sorted by form
    type: Form Type, Company Name, CIK, Date Filed, File Name), filed on or after `since`."""
    out = []
    for line in text.splitlines():
        if not line.startswith("13F-HR"):
            continue
        m = re.match(r"^(13F-HR(?:/A)?)\s+.*?\s+(\d{1,10})\s+(\d{4}-\d{2}-\d{2})\s+(edgar/data/\d+/[0-9\-]+\.txt)\s*$", line)
        if m and m.group(3) >= since:
            out.append((m.group(1), int(m.group(2)), m.group(3), m.group(4)))
    return out


def accession_of(path):
    return path.rsplit("/", 1)[-1][:-4]


def local(tag):
    return tag.rsplit("}", 1)[-1] if isinstance(tag, str) else ""


def documents(text):
    """{type: [body]} for a submission file's documents: the cover is the document typed as the form itself, the
    holdings the one typed INFORMATION TABLE."""
    out = {}
    for m in re.finditer(r"<DOCUMENT>\s*<TYPE>([^\r\n<]+)(.*?)</DOCUMENT>", text, re.S):
        body = m.group(2)
        x = re.search(r"<XML>\s*(.*?)\s*</XML>", body, re.S)
        out.setdefault(m.group(1).strip().upper(), []).append(x.group(1) if x else body)
    return out


def header(text):
    head = text[:text.find("</SEC-HEADER>") + 1 or 6000]

    def field(name):
        m = re.search(r"^\s*%s:\s*(\S.*?)\s*$" % re.escape(name), head, re.M)
        return m.group(1) if m else None
    return {"accession": field("ACCESSION NUMBER"), "type": (field("CONFORMED SUBMISSION TYPE") or "").upper(), "period": iso8(field("CONFORMED PERIOD OF REPORT")), "filed": iso8(field("FILED AS OF DATE"))}


def cover(xml_text):
    """{period, amend ('Y'/'N'), amend_no, amend_type, name, report_type, file_no} from the cover page document."""
    out = {"period": None, "amend": "N", "amend_no": "", "amend_type": "", "name": "", "report_type": "", "file_no": ""}
    try:
        root = ET.fromstring(xml_text.encode("utf-8", "replace"))
        seen = {}
        for el in root.iter():
            k = local(el.tag)
            if k not in seen and (el.text or "").strip():
                seen[k] = el.text.strip()
            if k == "filingManager":
                for sub in el.iter():
                    if local(sub.tag) == "name" and (sub.text or "").strip():
                        seen["filingManagerName"] = sub.text.strip()
                        break
    except ET.ParseError:
        seen = {}
        for k in ("reportCalendarOrQuarter", "isAmendment", "amendmentNo", "amendmentType", "reportType", "form13FFileNumber"):
            m = re.search(r"<(?:\w+:)?%s>\s*([^<]*?)\s*</" % k, xml_text)
            if m:
                seen[k] = html.unescape(m.group(1))
        m = re.search(r"<(?:\w+:)?filingManager>.*?<(?:\w+:)?name>\s*([^<]*?)\s*</", xml_text, re.S)
        if m:
            seen["filingManagerName"] = html.unescape(m.group(1))
    out["period"] = iso_us(seen.get("reportCalendarOrQuarter"))
    out["amend"] = "Y" if str(seen.get("isAmendment") or "").strip().lower() in ("true", "y", "yes", "1") else "N"
    out["amend_no"] = flat(seen.get("amendmentNo"), 6)
    out["amend_type"] = flat(seen.get("amendmentType"), 20).upper() if out["amend"] == "Y" else ""
    out["name"] = flat(seen.get("filingManagerName"), 150)
    out["report_type"] = flat(seen.get("reportType"), 40).upper()
    out["file_no"] = flat(seen.get("form13FFileNumber"), 20)
    return out


FIELDS = {"nameOfIssuer": 0, "titleOfClass": 1, "cusip": 2, "value": 3, "sshPrnamt": 4, "sshPrnamtType": 5, "putCall": 6, "investmentDiscretion": 7, "Sole": 8, "Shared": 9, "None": 10}
BLOCK = re.compile(r"<(?:\w+:)?infoTable>(.*?)</(?:\w+:)?infoTable>", re.S)
ITEM = re.compile(r"<(?:\w+:)?(nameOfIssuer|titleOfClass|cusip|value|sshPrnamt|sshPrnamtType|putCall|investmentDiscretion|Sole|Shared|None)>\s*([^<]*?)\s*</")


def holdings(xml_text):
    """[[issuer, class, cusip, value, amount, amount type, put/call, discretion, sole, shared, none]] from an
    information table document, as filed. A table the XML reader refuses (a stray character) is read line by line."""
    rows = []
    try:
        row = None
        for _ev, el in ET.iterparse(_bytes(xml_text), events=("start", "end")):
            k = local(el.tag)
            if _ev == "start":
                if k == "infoTable":
                    row = [""] * 11
                continue
            if k == "infoTable":
                if row is not None:
                    rows.append(row)
                row = None
                el.clear()
            elif row is not None and k in FIELDS:
                row[FIELDS[k]] = (el.text or "").strip()
    except ET.ParseError:
        rows = []
        for b in BLOCK.finditer(xml_text):
            row = [""] * 11
            for k, v in ITEM.findall(b.group(1)):
                row[FIELDS[k]] = html.unescape(v)
            rows.append(row)
    return rows


def _bytes(text):
    import io
    return io.BytesIO(text.encode("utf-8", "replace"))


def parse_filing(text, form, cik, filed, path):
    """One filing -> {sub: [...], cover: [...], info: [[...]], n, period}. Raises NotHandled for a file that is not a
    holdings report this module can read (told, counted, not retried every day)."""
    if "<SEC-HEADER>" not in text[:4000] and "<SEC-DOCUMENT>" not in text[:400]:
        raise NotHandled("not a submission file")
    h = header(text)
    acc = accession_of(path)
    if h["accession"] and h["accession"] != acc:
        raise NotHandled("the file is another filing's")
    docs = documents(text)
    cov_doc = next((docs[t][0] for t in (form.upper(), "13F-HR", "13F-HR/A") if docs.get(t)), None)
    if cov_doc is None:
        raise NotHandled("no cover page")
    c = cover(cov_doc)
    period = h["period"] or c["period"]
    if not period:
        raise NotHandled("no period of report")
    info = []
    for doc in docs.get("INFORMATION TABLE") or []:
        info += holdings(doc)
    sub = [acc, h["filed"] or filed, form.upper(), str(cik), period]
    cover_row = [acc, c["period"] or period, c["amend"], c["amend_no"], c["amend_type"], c["name"], c["report_type"], c["file_no"]]
    rows = []
    for i, r in enumerate(info):
        cusip = re.sub(r"[^0-9A-Za-z]", "", r[2]).upper()                   # as filed: a reader decides what a short one is worth
        rows.append([acc, "%s-%d" % (acc, i + 1), flat(r[0], 120), flat(r[1], 60), cusip, _numtext(r[3]), _numtext(r[4]), flat(r[5], 4).upper(), flat(r[6], 5).capitalize(), flat(r[7], 8).upper(),
                     _numtext(r[8]), _numtext(r[9]), _numtext(r[10])])
    return {"sub": sub, "cover": cover_row, "info": rows, "n": len(rows), "period": period, "name": c["name"], "report_type": c["report_type"], "amend": c["amend"]}


def _numtext(v):
    s = re.sub(r"[,\s$]", "", str(v or ""))
    return s if re.fullmatch(r"-?\d+(?:\.\d+)?", s) else ""


def tsv(rows):
    return "".join("\t".join(str(x) for x in r) + "\n" for r in rows)
