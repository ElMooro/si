"""Schedule 13D / 13G as filed since 2025 (a structured document, primary_doc.xml) -> one row a filing. Pure - no I/O.

A row carries who filed, on which company, how many shares and what percent of the class, the date of the event, and
for a 13D what the filer says it intends and where the money came from. It carries the issuer's SEC number (CIK) and
name, never a CUSIP: the document's CUSIP is not read.
"""
import html
import re

SCHEMA = "stakes-harvest.v1"
VERSION = "1.0.0"
FORMS = ("SCHEDULE 13D", "SCHEDULE 13D/A", "SCHEDULE 13G", "SCHEDULE 13G/A")
COLS = ["accession", "form", "filed", "issuer_cik", "issuer", "class", "event", "amendment", "filer", "filer_cik", "filer_type", "persons", "shares", "pct", "group",
        "below_5", "funds", "purpose", "names"]


class NotHandled(Exception):
    pass


def form_index(text, since=""):
    """{accession: (form, cik in the path, filed, path)} for the stake filings in EDGAR's form index (a fixed-width list:
    Form Type, Company Name, CIK, Date Filed, File Name), filed on or after `since`. A filing stands in the index
    once under the company and once under each filer: it is taken once."""
    out = {}
    for line in text.splitlines():
        if not line.startswith("SCHEDULE 13"):
            continue
        m = re.match(r"^(SCHEDULE 13[DG](?:/A)?)\s{2,}.*?\s+(\d{1,10})\s+(\d{4}-\d{2}-\d{2})\s+(edgar/data/\d+/([0-9\-]+)\.txt)\s*$", line)
        if m and m.group(3) >= since and m.group(5) not in out:
            out[m.group(5)] = (m.group(1), int(m.group(2)), m.group(3), m.group(4))
    return out


def document_path(path):
    """edgar/data/<cik>/<accession>.txt -> edgar/data/<cik>/<accession without dashes>/primary_doc.xml"""
    m = re.match(r"^(edgar/data/\d+)/([0-9\-]+)\.txt$", path)
    if not m:
        raise NotHandled("index path")
    return "%s/%s/primary_doc.xml" % (m.group(1), m.group(2).replace("-", ""))


def flat(text, limit=None):
    t = re.sub(r"\s+", " ", html.unescape(re.sub(r"<[^>]+>", " ", str(text or "")))).strip()
    return t[:limit] if limit else t


def no_ids(text):
    """A text without identifier-shaped words (a filer may type the CUSIP into a comment)."""
    return " ".join(w for w in str(text or "").split()
                    if not (re.fullmatch(r"[A-Z0-9]{9}", w.strip(".,;:()")) and re.search(r"\d", w) and re.search(r"[A-Z]", w))
                    and not re.fullmatch(r"[A-Z]{2}[A-Z0-9]{9}\d", w.strip(".,;:()")))


def tag(xml, name, limit=None):
    m = re.search(r"<(?:\w+:)?%s(?:\s[^>]*)?>(.*?)</(?:\w+:)?%s>" % (name, name), xml, re.S)
    return flat(m.group(1), limit) if m else None


def tags(xml, name):
    return [flat(v) for v in re.findall(r"<(?:\w+:)?%s(?:\s[^>]*)?>(.*?)</(?:\w+:)?%s>" % (name, name), xml, re.S)]


def blocks(xml, name):
    return re.findall(r"<(?:\w+:)?%s(?:\s[^>]*)?>(.*?)</(?:\w+:)?%s>" % (name, name), xml, re.S)


def number(text):
    try:
        v = float(re.sub(r"[,%\s]", "", str(text)))
    except (TypeError, ValueError):
        return None
    return v if v == v and abs(v) != float("inf") else None


def iso_us(text):
    m = re.match(r"^\s*(\d{1,2})/(\d{1,2})/(\d{4})", str(text or ""))
    if m:
        return "%s-%02d-%02d" % (m.group(3), int(m.group(1)), int(m.group(2)))
    m = re.match(r"^\s*(\d{4})-(\d{2})-(\d{2})", str(text or ""))
    return m.group(0).strip() if m else None


def parse(xml, accession, form, filed):
    """One filing's document -> a row (dict by COLS). NotHandled when the document is not a structured schedule."""
    if "<" not in xml[:400] or "issuerInfo" not in xml:
        raise NotHandled("not a structured schedule")
    is_d = "13D" in form
    issuer = (blocks(xml, "issuerInfo") or [""])[0]
    issuer_cik = number(tag(issuer, "issuerCIK") or tag(issuer, "issuerCik"))
    persons = []
    for b in blocks(xml, "reportingPersonInfo" if is_d else "coverPageHeaderReportingPersonDetails"):
        name = tag(b, "reportingPersonName", 90)
        if not name:
            continue
        shares = number(tag(b, "aggregateAmountOwned") if is_d else tag(b, "reportingPersonBeneficiallyOwnedAggregateNumberOfShares"))
        pct = number(tag(b, "percentOfClass") if is_d else tag(b, "classPercent"))
        persons.append({"name": name, "cik": int(number(tag(b, "reportingPersonCIK")) or 0) or None, "type": tag(b, "typeOfReportingPerson", 12), "shares": shares,
                        "pct": pct if pct is not None and 0 <= pct <= 100 else None, "funds": ",".join(sorted(set(tags(b, "fundType"))))[:20] or None,
                        "group": (tag(b, "memberOfGroup") or "").lower() in ("a", "true", "y", "yes")})
    if not persons:
        raise NotHandled("no reporting person")
    lead = max(persons, key=lambda p: ((p["shares"] or 0), (p["pct"] or 0)))
    amendment = number(tag(xml, "amendmentNo"))
    below = (tag(xml, "classOwnership5PercentOrLess") or "").lower() in ("true", "y", "yes", "x")
    return {"accession": accession, "form": form, "filed": filed, "issuer_cik": int(issuer_cik) if issuer_cik else None, "issuer": tag(issuer, "issuerName", 90) or tag(xml, "issuerName", 90),
            "class": no_ids(tag(xml, "securitiesClassTitle", 80)), "event": iso_us(tag(xml, "dateOfEvent") or tag(xml, "eventDateRequiresFilingThisStatement")),
            "amendment": int(amendment) if amendment is not None else (None if "/A" not in form else 0),
            "filer": persons[0]["name"], "filer_cik": persons[0]["cik"], "filer_type": lead["type"], "persons": len(persons), "shares": lead["shares"], "pct": lead["pct"],
            "group": any(p["group"] for p in persons), "below_5": below or (lead["pct"] is not None and lead["pct"] < 5.0 and "13G" in form),
            "funds": lead["funds"] or (",".join(sorted(set(tags(xml, "fundType"))))[:20] or None),
            "purpose": no_ids(tag(xml, "transactionPurpose", 600)) if is_d else None, "names": [p["name"] for p in persons[:8]]}
