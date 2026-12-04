"""Treasury and primary-dealer settlement fails, July 1990 to now - pure arithmetic, no storage, no network.

What is measured: the New York Fed's FR 2004 report. Each week the primary dealers report the fails outstanding on
every day of the week (to the Wednesday), added up: a $50 million delivery that is four days late counts as $200
million. A fail to deliver is a sale the dealer did not deliver; a fail to receive is a purchase it did not receive.
Amounts are millions of dollars. The same unsettled trade can appear on both sides and on successive days: these are
cumulative reported amounts, not unique securities, losses or defaults.

Three stretches make the history, each the New York Fed's own figures:
  * July 1990 - January 1998: its fails file "July 4, 1990 to the previous week" (withdrawn from its site; read from
    the Internet Archive's copy and proven against the service over every week both cover);
  * January 1998 - March 2013: its dealer statistics service, the report's older series;
  * April 2013 on: the present report, as the settlement-fails research engine keeps it (data/settlement-fails.json).

Four classes run through all of it. The report changed what a class holds twice, and this module keeps each class
whole rather than changing its meaning mid-chart:
  * Treasuries include inflation-protected securities throughout (reported apart since April 2013: added back);
  * Corporate included non-agency mortgage securities until March 2013 (reported apart since: added back); it has
    been collected only since July 2001.
"""
from datetime import date, timedelta

VERSION = "1.0.0"
UNIT = "usd_mn"
SIDES = ("deliver", "receive")
CLASSES = (("treasury", "Treasuries"), ("agency", "Agency debt"), ("mbs", "Agency MBS"), ("corporate", "Corporate"))
ALL = ("all", "All four classes")
DETAIL = (("treasury_ex_tips", "Treasuries without TIPS", "treasury"), ("tips", "TIPS", "treasury"),
          ("corporate_only", "Corporate without other MBS", "corporate"), ("other_mbs", "Other MBS", "corporate"))
SHEET = ("Date", "Total Treasury Receive", "Total Treasury Deliver", "Agency Receive", "Agency Deliver",
         "MBS Receive", "MBS Deliver", "Corporate Receive", "Corporate Deliver")
SHEET_FIELDS = ("treasury.receive", "treasury.deliver", "agency.receive", "agency.deliver",
                "mbs.receive", "mbs.deliver", "corporate.receive", "corporate.deliver")
OLDER = {"PDFASUFDA": "treasury.deliver", "PDFASUFRA": "treasury.receive", "PDFASFAFDA": "agency.deliver", "PDFASFAFRA": "agency.receive",
         "PDFASMBFDA": "mbs.deliver", "PDFASMBFRA": "mbs.receive", "PDFASCFDA": "corporate.deliver", "PDFASCFRA": "corporate.receive"}
PRESENT = {"ust_ex_tips": ("treasury", "treasury_ex_tips"), "tips": ("treasury", "tips"), "agency_debt": ("agency", None),
           "agency_mbs": ("mbs", None), "corporate": ("corporate", "corporate_only"), "other_mbs": ("corporate", "other_mbs")}
FIELDS = tuple("%s.%s" % (c, s) for c, _ in CLASSES for s in SIDES)
FIRST_WEEK = "1990-07-04"
SERVICE_FROM = "1998-01-28"          # the first week the dealer statistics service carries
PRESENT_FROM = "2013-04-03"          # the first week of the present report
CORPORATE_FROM = "2001-07-04"        # corporate fails have been collected since July 2001
HISTORY_CONTRACT = "nyfed-dealer-fails-history.v1"


def excel_day(serial):
    """A spreadsheet's day number (1900 date system) as an ISO date."""
    n = float(serial)
    if n != int(n) or not 20000 < n < 80000:
        raise ValueError("not a spreadsheet day number: %r" % (serial,))
    return (date(1899, 12, 30) + timedelta(days=int(n))).isoformat()


def _amount(cell):
    """A reported amount in millions: a whole, non-negative number; an empty cell is 'not reported' (None)."""
    if cell is None or (isinstance(cell, str) and cell.strip() in ("", "*", "N/A")):
        return None
    n = float(cell)
    if n != n or n < 0 or n != int(n):
        raise ValueError("not a reported amount: %r" % (cell,))
    return int(n)


def _weekly(days):
    for a, b in zip(days, days[1:]):
        if (date.fromisoformat(b) - date.fromisoformat(a)).days != 7:
            raise ValueError("the weeks do not follow each other: %s then %s" % (a, b))
    for d in days:
        if date.fromisoformat(d).weekday() != 2:
            raise ValueError("a report week does not end on a Wednesday: %s" % d)


def sheet_weeks(rows):
    """The fails file's 'Raw Data' sheet (a list of rows, the first its headings) as {week: {field: millions}}."""
    rows = [list(r) for r in rows if any(str(c).strip() for c in r)]
    if not rows or tuple(str(c).strip() for c in rows[0][:len(SHEET)]) != SHEET:
        raise ValueError("the sheet's headings are not the fails file's")
    out = {}
    for r in rows[1:]:
        day = excel_day(r[0])
        if day in out:
            raise ValueError("a week appears twice: %s" % day)
        cells = list(r[1:len(SHEET)]) + [None] * (len(SHEET) - len(r))
        out[day] = {f: _amount(c) for f, c in zip(SHEET_FIELDS, cells) if _amount(c) is not None}
    days = sorted(out)
    if not days or days[0] != FIRST_WEEK:
        raise ValueError("the file does not start on %s" % FIRST_WEEK)
    _weekly(days)
    return out


def service_weeks(rows):
    """The dealer statistics service's rows ({asofdate, keyid, value}) of the older series as {week: {field: millions}}."""
    out, seen = {}, set()
    for x in rows:
        field = OLDER.get(str(x.get("keyid")))
        if field is None:
            continue
        day = str(x.get("asofdate"))[:10]
        if (day, field) in seen:
            raise ValueError("a week appears twice for %s: %s" % (x.get("keyid"), day))
        seen.add((day, field))
        n = _amount(x.get("value"))
        if n is not None:
            out.setdefault(day, {})[field] = n
    days = sorted(out)
    if not days or days[0] != SERVICE_FROM:
        raise ValueError("the service's older series do not start on %s" % SERVICE_FROM)
    _weekly(days)
    return out


def compare(a, b):
    """Two readings of the same weeks: how many cells both carry, how many are equal, the ones that are not."""
    weeks = sorted(set(a) & set(b))
    cells = equal = 0
    differ = []
    for d in weeks:
        for f in FIELDS:
            x, y = a[d].get(f), b[d].get(f)
            if x is None or y is None:
                continue
            cells += 1
            if x == y:
                equal += 1
            else:
                differ.append([d, f, x, y])
    return {"weeks": len(weeks), "first": weeks[0] if weeks else None, "last": weeks[-1] if weeks else None,
            "cells": cells, "equal": equal, "differ": len(differ), "differences": differ[:40]}


def frozen_history(sheet, service, sources):
    """The stretch that no longer changes (July 1990 - March 2013) as one document: the file before the service
    starts, the service from then on. Refused unless the two agree wherever both speak (see compare)."""
    check = compare(sheet, service)
    if check["weeks"] < 500 or check["cells"] < 3000:
        raise ValueError("too few common weeks to prove the file against the service (%d weeks)" % check["weeks"])
    if check["differ"] > 0.01 * check["cells"]:
        raise ValueError("the file and the service disagree on %d of %d cells" % (check["differ"], check["cells"]))
    weeks = sorted(d for d in sheet if d < SERVICE_FROM) + sorted(d for d in service if d < PRESENT_FROM)
    _weekly(weeks)
    if weeks[0] != FIRST_WEEK or (date.fromisoformat(PRESENT_FROM) - date.fromisoformat(weeks[-1])).days != 7:
        raise ValueError("the frozen stretch does not run from %s to the week before %s" % (FIRST_WEEK, PRESENT_FROM))
    values = {f: [(sheet[d] if d < SERVICE_FROM else service[d]).get(f) for d in weeks] for f in FIELDS}
    for f in FIELDS:
        gone = [d for d, v in zip(weeks, values[f]) if v is None and (not f.startswith("corporate") or d >= CORPORATE_FROM)]
        if gone:
            raise ValueError("%s is not reported in %d weeks (first %s)" % (f, len(gone), gone[0]))
    return {"contract": HISTORY_CONTRACT, "unit": UNIT, "fields": list(FIELDS), "weeks": weeks, "values": values,
            "segments": [{"from": FIRST_WEEK, "to": max(d for d in weeks if d < SERVICE_FROM), "read_from": "file"},
                         {"from": SERVICE_FROM, "to": weeks[-1], "read_from": "service"}],
            "file_against_service": check, "sources": sources}


def read_history(doc):
    """A banked frozen-history document as {week: {field: millions}} (refused if it is not one)."""
    if not isinstance(doc, dict) or doc.get("contract") != HISTORY_CONTRACT or doc.get("unit") != UNIT:
        raise ValueError("not the banked dealer fails history")
    weeks = doc.get("weeks") or []
    _weekly(weeks)
    if not weeks or weeks[0] != FIRST_WEEK:
        raise ValueError("the banked history does not start on %s" % FIRST_WEEK)
    out = {d: {} for d in weeks}
    for f in FIELDS:
        col = (doc.get("values") or {}).get(f)
        if not isinstance(col, list) or len(col) != len(weeks):
            raise ValueError("the banked history has no whole column for %s" % f)
        for d, v in zip(weeks, col):
            if v is not None:
                out[d][f] = _amount(v)
    return out


def present_weeks(classes):
    """The present report (April 2013 on) out of the settlement-fails research document's classes: the four classes
    kept whole (see the module's note) and the four parts reported apart, as {week: {field: millions}}."""
    by = {}
    for row in classes or []:
        if isinstance(row, dict) and row.get("key") in PRESENT:
            by[row["key"]] = {str(h.get("date"))[:10]: h for h in row.get("history") or [] if isinstance(h, dict)}
    if set(by) != set(PRESENT):
        raise ValueError("the present report's six classes are not all there: %s" % sorted(by))
    weeks = sorted(set().union(*[set(v) for v in by.values()]))
    if not weeks or weeks[0] != PRESENT_FROM:
        raise ValueError("the present report does not start on %s" % PRESENT_FROM)
    _weekly(weeks)
    out = {}
    for d in weeks:
        cell = {}
        for side, name in (("deliver", "ftd_usd_mn"), ("receive", "ftr_usd_mn")):
            part = {k: _amount((by[k].get(d) or {}).get(name)) for k in PRESENT}
            for k, (whole, detail) in PRESENT.items():
                if detail and part[k] is not None:
                    cell["%s.%s" % (detail, side)] = part[k]
            for whole in ("treasury", "agency", "mbs", "corporate"):
                parts = [part[k] for k, (w, _) in PRESENT.items() if w == whole]
                if all(v is not None for v in parts):
                    cell["%s.%s" % (whole, side)] = sum(parts)
        out[d] = cell
    return out


def join(frozen, present):
    """The whole history: weeks in order and one column per field (None where a class was not reported)."""
    weeks = sorted(frozen) + sorted(present)
    if frozen and present and (date.fromisoformat(min(present)) - date.fromisoformat(max(frozen))).days != 7:
        raise ValueError("the present report does not follow the frozen stretch by a week")
    _weekly(weeks)
    both = dict(frozen)
    both.update(present)
    names = list(FIELDS) + ["%s.%s" % (k, s) for k, _, _ in DETAIL for s in SIDES]
    cols = {f: [both[d].get(f) for d in weeks] for f in names}
    for s in SIDES:
        parts = [cols["%s.%s" % (c, s)] for c, _ in CLASSES]
        cols["all.%s" % s] = [sum(v) if all(x is not None for x in v) else None for v in zip(*parts)]
    return weeks, cols
