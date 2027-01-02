"""Reading two published plumbing sources the fleet did not hold (pure: no network, no storage).

  * the New York Fed's Reserve Demand Elasticity workbook: how far the federal funds rate moves, in basis points, for a
    change in reserves of one percent of bank assets; the middle estimate and four band edges, about three a month
    since January 2010;
  * the Federal Reserve Board's daylight overdrafts: the peak and the average amount depository institutions overdrew
    their Reserve Bank accounts during the day, averaged over each two-week reserve maintenance period since April 1994
    (the file is brought up to date once a quarter), and the same by quarter since 1986.

Each reader checks the file is the one it expects and raises ValueError otherwise: a changed layout must stop the
bank, never bank a wrong column.
"""
import hashlib
import json
import re

import xlsx_min

VERSION = "1.0.0"
CONTRACT = "plumbing-source.v1"
RDE_URL = "https://www.newyorkfed.org/medialibrary/Research/Interactives/Data/elasticity/download-data"
RDE_PAGE = "https://www.newyorkfed.org/research/reserve-demand-elasticity"
DLOD_URL = "https://www.federalreserve.gov/paymentsystems/files/psr_dlod.txt"
DLOD_PEAK_Q_URL = "https://www.federalreserve.gov/paymentsystems/files/psr_dlodpeakqtr.txt"
DLOD_AVG_Q_URL = "https://www.federalreserve.gov/paymentsystems/files/psr_dlodavgqtr.txt"
DLOD_PAGE = "https://www.federalreserve.gov/paymentsystems/psr_data.htm"
RDE_COLS = (("p50", "50th"), ("p2_5", "2.5th"), ("p97_5", "97.5th"), ("p16", "16th"), ("p84", "84th"))
DLOD_COLS = ("fees", "peak", "peak_funds", "peak_book", "avg", "avg_funds", "avg_book", "coll_peak", "coll_peak_pct", "coll_avg", "coll_avg_pct")
QUARTER_END = {"1": "03-31", "2": "06-30", "3": "09-30", "4": "12-31"}
RDE_MIN_ROWS, DLOD_MIN_ROWS, QUARTER_MIN_ROWS = 600, 800, 150


def signature(obj):
    return hashlib.sha256(json.dumps(obj, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def _iso(cell):
    if isinstance(cell, float):
        return xlsx_min.serial_date(cell)
    text = str(cell or "").strip()[:10]
    return text if re.fullmatch(r"\d{4}-\d{2}-\d{2}", text) else None


def read_rde(raw):
    """{dates, cols {p50, p2_5, p97_5, p16, p84}, updated, cite} from the workbook's 'chart data' sheet."""
    book = xlsx_min.workbook(raw)
    sheet = next((rows for name, rows in book.items() if "chart" in name.lower()), None)
    if sheet is None:
        sheet = next((rows for rows in book.values() if any(r and str(r[0]).strip() == "Date" for r in rows)), None)
    if sheet is None:
        raise ValueError("the workbook has no sheet with a Date column")
    head = next((i for i, row in enumerate(sheet) if row and str(row[0]).strip() == "Date"), None)
    if head is None:
        raise ValueError("the data sheet has no Date header")
    where = {}
    for key, mark in RDE_COLS:
        hits = [j for j, cell in enumerate(sheet[head]) if isinstance(cell, str) and re.search(r"(?<![\d.])%s percentile" % re.escape(mark), cell)]
        if len(hits) != 1:
            raise ValueError("the workbook's '%s percentile' column was not found once" % mark)
        where[key] = hits[0]
    dates, cols = [], {key: [] for key, _ in RDE_COLS}
    for row in sheet[head + 1:]:
        day = _iso(row[0]) if row else None
        if day is None:
            continue
        values = {}
        for key, j in where.items():
            cell = row[j] if j < len(row) else None
            if not isinstance(cell, float):
                raise ValueError("a figure is missing on %s" % day)
            values[key] = round(cell, 6)
        if not (values["p2_5"] <= values["p16"] <= values["p50"] <= values["p84"] <= values["p97_5"]):
            raise ValueError("the band edges are out of order on %s" % day)
        dates.append(day)
        for key in cols:
            cols[key].append(values[key])
    if len(dates) < RDE_MIN_ROWS or dates != sorted(set(dates)) or dates[0] > "2010-06-30":
        raise ValueError("the workbook is not the whole record in date order (%d rows)" % len(dates))
    notes = [str(c).strip() for rows in book.values() for row in rows for c in row if isinstance(c, str)]
    updated = next((n for n in notes if n.lower().startswith("updated on")), None)
    cite = next((n for n in notes if n.startswith("Federal Reserve Bank of New York, Reserve Demand")), None)
    return {"dates": dates, "cols": cols, "updated": updated, "cite": cite}


def _money(token):
    token = token.replace("$", "").replace(",", "").strip()
    if token in ("", "n.a.", "NA", "-"):
        return None
    return float(token)


def _year(text):
    y = int(text)
    return y if y > 99 else (1900 + y if y >= 80 else 2000 + y)


def read_dlod(text):
    """{dates, cols} of the two-week periods, oldest first; money in millions of dollars, fees in dollars."""
    rows = {}
    for line in text.replace("\r", "").split("\n"):
        m = re.match(r"\s*(\d{1,2})/(\d{1,2})/(\d{2,4})\s+(.*)$", line)
        if not m:
            continue
        tokens = m.group(4).split()
        if len(tokens) not in (10, 11):
            raise ValueError("a period row has %d columns, not the ten or eleven the file has carried" % len(tokens))
        day = "%04d-%02d-%02d" % (_year(m.group(3)), int(m.group(1)), int(m.group(2)))
        first = [_money(t) for t in tokens[:7]]
        if any(v is None for v in first[1:]):
            raise ValueError("a period row lacks a figure on %s" % day)
        if len(tokens) == 11:
            rest = [_money(tokens[7]), float(tokens[8].rstrip("%")), _money(tokens[9]), float(tokens[10].rstrip("%"))]
        else:                                   # before 24 March 2011 the collateralized amounts were not collected
            rest = [None, None, None, None]
        if day in rows:
            raise ValueError("the period ending %s is listed twice" % day)
        rows[day] = first + rest
    dates = sorted(rows)
    if len(dates) < DLOD_MIN_ROWS or dates[0] > "1994-12-31":
        raise ValueError("the file is not the whole record (%d periods)" % len(dates))
    cols = {name: [rows[d][i] for d in dates] for i, name in enumerate(DLOD_COLS)}
    # the columns are what their headings say: an average is below its peak, and a total is not above its two parts
    bad = sum(1 for i in range(len(dates)) if cols["avg"][i] > cols["peak"][i] or cols["peak"][i] > cols["peak_funds"][i] + cols["peak_book"][i] + 1
              or abs(cols["avg"][i] - cols["avg_funds"][i] - cols["avg_book"][i]) > max(3.0, 0.01 * cols["avg"][i]))
    if bad > len(dates) * 0.02:
        raise ValueError("the columns do not hold together on %d periods: the layout has changed" % bad)
    return {"dates": dates, "cols": cols}


def read_dlod_quarterly(text):
    """{dates (quarter ends), cols {total, funds, book, collateralized, collateralized_pct}}; billions of dollars."""
    rows = {}
    for line in text.replace("\r", "").split("\n"):
        m = re.match(r"\s*(\d{4}):Q([1-4])\s+(.*)$", line)
        if not m:
            continue
        tokens = m.group(3).split()
        if len(tokens) != 5:
            raise ValueError("a quarter row has %d columns, not five" % len(tokens))
        day = "%s-%s" % (m.group(1), QUARTER_END[m.group(2)])
        collected = day >= "2011-03-31"
        rows[day] = [_money(tokens[0]), _money(tokens[1]), _money(tokens[2]), _money(tokens[3]) if collected else None, float(tokens[4].rstrip("%")) if collected else None]
    dates = sorted(rows)
    if len(dates) < QUARTER_MIN_ROWS or dates[0] > "1987-12-31":
        raise ValueError("the quarterly file is not the whole record (%d quarters)" % len(dates))
    names = ("total", "funds", "book", "collateralized", "collateralized_pct")
    return {"dates": dates, "cols": {name: [rows[d][i] for d in dates] for i, name in enumerate(names)}}


def document(source, publisher, url, page, attribution, units, notes, parsed, fetched_at):
    doc = {"contract": CONTRACT, "source": source, "publisher": publisher, "url": url, "page": page, "attribution": attribution, "units": units, "notes": notes,
           "first": parsed["dates"][0], "last": parsed["dates"][-1], "n": len(parsed["dates"]), "dates": parsed["dates"], "cols": parsed["cols"]}
    for extra in ("updated", "cite", "quarterly"):
        if parsed.get(extra) is not None:
            doc[extra] = parsed[extra]
    doc["signature"] = signature({"dates": doc["dates"], "cols": doc["cols"], "quarterly": doc.get("quarterly")})
    doc["fetched_at"] = fetched_at
    return doc
