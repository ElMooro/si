"""The BIS's dollar exchange rates, monthly, as one compact document.  Pure: no network, no clock, no bucket.

The BIS publishes WS_XRU ("US dollar exchange rates") as rows of
  FREQ, REF_AREA, CURRENCY, COLLECTION, ..., TIME_PERIOD, OBS_VALUE
where the value is units of the area's currency for one US dollar, COLLECTION is E (the end of the period) or A (the
average of the observations through the period), and REF_AREA is a two-letter economy code (XM is the euro area).
"""
import csv
import io

SCHEMA = "bis-xru-monthly.v1"
COLLECTIONS = {"E": "end of the month", "A": "average of the month"}
MIN_AREAS = 150                # fewer economies than this and the answer was not the whole file
MIN_ROWS = 30000
NEWEST_WITHIN = 4              # the newest month in the file must be no older than this many months


def months_between(a, b):
    """Whole months from period a ('2026-06') to period b ('2026-10')."""
    return (int(b[:4]) - int(a[:4])) * 12 + int(b[5:7]) - int(a[5:7])


def parse(text):
    """{area: {"ccy": code, "name": the BIS's own words for it, "E": {"d": [...], "v": [...]}, "A": {...}}} from the CSV, monthly rows only.

    A blank or unreadable value is no print.  Periods are kept in order; a month the BIS has no value for is simply absent."""
    areas = {}
    for row in csv.DictReader(io.StringIO(text)):
        if row.get("FREQ") != "M" or row.get("COLLECTION") not in COLLECTIONS:
            continue
        period, raw = (row.get("TIME_PERIOD") or "").strip(), (row.get("OBS_VALUE") or "").strip()
        if len(period) != 7 or period[4] != "-" or not raw:
            continue
        try:
            value = float(raw)
        except ValueError:
            continue
        if not value > 0:
            continue
        area = areas.setdefault(row["REF_AREA"], {"ccy": row.get("CURRENCY") or "", "name": name_of(row.get("TITLE") or ""), "E": {}, "A": {}})
        area[row["COLLECTION"]][period] = value
    out = {}
    for code in sorted(areas):
        a = areas[code]
        out[code] = {"ccy": a["ccy"], "name": a["name"]}
        for coll in COLLECTIONS:
            periods = sorted(a[coll])
            out[code][coll] = {"d": periods, "v": [a[coll][p] for p in periods]}
    return out


def name_of(title):
    """'Exchange rates against USD Ghana - Ghana cedi - Monthly - End of period' -> 'Ghana - Ghana cedi'."""
    t = title.strip()
    if t.lower().startswith("exchange rates against usd"):
        t = t[len("exchange rates against usd"):].strip()
    return " - ".join(part.strip() for part in t.split(" - ")[:2])


def newest(areas):
    periods = [a[c]["d"][-1] for a in areas.values() for c in COLLECTIONS if a[c]["d"]]
    return max(periods) if periods else None


def check(areas, rows, this_month):
    """Why this answer may not replace what the bank holds, or None when it may.  this_month is 'YYYY-MM'."""
    if len(areas) < MIN_AREAS:
        return "only %d economies in the answer (%d needed): not the whole file" % (len(areas), MIN_AREAS)
    if rows < MIN_ROWS:
        return "only %d monthly values in the answer (%d needed)" % (rows, MIN_ROWS)
    new = newest(areas)
    if new is None or months_between(new, this_month) > NEWEST_WITHIN:
        return "the newest month in the answer is %s: older than %d months" % (new, NEWEST_WITHIN)
    return None


def document(areas, generated_at, source, sha256):
    rows = sum(len(a[c]["d"]) for a in areas.values() for c in COLLECTIONS)
    lasts = {}
    for a in areas.values():
        last = max([a[c]["d"][-1] for c in COLLECTIONS if a[c]["d"]] or [""])
        lasts[last] = lasts.get(last, 0) + 1
    return {"schema": SCHEMA, "generated_at": generated_at, "source": source, "sha256": sha256,
            "unit": "units of the economy's currency for one US dollar", "collections": COLLECTIONS,
            "newest": newest(areas), "counts": {"areas": len(areas), "values": rows, "newest_month_of_each_area": dict(sorted(lasts.items()))},
            "areas": areas}
