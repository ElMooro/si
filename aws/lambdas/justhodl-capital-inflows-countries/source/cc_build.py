"""Capital inflows by country: the Treasury's own by-country series, read from the original the research engine keeps.

Khalid, 2026-11-29: a world map of "who is buying and selling US Treasuries, agencies, corporates and stocks, by country".

The capital-inflows research engine downloads the Treasury's whole transactions file every day (cslt.zip: 4,260 monthly
series) and verifies nine grand totals from it.  The other series - the same measures for each country - sit in that same
kept file.  This module reads them.  It asks the Treasury nothing: the file is the research engine's kept original.

What is published for each country, in millions of dollars as the Treasury states them:
  flows     foreign investors' net purchases of US securities (all long-term, Treasury bonds and notes, agency bonds,
            corporate bonds, stocks, Treasury bills) and US investors' net purchases of that country's securities:
            the last month, three months, twelve months, and the twelve before
  holdings  what that country's investors hold (the same classes, and all Treasuries), with the change over three and
            twelve months; and what US investors hold there

Rules (each printed in the document):
  - a series the Treasury marks discontinued is not read;
  - a sum over 3 or 12 months is given only when every one of those months is there, consecutive, ending at the
    series' own newest month; nothing is filled in;
  - a country whose newest month is older than the file's newest month is listed as late and is not drawn;
  - a name that is not a country (Total Europe, Euro Area, Caribbean Banking Centers ...) is a group, kept apart;
  - the grand total read here must equal the research engine's verified grand total for the same month, to the
    dollar: otherwise nothing is published.
"""
import json
import re

import cc_places as P

SCHEMA = "capital-inflows-countries.v1"
VERSION = "1.0.0"
MIN_COUNTRIES = 60
HISTORY_MONTHS = 37

# key -> (the Treasury's family of series, what it is in plain words)
FLOWS = {
    "total": ("for_lt_total_net", "all US long-term securities"),
    "treas": ("for_lt_treas_net", "Treasury bonds and notes"),
    "agcy": ("for_lt_agcy_net", "agency bonds"),
    "corp": ("for_lt_corp_net", "corporate bonds"),
    "eqty": ("for_lt_eqty_net", "US stocks"),
    "bills": ("for_st_treas_net", "Treasury bills"),
    "us_total": ("us_lt_total_net", "that country's long-term securities, bought by US investors"),
    "us_bond": ("us_lt_bond_net", "that country's bonds, bought by US investors"),
    "us_eqty": ("us_lt_eqty_net", "that country's stocks, bought by US investors"),
}
HOLDINGS = {
    "total": ("for_lt_total_pos", "all US long-term securities"),
    "treas": ("for_lt_treas_pos", "Treasury bonds and notes"),
    "agcy": ("for_lt_agcy_pos", "agency bonds"),
    "corp": ("for_lt_corp_pos", "corporate bonds"),
    "eqty": ("for_lt_eqty_pos", "US stocks"),
    "bills": ("for_st_treas_pos", "Treasury bills"),
    "all_treas": ("for_treas_pos", "all Treasuries, bills and bonds"),
    "us_total": ("us_lt_total_pos", "that country's long-term securities, held by US investors"),
}
FAMILY = {}
for _k, (_f, _) in FLOWS.items():
    FAMILY[_f] = ("flows", _k)
for _k, (_f, _) in HOLDINGS.items():
    FAMILY[_f] = ("holdings", _k)
HISTORY = (("flows", "total"), ("flows", "treas"), ("flows", "eqty"), ("holdings", "all_treas"), ("holdings", "total"))
GRAND = "99996"                              # the Treasury's Grand Total
# names that are groups of countries, or places that no longer exist as one reporting unit
GROUP = re.compile(r"^(total|other|all |grand|euro area|european union|caribbean banking|middle eastern oil|african oil|british west indies|international|"
                   r"channel islands and isle of man|united kingdom plus|belgium and luxembourg|netherlands antilles|asian oil|oil exporters|unknown|country unknown|"
                   # the file also carries the grand total split by who holds or issued the security: those are not places
                   r"held by|issued by|fund shares|u\.s\. |asset-backed|foreign official|foreign non-official)", re.I)
_ID = re.compile(r"^(.*?)_(\d+)$")
_SERIES = re.compile(r'"series"\s*:\s*\[')


def header(text):
    """Release, version and the Treasury's transmission stamp, wherever in the document they stand."""
    edge = text[:6000] + text[-6000:]
    out = {}
    for key, name in (("releaseID", "release"), ("version", "version"), ("transmissionDt", "sent")):
        m = re.search(r'"%s"\s*:\s*"([^"]*)"' % key, edge)
        out[name] = m.group(1) if m else None
    return out


def series_of(text):
    """One series at a time, without ever holding the parsed whole (the document is about 120 MB)."""
    m = _SERIES.search(text)
    if not m:
        raise ValueError("the document has no series list")
    dec, i, n = json.JSONDecoder(), m.end(), len(text)
    while True:
        while i < n and text[i] in " \r\n\t,":
            i += 1
        if i >= n or text[i] == "]":
            return
        obj, i = dec.raw_decode(text, i)
        yield obj


def amount(v):
    if v is None or isinstance(v, bool):
        return None
    if isinstance(v, (int, float)):
        return float(v)
    s = str(v).strip().replace(",", "")
    if s in ("", ".", "NA", "n.a.", "ND", "*"):
        return None
    try:
        x = float(s)
    except ValueError:
        return None
    return x if x == x and abs(x) != float("inf") else None


def month_no(day):
    return int(day[:4]) * 12 + int(day[5:7]) - 1


def rows_of(item):
    """A series' observations, newest first, as (first day of the month, value or None)."""
    out, seen = [], set()
    for pair in item.get("observations") or []:
        if not isinstance(pair, (list, tuple)) or len(pair) != 2:
            continue
        day = str(pair[0])[:10]
        if not re.match(r"^\d{4}-\d{2}-01$", day) or day in seen:
            continue
        seen.add(day)
        out.append((day, amount(pair[1])))
    out.sort(key=lambda r: r[0], reverse=True)
    while out and out[0][1] is None:             # a newest month the Treasury has not filled yet is not the newest month
        out.pop(0)
    return out


def run_sum(rows, k, start=0):
    """The sum of k consecutive months beginning at rows[start]; None unless every one of them is there."""
    seg = rows[start:start + k]
    if len(seg) < k:
        return None
    first = month_no(seg[0][0])
    for j, (day, v) in enumerate(seg):
        if v is None or month_no(day) != first - j:
            return None
    return round(sum(v for _, v in seg), 3)


def back(rows, months):
    """The value exactly that many months before the newest, or None."""
    if not rows:
        return None
    want = month_no(rows[0][0]) - months
    for day, v in rows[:months + 3]:
        if month_no(day) == want:
            return v
    return None


def flow_stats(rows):
    if not rows:
        return None
    return {"date": rows[0][0], "last": rows[0][1], "m3": run_sum(rows, 3), "m12": run_sum(rows, 12), "prior12": run_sum(rows, 12, 12), "n": len(rows), "from": rows[-1][0]}


def level_stats(rows):
    if not rows:
        return None
    last, b3, b12 = rows[0][1], back(rows, 3), back(rows, 12)
    return {"date": rows[0][0], "last": last, "chg3": None if b3 is None else round(last - b3, 3), "chg12": None if b12 is None else round(last - b12, 3),
            "pct12": None if not b12 else round((last / b12 - 1.0) * 100.0, 2), "n": len(rows), "from": rows[-1][0]}


def collect(series):
    """place code -> {name, flows{key: rows}, holdings{key: rows}} for the active series of the families read here."""
    places, skipped, total = {}, {"discontinued": 0, "other_family": 0, "no_code": 0, "empty": 0}, 0
    for item in series:
        total += 1
        m = _ID.match(str(item.get("source_id") or ""))
        if not m:
            skipped["no_code"] += 1
            continue
        family, code = m.group(1), m.group(2)
        if family not in FAMILY:
            skipped["other_family"] += 1
            continue
        meta = item.get("metadata") or {}
        add = meta.get("additional") or {}
        if add.get("status") != "A":
            skipped["discontinued"] += 1
            continue
        rows = rows_of(item)
        if not rows:
            skipped["empty"] += 1
            continue
        kind, key = FAMILY[family]
        p = places.setdefault(code, {"code": code, "name": ((add.get("geography") or {}).get("name") or "").strip(), "flows": {}, "holdings": {}})
        if not p["name"]:
            p["name"] = ((add.get("geography") or {}).get("name") or "").strip()
        p[kind][key] = rows
    return places, skipped, total


def build(series, head, pointer, now):
    """The document.  `pointer` is what the research engine says of the file: key, sha256, when first received, and its
    verified grand total (month, millions)."""
    places, skipped, total = collect(series)
    newest = max((rows[0][0] for p in places.values() for kind in ("flows", "holdings") for rows in p[kind].values()), default=None)
    if not newest:
        raise ValueError("no active series in the file")
    months = []
    y, mth = int(newest[:4]), int(newest[5:7])
    for _ in range(HISTORY_MONTHS):
        months.append("%04d-%02d-01" % (y, mth))
        mth -= 1
        if mth == 0:
            y, mth = y - 1, 12
    months.reverse()
    countries, groups, late, unmapped = [], [], [], []
    for code, p in sorted(places.items()):
        own = max((rows[0][0] for kind in ("flows", "holdings") for rows in p[kind].values()), default=None)
        rec = {"code": code, "name": p["name"], "date": own,
               "flows": {k: flow_stats(rows) for k, rows in sorted(p["flows"].items())},
               "holdings": {k: level_stats(rows) for k, rows in sorted(p["holdings"].items())}}
        hist = {}
        for kind, key in HISTORY:
            rows = p[kind].get(key)
            if rows:
                by = dict(rows[:HISTORY_MONTHS + 2])
                hist["%s_%s" % (kind[0], key)] = [by.get(m) for m in months]
        rec["hist"] = hist
        iso = P.iso3(p["name"])
        if code == GRAND or GROUP.match(p["name"] or "") or not p["name"]:
            groups.append(rec)
            continue
        if not iso:
            unmapped.append({"code": code, "name": p["name"]})
            groups.append(rec)
            continue
        rec["iso3"] = iso
        if own != newest:
            late.append({"code": code, "name": p["name"], "iso3": iso, "last": own})
            rec["late"] = True
        countries.append(rec)
    seen = {}
    for c in countries:                              # two rows for one country would be a fault in the table of names
        seen.setdefault(c["iso3"], []).append(c["name"])
    double = {k: v for k, v in seen.items() if len(v) > 1}
    grand = next((g for g in groups if g["code"] == GRAND), None)
    g_total = ((grand or {}).get("flows") or {}).get("total") or {}
    want = (pointer or {}).get("grand_total") or {}
    matches = bool(g_total) and g_total.get("date") == want.get("date") and want.get("usd_million") is not None and abs(g_total["last"] - want["usd_million"]) < 0.5
    current = [c for c in countries if not c.get("late")]
    doc = {
        "schema": SCHEMA, "version": VERSION, "engine": "justhodl-capital-inflows-countries", "generated_at": now, "as_of": newest, "unit": "millions of US dollars",
        "source": {"file": "US Treasury, Treasury International Capital: cslt.zip (monthly transactions and positions in long-term securities, by country)",
                   "kept_by": "justhodl-capital-inflows", "key": (pointer or {}).get("key"), "sha256": (pointer or {}).get("sha256"), "first_received_at": (pointer or {}).get("first_received_at"),
                   "release": head.get("release"), "file_version": head.get("version"), "sent": head.get("sent"), "series_in_file": total},
        "measures": {"flows": {k: {"family": f, "what": w} for k, (f, w) in FLOWS.items()}, "holdings": {k: {"family": f, "what": w} for k, (f, w) in HOLDINGS.items()}},
        "months": months,
        "counts": {"countries": len(countries), "current": len(current), "late": len(late), "groups": len(groups), "unmapped": len(unmapped), "series_read": total - sum(skipped.values()), "skipped": skipped},
        "countries": countries, "groups": groups, "late": late, "unmapped": unmapped, "double": double,
        "checks": {"grand_total_here": g_total.get("last"), "grand_total_month": g_total.get("date"), "research_grand_total": want.get("usd_million"), "research_month": want.get("date"),
                   "grand_total_matches_research": matches},
        "quality": "These are the Treasury's published by-country series, read as published from the file the research engine keeps and verifies nine grand totals from. "
                   "The by-country series themselves are not checked against a second source. The Treasury records a purchase against the country of the buyer's legal residence, "
                   "so money managed in financial centres (the Cayman Islands, Luxembourg, Ireland, the United Kingdom, Belgium) appears there, not where its owner lives.",
        "rules": {
            "units": "Millions of US dollars, as the Treasury states them. A plus on a flow is net buying; a minus is net selling.",
            "flows": "Net purchases at market value in a month. Three and twelve months are sums of consecutive months ending at the newest month; a sum is given only when every month is there.",
            "holdings": "What is held at the end of the month, at market value. The change over twelve months includes price changes as well as purchases.",
            "discontinued": "A series the Treasury marks discontinued is not read.",
            "late": "A country whose newest month is older than the file's newest month is listed as late and is not drawn.",
            "groups": "Totals and groups the Treasury publishes (Total Europe, Euro Area, Caribbean Banking Centers and the like) are kept apart from countries and are never added to them.",
            "check": "The grand total read here must equal the research engine's verified grand total for the same month; otherwise nothing is published.",
        },
    }
    return doc


def check(doc):
    """Why this document must not be published, or None."""
    c = doc["counts"]
    if c["current"] < MIN_COUNTRIES:
        return "only %d countries are current (%d needed)" % (c["current"], MIN_COUNTRIES)
    if doc["double"]:
        return "two rows for one country: %s" % doc["double"]
    if not doc["checks"]["grand_total_matches_research"]:
        k = doc["checks"]
        return "the grand total read here (%s for %s) is not the research engine's (%s for %s)" % (k["grand_total_here"], k["grand_total_month"], k["research_grand_total"], k["research_month"])
    return None
