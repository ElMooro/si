"""Black-swan readings: earthquakes and disasters near the places the world economy leans on, cyber attacks in the wild,
and US bankruptcy filings."""
from datetime import datetime, timedelta, timezone
import json
import re
import urllib.parse

from ew_common import Shape, number, pct, shift_quarter, workbook

USGS = "https://earthquake.usgs.gov/earthquakes/feed/v1.0/summary/4.5_week.geojson"
GDACS = "https://www.gdacs.org/gdacsapi/api/events/geteventlist/SEARCH?fromdate=%s&todate=%s&alertlevel=red;orange"
KEV = "https://www.cisa.gov/sites/default/files/feeds/known_exploited_vulnerabilities.json"
COURTS = "https://www.uscourts.gov/data-table-numbers/f-2-three-months"
COURTS_BASE = "https://www.uscourts.gov"

# Rough boxes (south, north, west, east) around places whose disruption reaches markets; the why is ours, in plain words.
ZONES = {
    "taiwan": ((21.5, 25.6, 119.3, 122.3), "Taiwan: most of the world's leading-edge chips"),
    "korea": ((33.0, 38.7, 124.5, 130.0), "South Korea: memory chips, batteries, ships"),
    "japan": ((30.0, 45.6, 128.5, 146.0), "Japan: chipmaking materials and tools, cars"),
    "hormuz": ((24.0, 27.8, 53.5, 58.5), "Strait of Hormuz: about a fifth of the world's oil"),
    "red_sea": ((11.0, 20.5, 37.5, 45.5), "Red Sea and Bab el-Mandeb: the Suez route"),
    "malacca": ((-1.5, 7.0, 95.0, 104.8), "Strait of Malacca: Asia's main oil and trade lane"),
    "us_gulf": ((25.0, 31.5, -98.0, -86.5), "US Gulf Coast: refining, LNG and petrochemicals"),
    "panama": ((7.0, 10.0, -81.0, -77.5), "Panama Canal"),
    "andes_copper": ((-30.0, -14.0, -76.5, -66.0), "Chile and Peru: about a third of the world's copper"),
    "california": ((32.0, 42.0, -125.0, -114.0), "California: tech hubs and the LA and Long Beach ports"),
    "netherlands": ((50.7, 53.7, 3.2, 7.3), "Netherlands: chip lithography (ASML) and Rotterdam"),
}


def zone_of(lon, lat):
    for key, ((s, n, w, e), _) in ZONES.items():
        if s <= lat <= n and w <= lon <= e:
            return key
    return None


def earthquakes(get, held, ctx):
    """USGS: magnitude 4.5+ earthquakes of the past week, with the ones near exposure zones picked out."""
    doc = json.loads(get(USGS))
    feats = doc.get("features")
    if feats is None:
        raise Shape("the USGS feed has no features")
    events, flags = [], []
    for f in feats:
        p, g = f.get("properties") or {}, (f.get("geometry") or {}).get("coordinates") or [None, None]
        if g[0] is None:
            continue
        zone = zone_of(g[0], g[1])
        mag = p.get("mag") or 0
        if mag >= 6 or (zone and mag >= 5.5) or p.get("alert") in ("orange", "red"):
            events.append({"magnitude": mag, "place": p.get("place"), "time": datetime.fromtimestamp((p.get("time") or 0) / 1000, timezone.utc).strftime("%Y-%m-%dT%H:%MZ"),
                           "pager_alert": p.get("alert"), "tsunami": p.get("tsunami"), "zone": zone, "zone_why": ZONES[zone][1] if zone else None,
                           "lon": g[0], "lat": g[1], "id": f.get("id")})
    events.sort(key=lambda e: -e["magnitude"])
    for e in events:
        if (e["zone"] and e["magnitude"] >= 6.5) or e["pager_alert"] in ("orange", "red"):
            flags.append({"level": "alert", "text": "M%s earthquake, %s (%s)%s" % (e["magnitude"], e["place"], e["time"][:10], "; " + e["zone_why"] if e["zone"] else "")})
    head = "%d earthquakes of M4.5+ this week; %d of M6+; %d near an exposure zone" % (
        len(feats), sum(1 for e in events if e["magnitude"] >= 6), sum(1 for e in events if e["zone"]))
    return {"headline": head, "as_of": ctx["stamp"][:10], "count_m45_week": len(feats), "notable": events[:25], "flags": flags,
            "credit": "Source: US Geological Survey earthquake feeds"}, {}


def disasters(get, held, ctx):
    """GDACS: orange and red disaster alerts of the last 30 days. Its robots file asks for one page a minute between
    04:00 and 06:45 UTC, so this asks once, inside that window, and keeps the last reading otherwise."""
    hour = ctx["now"].hour + ctx["now"].minute / 60
    if not (4.0 <= hour < 6.75) and held.get("doc"):
        return held["doc"], held
    if not (4.0 <= hour < 6.75):
        raise Shape("outside GDACS's visiting hours (04:00-06:45 UTC); read on the scheduled run")
    now = ctx["now"]
    raw = get(GDACS % ((now - timedelta(days=30)).strftime("%Y-%m-%d"), now.strftime("%Y-%m-%d")))
    feats = json.loads(raw or b"{}").get("features")
    if feats is None:
        raise Shape("the GDACS answer has no features")
    events, flags = [], []
    for f in feats:
        p, g = f.get("properties") or {}, (f.get("geometry") or {}).get("coordinates") or [0, 0]
        zone = zone_of(g[0], g[1]) if isinstance(g[0], (int, float)) else None
        events.append({"type": p.get("eventtype"), "name": p.get("name"), "alert": p.get("alertlevel"), "country": p.get("country"),
                       "from": str(p.get("fromdate"))[:10], "to": str(p.get("todate"))[:10], "current": p.get("iscurrent") == "true",
                       "zone": zone, "zone_why": ZONES[zone][1] if zone else None, "lon": g[0], "lat": g[1]})
    for e in events:
        if e["alert"] == "Red" or (e["zone"] and e["current"]):
            flags.append({"level": "alert" if e["alert"] == "Red" else "warn", "text": "%s alert: %s%s" % (e["alert"], e["name"], "; " + e["zone_why"] if e["zone"] else "")})
    head = "%d orange or red disaster alerts in 30 days (%d red)" % (len(events), sum(1 for e in events if e["alert"] == "Red"))
    doc = {"headline": head, "as_of": ctx["stamp"][:10], "events": events, "flags": flags,
           "credit": "Source: GDACS, a joint initiative of the United Nations and the European Commission (CC BY 4.0)"}
    return doc, {"doc": doc}


def exploited_vulnerabilities(get, held, ctx):
    """CISA's catalog of vulnerabilities attackers are using now: a surge is an early sign of a broad cyber campaign."""
    doc = json.loads(get(KEV, 30_000_000))
    v = doc.get("vulnerabilities")
    if not v:
        raise Shape("the CISA catalog is empty")
    today = ctx["now"].date()
    def since(days, until=0):
        lo, hi = (today - timedelta(days=days)).isoformat(), (today - timedelta(days=until)).isoformat()
        return [x for x in v if lo < (x.get("dateAdded") or "") <= hi]
    d30, p30 = since(30), since(60, 30)
    year = since(365)
    monthly = len(year) / 12.0
    vendors = {}
    for x in d30:
        vendors[x.get("vendorProject")] = vendors.get(x.get("vendorProject"), 0) + 1
    ransom = [x for x in d30 if (x.get("knownRansomwareCampaignUse") or "").lower() == "known"]
    flags = []
    if len(d30) >= 2 * monthly and len(d30) >= 20:
        flags.append({"level": "warn", "text": "%d newly exploited vulnerabilities in 30 days, twice the year's monthly pace (%d)" % (len(d30), round(monthly))})
    by_month = {}
    for x in v:
        m = (x.get("dateAdded") or "")[:7]
        if m:
            by_month[m] = by_month.get(m, 0) + 1
    head = "%d vulnerabilities newly seen exploited in 30 days (%d the 30 before; %d used in ransomware)" % (len(d30), len(p30), len(ransom))
    return {"headline": head, "as_of": doc.get("dateReleased", "")[:10], "catalog_size": len(v), "added_7_days": len(since(7)),
            "added_30_days": len(d30), "added_prior_30_days": len(p30), "monthly_average_last_year": round(monthly, 1),
            "ransomware_last_30_days": len(ransom), "top_vendors_30_days": sorted(vendors.items(), key=lambda kv: -kv[1])[:10],
            "newest": [{"cve": x.get("cveID"), "vendor": x.get("vendorProject"), "product": x.get("product"), "added": x.get("dateAdded"),
                        "ransomware": x.get("knownRansomwareCampaignUse")} for x in sorted(v, key=lambda x: x.get("dateAdded") or "")[-15:][::-1]],
            "by_month": [[k, by_month[k]] for k in sorted(by_month)[-36:]], "flags": flags,
            "credit": "Source: CISA Known Exploited Vulnerabilities Catalog"}, {}


def _totals(sheets):
    """The national row of an F-2 table, its numbers labelled by the header cells above them."""
    for name, rows in sheets.items():
        for i, r in enumerate(rows):
            first = next((str(c).strip() for c in r if str(c).strip()), "")
            if re.fullmatch(r"(?i)total|total\s*\(?all\s+districts\)?|u\.?s\.?\s*total", first) or first.upper().startswith("TOTAL"):
                cols = [j for j, cell in enumerate(r) if number(cell) is not None]
                if not cols:
                    continue
                def text_at(k, j):
                    # a header spread over merged cells sits in its first column: carry it right, but not left of the numbers
                    row = rows[k]
                    for jj in range(j, cols[0] - 1, -1):
                        if jj < len(row) and str(row[jj]).strip() and number(row[jj]) is None:
                            return str(row[jj]).strip()
                    return ""
                labels = []
                for j in cols:
                    parts = []
                    for k in range(max(0, i - 8), i):
                        t = text_at(k, j)
                        if t and t not in parts:
                            parts.append(t)
                    labels.append([re.sub(r"\s+", " ", " ".join(parts)).replace("\u00b9", "").strip() or "col%d" % j, number(r[j])])
                if len(labels) >= 4:
                    return labels
    raise Shape("no national total row in the F-2 table")


def bankruptcies(get, held, ctx):
    """US Courts table F-2: bankruptcy filings by chapter, business and non-business, for each quarter."""
    quarters = dict(held.get("quarters") or {})
    pages = dict(held.get("pages") or {})
    listing = get(COURTS).decode("utf-8", "replace")
    links = sorted(set(re.findall(r'href="(/data-news/data-tables/(\d{4})/(\d{2})/\d{2}/bankruptcy-filings/f-2-three-months)"', listing)), key=lambda x: x[0], reverse=True)
    if not links:
        raise Shape("the F-2 listing names no quarterly tables")
    problems, read = [], 0
    for href, year, month in links:
        q = "%s-Q%d" % (year, (int(month) - 1) // 3 + 1)
        if q in quarters or pages.get(href, 0) >= 3 or read >= (8 if quarters else 12) or ctx["late"]():
            continue
        ctx["pause"]()
        page = get(COURTS_BASE + href).decode("utf-8", "replace")
        files = sorted(set(re.findall(r'href="([^"]+\.xlsx)"', page)))
        read += 1
        if not files:
            pages[href] = pages.get(href, 0) + 1
            problems.append("%s: no .xlsx file on the page" % q)
            continue
        ctx["pause"]()
        try:
            labels = _totals(workbook(get(urllib.parse.urljoin(COURTS_BASE, files[0]), 20_000_000)))
        except Shape as exc:
            pages[href] = pages.get(href, 0) + 1
            problems.append("%s: %s" % (q, exc))
            continue
        quarters[q] = {"columns": labels}
    if not quarters:
        raise Shape("no F-2 quarter could be read; " + "; ".join(problems[:3]))
    def pick(q, *words):
        for label, value in (quarters.get(q) or {}).get("columns", []):
            l = label.lower()
            if all(w in l for w in words):
                return value
        return None
    last = max(quarters)
    rows = []
    for q in sorted(quarters):
        cols = quarters[q]["columns"]
        total = cols[0][1] if cols else None
        rows.append({"quarter": q, "total": total, "business_total": pick(q, "business") if pick(q, "business") != pick(q, "nonbusiness") else None,
                     "business_chapter_11": pick(q, "business", "11"), "nonbusiness_total": pick(q, "nonbusiness")})
    latest = rows[-1]
    a = next((r for r in rows if r["quarter"] == shift_quarter(last, -4)), {})
    yoy = pct(latest["total"], a.get("total"))
    flags = []
    if yoy is not None and yoy >= 20:
        flags.append({"level": "warn", "text": "US bankruptcy filings in the quarter to %s are up %s%% on the year" % (last, yoy)})
    head = "US bankruptcy filings, quarter to %s: %s total, %s%% on the year" % (last, latest["total"], yoy)
    return ({"headline": head, "as_of": last, "quarters": rows[-24:], "latest_columns": quarters[last]["columns"], "flags": flags, "problems": problems,
             "credit": "Source: Administrative Office of the US Courts, table F-2"}, {"quarters": quarters, "pages": pages})
