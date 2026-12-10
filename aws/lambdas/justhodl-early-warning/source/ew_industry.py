"""Industry readings: which industries are starting to boom or turn: new business applications, Japan's machinery
orders, private capital raising (Form D) and the world's oil flows (JODI)."""
import csv
import io
import re
import urllib.parse
import zipfile

from ew_common import Refused, Shape, month_key, number, pct, rolling_yoy, shift_month, workbook, zscore

BFS = "https://www.census.gov/econ/bfs/csv/bfs_monthly.csv"
SECTORS = {"TOTAL": "All industries", "11": "Agriculture", "21": "Mining, oil and gas", "22": "Utilities", "23": "Construction",
           "MNF": "Manufacturing", "42": "Wholesale trade", "RET": "Retail trade", "TW": "Transportation and warehousing",
           "51": "Information (software, media, telecom)", "52": "Finance and insurance", "53": "Real estate",
           "54": "Professional, scientific and technical services", "55": "Management of companies", "56": "Administrative and support",
           "61": "Educational services", "62": "Health care and social assistance", "71": "Arts and entertainment",
           "72": "Accommodation and food", "81": "Other services", "NONAICS": "No industry given"}
MONTH_COLS = ["jan", "feb", "mar", "apr", "may", "jun", "jul", "aug", "sep", "oct", "nov", "dec"]

ESRI_INDEX = "https://www.esri.cao.go.jp/en/stat/juchu/juchu-e.html"
ESRI_SECTORS = ["total", "total_ex_ships", "overseas", "government", "private", "private_ex_ships", "core_private_ex_volatile",
                "manufacturing", "non_manufacturing", "non_manufacturing_ex_ships", "non_manufacturing_ex_volatile", "agencies", "domestic"]
ESRI_TYPE_NAMES = {"boilers_power_units": "boilers and power units", "heavy_electrical": "heavy electrical machinery",
                   "electronic_communication": "electronic and communication equipment", "industrial_machinery": "industrial machinery",
                   "machine_tools": "machine tools", "rolling_stock": "rolling stock", "motor_vehicles": "large motor vehicles",
                   "aircraft": "aircraft", "ships": "ships", "total": "all machinery"}
ESRI_TYPES = ["boilers_power_units", "heavy_electrical", "electronic_communication", "industrial_machinery", "machine_tools",
              "rolling_stock", "motor_vehicles", "aircraft", "ships", "total"]

FORMD_PREFIX = "sec-datasets/raw/formd/"
JODI = "https://www.jodidata.org/_resources/files/downloads/oil-data/annual-csv/primary/%s.csv"
JODI_FLOWS = {"INDPROD": "production_kbd", "TOTEXPSB": "exports_kbd", "TOTIMPSB": "imports_kbd", "REFINOBS": "refinery_intake_kbd",
              "CLOSTLV": "closing_stocks_kbbl", "STOCKCH": "stock_change_kbbl"}
JODI_WATCH = {"SA": "Saudi Arabia", "RU": "Russia", "US": "United States", "IQ": "Iraq", "AE": "UAE", "CA": "Canada", "BR": "Brazil",
              "KW": "Kuwait", "IR": "Iran", "NO": "Norway", "KZ": "Kazakhstan", "NG": "Nigeria", "MX": "Mexico", "CN": "China",
              "IN": "India", "JP": "Japan", "KR": "Korea"}


def business_formation(get, held, ctx):
    """US Census business applications by industry: high-propensity applications (likely employers) lead hiring by about 18 months."""
    text = get(BFS, 40_000_000).decode("utf-8", "replace")
    rows = csv.DictReader(io.StringIO(text))
    if not rows.fieldnames or "naics_sector" not in rows.fieldnames:
        raise Shape("the Census file has no naics_sector column")
    data = {}
    for r in rows:
        if r.get("sa") != "A" or r.get("geo") != "US" or r.get("series") not in ("BA_BA", "BA_HBA", "BA_WBA"):
            continue
        raw = (r.get("naics_sector") or "").strip()
        sector = raw[5:] if raw.startswith("NAICS") else (raw or "?")
        for i, col in enumerate(MONTH_COLS):
            v = number(r.get(col))
            if v is not None:
                data.setdefault(sector, {}).setdefault(r["series"], {})[month_key(r["year"], i + 1)] = v
    if "TOTAL" not in data:
        raise Shape("no national total in the Census file")
    latest = max(data["TOTAL"]["BA_HBA"])
    table, flags = [], []
    for sector, series in data.items():
        hba = series.get("BA_HBA") or {}
        if latest not in hba:
            continue
        yoy = rolling_yoy(hba)
        hist = [yoy[k] for k in sorted(yoy) if k < latest]
        entry = {"sector": sector, "name": SECTORS.get(sector, sector), "high_propensity": hba[latest],
                 "high_propensity_3m_yoy_pct": yoy.get(latest), "z": zscore(yoy.get(latest), hist[-120:]),
                 "all_applications_3m_yoy_pct": rolling_yoy(series.get("BA_BA") or {}).get(latest),
                 "with_planned_wages_3m_yoy_pct": rolling_yoy(series.get("BA_WBA") or {}).get(latest),
                 "history": [[k, hba[k]] for k in sorted(hba)[-60:]]}
        table.append(entry)
    table.sort(key=lambda e: -(e["high_propensity_3m_yoy_pct"] if e["high_propensity_3m_yoy_pct"] is not None else -999))
    total = next(e for e in table if e["sector"] == "TOTAL")
    rising = [e for e in table if e["sector"] not in ("TOTAL", "NONAICS") and (e["high_propensity_3m_yoy_pct"] or 0) >= 15 and (e["z"] or 0) >= 1.5]
    for e in rising[:5]:
        flags.append({"level": "boom", "text": "%s: likely-employer business applications up %s%% on the year (unusually fast, z %s)" % (e["name"], e["high_propensity_3m_yoy_pct"], e["z"])})
    if (total["high_propensity_3m_yoy_pct"] or 0) <= -10:
        flags.append({"level": "warn", "text": "Likely-employer business applications are down %s%% on the year across the US" % abs(total["high_propensity_3m_yoy_pct"])})
    head = "US likely-employer business applications, %s: %s%% on the year (3 months); fastest: %s" % (
        latest, total["high_propensity_3m_yoy_pct"], ", ".join(["%s %s%%" % (e["name"], e["high_propensity_3m_yoy_pct"]) for e in table if e["sector"] not in ("TOTAL", "NONAICS")][:3]))
    return {"headline": head, "as_of": latest, "sectors": table, "flags": flags,
            "credit": "Source: US Census Bureau, Business Formation Statistics"}, {}


def _sheet(sheets, *words):
    for name, rows in sheets.items():
        if all(w in name for w in words) and "四半期" not in name:
            return rows
    raise Shape("no sheet named with %s" % "+".join(words))


def _monthly(rows, names):
    out = {}
    for r in rows:
        if len(r) < 3 + len(names) or not re.fullmatch(r"(19|20)\d\d", str(r[1]).strip()) or not str(r[2]).strip().isdigit():
            continue
        out[month_key(r[1], r[2])] = {n: number(r[3 + i]) for i, n in enumerate(names)}
    if len(out) < 24:
        raise Shape("fewer than 24 months in a machinery-orders sheet")
    return out


def machinery_orders(get, held, ctx):
    """Japan's machinery orders (Cabinet Office): core private orders lead capital spending by about six months; overseas
    orders track the world's capex cycle; orders by machine type show which industry is buying."""
    page = get(ESRI_INDEX).decode("utf-8", "replace")
    books = sorted(set(re.findall(r'href="([^"]*chouki-[12]\.xlsx)"', page)))
    if len(books) < 2:
        raise Shape("the index no longer links the two long-series workbooks")
    if held.get("books") == books and held.get("sa"):
        sa, kinds = held["sa"], held["kinds"]
    else:
        get_book = lambda href: workbook(get(urllib.parse.urljoin(ESRI_INDEX, href), 30_000_000))
        first = get_book(next(b for b in books if b.endswith("chouki-1.xlsx")))
        ctx["pause"]()
        second = get_book(next(b for b in books if b.endswith("chouki-2.xlsx")))
        sa = _monthly(_sheet(first, "季調", "月次"), ESRI_SECTORS)
        kinds = _monthly(_sheet(second, "大分類", "月次"), ESRI_TYPES)
    last = max(sa)
    def col(table, name):
        return {k: v[name] for k, v in table.items() if v.get(name) is not None}
    core, overseas = col(sa, "core_private_ex_volatile"), col(sa, "overseas")
    three = lambda s, k: None if any(shift_month(k, -i) not in s for i in range(3)) else sum(s[shift_month(k, -i)] for i in range(3))
    out = {}
    for name in ESRI_SECTORS:
        s = col(sa, name)
        if last not in s:
            continue
        yo = rolling_yoy(s)
        out[name] = {"jpy_bn": round(s[last] / 1000, 1), "mom_pct": pct(s[last], s.get(shift_month(last, -1))),
                     "3m_vs_prior_3m_pct": pct(three(s, last), three(s, shift_month(last, -3))), "3m_yoy_pct": yo.get(last),
                     "z": zscore(yo.get(last), [yo[k] for k in sorted(yo) if k < last][-120:])}
    lk = max(kinds)
    by_type = {}
    for name in ESRI_TYPES:
        s = col(kinds, name)
        yo = rolling_yoy(s)
        if lk in yo:
            by_type[name] = {"3m_yoy_pct": yo[lk], "z": zscore(yo[lk], [yo[k] for k in sorted(yo) if k < lk][-120:])}
    flags = []
    c = out.get("core_private_ex_volatile") or {}
    if (c.get("3m_yoy_pct") or 0) >= 10:
        flags.append({"level": "boom", "text": "Japan's core machinery orders are up %s%% on the year: a capital-spending upswing about six months out" % c["3m_yoy_pct"]})
    elif c.get("3m_yoy_pct") is not None and c["3m_yoy_pct"] <= -10:
        flags.append({"level": "warn", "text": "Japan's core machinery orders are down %s%% on the year" % abs(c["3m_yoy_pct"])})
    o = out.get("overseas") or {}
    if (o.get("3m_yoy_pct") or 0) >= 15:
        flags.append({"level": "boom", "text": "Overseas orders for Japanese machinery are up %s%% on the year: the world's capex cycle is turning up" % o["3m_yoy_pct"]})
    elif o.get("3m_yoy_pct") is not None and o["3m_yoy_pct"] <= -15:
        flags.append({"level": "warn", "text": "Overseas orders for Japanese machinery are down %s%% on the year" % abs(o["3m_yoy_pct"])})
    for name, e in by_type.items():
        if name != "total" and (e["z"] or 0) >= 2 and (e["3m_yoy_pct"] or 0) >= 20:
            flags.append({"level": "boom", "text": "Japanese orders for %s are up %s%% on the year (unusually fast)" % (ESRI_TYPE_NAMES[name], e["3m_yoy_pct"])})
    head = "Japan machinery orders, %s: core private %s%% on the year (3 months), overseas %s%%" % (last, c.get("3m_yoy_pct"), o.get("3m_yoy_pct"))
    history = {k: {"core": sa[k].get("core_private_ex_volatile"), "overseas": sa[k].get("overseas")} for k in sorted(sa)[-60:]}
    return ({"headline": head, "as_of": last, "series": out, "by_machine_type": by_type, "by_type_month": lk, "history_jpy_mn": history,
             "flags": flags, "credit": "Source: Economic and Social Research Institute, Cabinet Office, Government of Japan (Machinery Orders)"},
            {"books": books, "sa": sa, "kinds": kinds})


def _tsv(z, word):
    name = next((n for n in z.namelist() if word in n.upper() and n.lower().endswith(".tsv")), None)
    if not name:
        raise Shape("no %s table in a Form D zip" % word)
    return csv.DictReader(io.StringIO(z.read(name).decode("utf-8", "replace")), delimiter="\t")


def form_d(get, held, ctx):
    """Private capital raising by industry from SEC Form D notices, read from the system's own SEC bank (no new requests)."""
    s3, bucket = ctx["s3"], ctx["bucket"]
    keys, token = [], None
    while True:
        kw = {"Bucket": bucket, "Prefix": FORMD_PREFIX}
        if token:
            kw["ContinuationToken"] = token
        page = s3.list_objects_v2(**kw)
        keys += page.get("Contents") or []
        token = page.get("NextContinuationToken")
        if not token:
            break
    pick = {}
    for k in keys:
        m = re.search(r"(\d{4})q([1-4])_d(?:_\d+)?\.zip$", k["Key"])
        if m:
            q = "%s-Q%s" % m.groups()
            if q not in pick or k["LastModified"] > pick[q]["LastModified"]:
                pick[q] = k
    if not pick:
        raise Shape("no Form D quarters in the SEC bank")
    quarters = dict(held.get("quarters") or {})
    done = 0
    for q in sorted(pick, reverse=True):
        tag = pick[q].get("ETag") or str(pick[q]["Size"])
        if (quarters.get(q) or {}).get("tag") == tag or done >= 30 or ctx["late"]():
            continue
        z = zipfile.ZipFile(io.BytesIO(s3.get_object(Bucket=bucket, Key=pick[q]["Key"])["Body"].read()))
        new = {r.get("ACCESSIONNUMBER") for r in _tsv(z, "FORMDSUBMISSION") if (r.get("SUBMISSIONTYPE") or "").strip() == "D"}
        by = {}
        for r in _tsv(z, "OFFERING"):
            if r.get("ACCESSIONNUMBER") not in new:
                continue
            ind = (r.get("INDUSTRYGROUPTYPE") or "Unknown").strip() or "Unknown"
            e = by.setdefault(ind, {"new_notices": 0, "amount_sold_usd_mn": 0.0})
            e["new_notices"] += 1
            e["amount_sold_usd_mn"] += (number(r.get("TOTALAMOUNTSOLD")) or 0) / 1e6
        quarters[q] = {"tag": tag, "by_industry": {k: {"new_notices": v["new_notices"], "amount_sold_usd_mn": round(v["amount_sold_usd_mn"], 1)} for k, v in by.items()}}
        done += 1
    full = sorted(q for q in quarters if (quarters[q].get("by_industry") or {}))
    if not full:
        raise Shape("no Form D quarter could be read")
    last = full[-1]
    year_ago = "%d-Q%s" % (int(last[:4]) - 1, last[-1])
    rows, flags = [], []
    for ind, e in quarters[last]["by_industry"].items():
        before = (quarters.get(year_ago) or {}).get("by_industry", {}).get(ind) or {}
        hist = []
        for q in full[:-1]:
            prev = "%d-Q%s" % (int(q[:4]) - 1, q[-1])
            a = quarters[q]["by_industry"].get(ind, {}).get("new_notices")
            b = (quarters.get(prev) or {}).get("by_industry", {}).get(ind, {}).get("new_notices")
            hist.append(pct(a, b))
        y = pct(e["new_notices"], before.get("new_notices"))
        rows.append({"industry": ind, "new_notices": e["new_notices"], "amount_sold_usd_mn": e["amount_sold_usd_mn"],
                     "new_notices_yoy_pct": y, "amount_sold_yoy_pct": pct(e["amount_sold_usd_mn"], before.get("amount_sold_usd_mn")),
                     "z": zscore(y, hist[-40:])})
    rows.sort(key=lambda r: -r["new_notices"])
    for r in sorted(rows, key=lambda r: -(r["new_notices_yoy_pct"] or -999)):
        if r["new_notices"] >= 50 and (r["new_notices_yoy_pct"] or 0) >= 30 and (r["z"] or 0) >= 1.5 and len(flags) < 5:
            flags.append({"level": "boom", "text": "Private raises in %s: %d new Form D notices in %s, up %s%% on the year" % (r["industry"], r["new_notices"], last, r["new_notices_yoy_pct"])})
    total = sum(r["new_notices"] for r in rows)
    total_before = sum(v.get("new_notices", 0) for v in ((quarters.get(year_ago) or {}).get("by_industry") or {}).values())
    head = "Form D, %s: %d new private-offering notices (%s%% on the year); fastest-growing: %s" % (
        last, total, pct(total, total_before), ", ".join(["%s %s%%" % (r["industry"], r["new_notices_yoy_pct"]) for r in sorted(rows, key=lambda r: -(r["new_notices_yoy_pct"] or -999)) if r["new_notices"] >= 50][:3]))
    timeline = {q: sum(v.get("new_notices", 0) for v in quarters[q]["by_industry"].values()) for q in full[-40:]}
    return ({"headline": head, "as_of": last, "industries": rows, "new_notices_by_quarter": timeline, "quarters_read_this_run": done,
             "note": "The newest quarter in the bank may still be filling.", "flags": flags,
             "credit": "Source: SEC Form D data sets, from JustHodl's SEC bank"}, {"quarters": quarters})


def jodi_oil(get, held, ctx):
    """JODI oil: crude production, exports, imports and stocks by country, about two months behind."""
    kept = held.get("kept") or {}
    years = list(held.get("years") or [])
    now = ctx["now"]
    wanted = [("primaryyear%d" % now.year, str(now.year))]
    if now.month <= 3:
        wanted.append(("primaryyear%d" % (now.year - 1), str(now.year - 1)))
    for y in range(now.year - 1, now.year - 11, -1):
        if str(y) not in years and len(wanted) < 4:
            wanted.append((str(y), str(y)))
    for name, year in wanted:
        try:
            text = get(JODI % name, 60_000_000).decode("utf-8", "replace")
        except Refused:
            if not name.startswith("primaryyear") and year not in years:
                years.append(year)          # a year the database does not hold: not asked again
            continue
        rows = csv.DictReader(io.StringIO(text))
        if not rows.fieldnames or "OBS_VALUE" not in rows.fieldnames:
            raise Shape("a JODI file has no OBS_VALUE column")
        for r in rows:
            flow = JODI_FLOWS.get(r.get("FLOW_BREAKDOWN"))
            unit = r.get("UNIT_MEASURE")
            if r.get("ENERGY_PRODUCT") != "CRUDEOIL" or not flow or unit != ("KBBL" if flow.endswith("kbbl") else "KBD"):
                continue
            v = number(r.get("OBS_VALUE"))
            if v is not None:
                kept.setdefault(r["REF_AREA"], {}).setdefault(flow, {})[r["TIME_PERIOD"]] = v
        if not name.startswith("primaryyear") and year not in years:
            years.append(year)
        ctx["pause"]()
    if not kept:
        raise Shape("no crude rows in the JODI files")
    months = sorted({m for a in kept.values() for m in (a.get("production_kbd") or {})})
    last = None
    for m in reversed(months):
        if sum(1 for a in kept.values() if m in (a.get("production_kbd") or {})) >= 40:
            last = m
            break
    last = last or months[-1]
    year_ago = shift_month(last, -12)
    def matched(flow, areas=None):
        a_now = a_then = 0.0
        n = 0
        for area, f in kept.items():
            if areas and area not in areas:
                continue
            s = f.get(flow) or {}
            if last in s and year_ago in s:
                a_now += s[last]
                a_then += s[year_ago]
                n += 1
        return {"now_kbd": round(a_now), "year_ago_kbd": round(a_then), "yoy_pct": pct(a_now, a_then), "countries": n}
    countries = {}
    for code, name in JODI_WATCH.items():
        f = kept.get(code) or {}
        entry = {"name": name}
        for flow in ("production_kbd", "exports_kbd", "imports_kbd", "closing_stocks_kbbl"):
            s = f.get(flow) or {}
            m = max((k for k in s if k <= last), default=None)
            if m:
                entry[flow] = {"month": m, "value": s[m], "yoy_pct": pct(s[m], s.get(shift_month(m, -12)))}
        countries[code] = entry
    world = {"production": matched("production_kbd"), "exports": matched("exports_kbd"),
             "asian_buyers_imports": matched("imports_kbd", {"CN", "IN", "JP", "KR"})}
    flags = []
    if (world["asian_buyers_imports"]["yoy_pct"] or 0) <= -8:
        flags.append({"level": "warn", "text": "China, India, Japan and Korea imported %s%% less crude than a year earlier (%s)" % (abs(world["asian_buyers_imports"]["yoy_pct"]), last)})
    if (world["exports"]["yoy_pct"] or 0) <= -8:
        flags.append({"level": "warn", "text": "Crude exports from reporting countries are down %s%% on the year (%s): supply is tightening" % (abs(world["exports"]["yoy_pct"]), last)})
    head = "JODI crude, %s: reporting producers %s%% on the year, exports %s%%, Asian buyers' imports %s%%" % (
        last, world["production"]["yoy_pct"], world["exports"]["yoy_pct"], world["asian_buyers_imports"]["yoy_pct"])
    trimmed = {a: {f: {m: v for m, v in s.items() if m >= "%d-01" % (now.year - 11)} for f, s in fl.items()} for a, fl in kept.items()}
    return ({"headline": head, "as_of": last, "matched_country_totals": world, "countries": countries, "flags": flags,
             "years_held": sorted(years), "credit": "Source: JODI Oil World Database (jodidata.org)"},
            {"kept": trimmed, "years": years})
