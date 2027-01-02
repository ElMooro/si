"""Refineries for the energy map (pure): EIA's Refinery Capacity Report (form EIA-820, every operable US refinery on January 1 of
each year since 1994) read from its long table, placed by its city through the Census places gazetteer."""
from __future__ import annotations

import re

STATES = {"ALABAMA": "AL", "ALASKA": "AK", "ARIZONA": "AZ", "ARKANSAS": "AR", "CALIFORNIA": "CA", "COLORADO": "CO", "CONNECTICUT": "CT",
          "DELAWARE": "DE", "DISTRICT OF COLUMBIA": "DC", "FLORIDA": "FL", "GEORGIA": "GA", "HAWAII": "HI", "IDAHO": "ID", "ILLINOIS": "IL",
          "INDIANA": "IN", "IOWA": "IA", "KANSAS": "KS", "KENTUCKY": "KY", "LOUISIANA": "LA", "MAINE": "ME", "MARYLAND": "MD",
          "MASSACHUSETTS": "MA", "MICHIGAN": "MI", "MINNESOTA": "MN", "MISSISSIPPI": "MS", "MISSOURI": "MO", "MONTANA": "MT", "NEBRASKA": "NE",
          "NEVADA": "NV", "NEW HAMPSHIRE": "NH", "NEW JERSEY": "NJ", "NEW MEXICO": "NM", "NEW YORK": "NY", "NORTH CAROLINA": "NC",
          "NORTH DAKOTA": "ND", "OHIO": "OH", "OKLAHOMA": "OK", "OREGON": "OR", "PENNSYLVANIA": "PA", "RHODE ISLAND": "RI",
          "SOUTH CAROLINA": "SC", "SOUTH DAKOTA": "SD", "TENNESSEE": "TN", "TEXAS": "TX", "UTAH": "UT", "VERMONT": "VT", "VIRGINIA": "VA",
          "WASHINGTON": "WA", "WEST VIRGINIA": "WV", "WISCONSIN": "WI", "WYOMING": "WY", "PUERTO RICO": "PR", "VIRGIN ISLANDS": "VI",
          "GUAM": "GU"}
OFF_MAP = ("AK", "HI", "PR", "VI", "GU")
# owners that are S&P 500 companies, by how their refining arms are named in EIA's list; a ticker is shown only while it is a member
# (used for the newest year only: Tesoro and the old Andeavor sites belong to Marathon Petroleum, Premcor, Diamond Shamrock and Ultramar
# to Valero, as both companies file)
OWNERS = [("EXXON", "XOM"), ("CHEVRON", "CVX"), ("MARATHON PETROLEUM", "MPC"), ("TESORO", "MPC"), ("ANDEAVOR", "MPC"), ("VALERO", "VLO"),
          ("PREMCOR", "VLO"), ("DIAMOND SHAMROCK", "VLO"), ("ULTRAMAR", "VLO"), ("PHILLIPS 66", "PSX"), ("CONOCOPHILLIPS", "COP"),
          ("HF SINCLAIR", "DINO"), ("HOLLY", "DINO"), ("SINCLAIR", "DINO")]
SITE_WORDS = re.compile(r"\b(EAST|WEST|NORTH|SOUTH|REFINERY|ASPHALT PLANT|PLANT|BAY|WORKS)\b")
SUFFIX = re.compile(r"\b(INC|INCORPORATED|CORP|CORPORATION|CO|COMPANY|LLC|L L C|LP|L P|LTD|LIMITED|USA|US|THE)\b\.?")
LSAD = ("city and borough", "consolidated government", "unified government", "metro government", "urban county", "municipality",
        "borough", "city", "town", "village", "township", "CDP", "comunidad", "zona urbana")


def num(v):
    try:
        x = float(str(v).replace(",", "").strip())
    except (TypeError, ValueError):
        return None
    return x if x == x else None


def norm_place(s):
    s = re.sub(r"\(.*?\)", " ", str(s or "").upper())
    s = s.replace("&", " AND ")
    s = re.sub(r"\bSAINT\b", "ST", s)
    s = re.sub(r"\bFORT\b", "FT", s)
    s = re.sub(r"\bMOUNT\b", "MT", s)
    s = re.sub(r"[^A-Z0-9 ]", " ", s)
    s = re.sub(r"\bST\b\s*", "ST ", s)
    return re.sub(r"\s+", " ", s).strip()


def place_name(name):
    """Census place NAME without its kind ("Port Arthur city" -> "PORT ARTHUR")"""
    s = str(name or "").strip()
    for w in LSAD:
        if s.endswith(" " + w):
            s = s[: -len(w) - 1]
            break
    return norm_place(s)


def gazetteer(text):
    """{"TX|PORT ARTHUR": [lat, lon]} from the Census places gazetteer (tab separated, header first)"""
    out = {}
    lines = text.splitlines()
    if not lines:
        return out
    head = [h.strip() for h in lines[0].split("\t")]
    try:
        i_st, i_nm, i_lat, i_lon = head.index("USPS"), head.index("NAME"), head.index("INTPTLAT"), head.index("INTPTLONG")
    except ValueError:
        return out
    for ln in lines[1:]:
        c = ln.split("\t")
        if len(c) <= max(i_st, i_nm, i_lat, i_lon):
            continue
        lat, lon = num(c[i_lat]), num(c[i_lon])
        if lat is None or lon is None:
            continue
        out.setdefault("%s|%s" % (c[i_st].strip(), place_name(c[i_nm])), [round(lat, 4), round(lon, 4)])
    return out


def locate(st, site, places):
    """[lat, lon] of a refinery's city, or None"""
    k = norm_place(site)
    if not k:
        return None
    bare = re.sub(r"\s+", " ", SITE_WORDS.sub(" ", k)).strip()      # "CORPUS CHRISTI WEST" -> "CORPUS CHRISTI"
    for cand in (k, re.sub(r" CITY$", "", k), k + " CITY", bare, bare + " CITY"):
        if cand and "%s|%s" % (st, cand) in places:
            return places["%s|%s" % (st, cand)]
    return None


def columns(head):
    h = [re.sub(r"[^A-Z]", "", str(x or "").upper()) for x in head]

    def find(*words):
        for w in words:
            for i, x in enumerate(h):
                if x.startswith(w):
                    return i
        return None
    c = {"company": find("COMPANYNAME", "COMPANY", "CORPORATION"), "state": find("STATE"), "site": find("SITE", "CITY"),
         "padd": find("PADD"), "product": find("PRODUCT"), "supply": find("SUPPLY"), "qty": find("QUANTITY", "QTY")}
    return c if all(v is not None for k, v in c.items() if k != "padd") else None


def refineries(table):
    """{"company|state|site": {...crude capacity in barrels per calendar day}} from EIA's long table (one row per figure). A refinery
    gives its operable crude distillation capacity twice, per calendar day and per stream day: the smaller is per calendar day."""
    head_at, cols = None, None
    for i, row in enumerate(table[:30]):
        cols = columns(row or [])
        if cols:
            head_at = i
            break
    if cols is None:
        return {}
    out = {}
    for row in table[head_at + 1:]:
        if not row or len(row) <= max(v for v in cols.values() if v is not None):
            continue
        supply = str(row[cols["supply"]] or "").upper()
        product = str(row[cols["product"]] or "").upper()
        if "ATMOSPHERIC CRUDE" not in supply:
            continue
        kind = "total" if "TOTAL OPERABLE" in product else "operating" if product.startswith("OPERATING CAP") else "idle" if product.startswith("IDLE CAP") else None
        if kind is None:
            continue
        q = num(row[cols["qty"]])
        if q is None:
            continue
        state = STATES.get(str(row[cols["state"]] or "").strip().upper(), str(row[cols["state"]] or "").strip().upper()[:2])
        company = re.sub(r"\s+", " ", str(row[cols["company"]] or "").strip().upper())
        site = re.sub(r"\s+", " ", str(row[cols["site"]] or "").strip().upper())
        key = "%s|%s|%s" % (company, state, site)
        r = out.setdefault(key, {"company": company, "state": state, "site": site, "padd": str(row[cols["padd"]] or "").strip()[:1] if cols["padd"] is not None else "",
                                 "total": [], "operating": [], "idle": []})
        r[kind].append(q)
    for r in out.values():
        for kind in ("total", "operating", "idle"):
            r[kind] = round(min(r[kind])) if r[kind] else 0
    return {k: v for k, v in out.items() if v["total"] > 0 or v["operating"] > 0}


def company_name(c):
    s = SUFFIX.sub(" ", str(c or "").upper().replace(",", " ").replace(".", " "))
    return re.sub(r"\s+", " ", s).strip().title()


def ticker_of(company, members):
    """the S&P 500 owner's ticker; with no usable members list (under 400 names) the owner map alone decides"""
    c = str(company or "").upper()
    for word, tk in OWNERS:
        if c.startswith(word) and (tk in members or len(members) < 400):
            return tk
    return ""


def compact(refs):
    """[[company, state, site, padd, total, operating, idle]] sorted biggest first (the bank's form)"""
    rows = [[r["company"], r["state"], r["site"], r["padd"], r["total"], r["operating"], r["idle"]] for r in refs.values()]
    rows.sort(key=lambda x: (-x[4], x[0]))
    return rows


def site_key(row):
    return "%s|%s" % (row[1], norm_place(row[2]))


def history(years):
    """[[year, refineries, total b/d, operating b/d, change b/d on the year before]] from {year: compact rows}"""
    out, prev = [], None
    for y in sorted(years, key=int):
        rows = years[y]
        tot = sum(r[4] for r in rows)
        out.append([int(y), len(rows), tot, sum(r[5] for r in rows), None if prev is None else tot - prev])
        prev = tot
    return out


def changes(rows, before):
    """refineries gone or new since the year before, by city (owners change names, cities don't)"""
    now = {site_key(r): r for r in rows}
    old = {site_key(r): r for r in before}
    gone = [[company_name(r[0]), r[1], r[2], r[4]] for k, r in old.items() if k not in now]
    new = [[company_name(r[0]), r[1], r[2], r[4]] for k, r in now.items() if k not in old]
    moved = []
    for k, r in now.items():
        if k in old and abs(r[4] - old[k][4]) >= 15000:
            moved.append([company_name(r[0]), r[1], r[2], r[4], r[4] - old[k][4]])
    return {"closed": sorted(gone, key=lambda x: -x[3]), "opened": sorted(new, key=lambda x: -x[3]),
            "changed": sorted(moved, key=lambda x: -abs(x[4]))}


def by_padd(rows):
    names = {"1": "East Coast", "2": "Midwest", "3": "Gulf Coast", "4": "Rocky Mountain", "5": "West Coast"}
    agg = {}
    for r in rows:
        a = agg.setdefault(r[3] or "?", [0, 0])
        a[0] += 1
        a[1] += r[4]
    return [[p, names.get(p, "Other"), v[0], v[1]] for p, v in sorted(agg.items(), key=lambda kv: -kv[1][1])]


def by_company(rows, members):
    agg = {}
    for r in rows:
        tk = ticker_of(r[0], members)
        name = {"XOM": "ExxonMobil", "CVX": "Chevron", "MPC": "Marathon Petroleum", "VLO": "Valero", "PSX": "Phillips 66",
                "COP": "ConocoPhillips", "DINO": "HF Sinclair"}.get(tk) or company_name(r[0])
        a = agg.setdefault(name, [name, tk, 0, 0])
        a[2] += 1
        a[3] += r[4]
    return sorted(agg.values(), key=lambda x: -x[3])


def points(rows, places, frame, members):
    """[[x, y, b/d, company, site, state, ticker]] for refineries placed on the lower-48 map, biggest first; and the unplaced count"""
    out, miss = [], []
    for r in rows:
        if r[1] in OFF_MAP or r[4] <= 0:
            continue
        ll = locate(r[1], r[2], places)
        if not ll:
            miss.append("%s, %s" % (r[2], r[1]))
            continue
        x, y = frame.xy(ll[1], ll[0])
        out.append([x, y, r[4], company_name(r[0]), r[2].title(), r[1], ticker_of(r[0], members)])
    out.sort(key=lambda p: -p[2])
    return out, miss


def read_line(ref):
    if not ref or not ref.get("count"):
        return ""
    bits = ["%d US refineries can run %.2f million barrels of crude a day (January %d)" % (ref["count"], ref["total_bpd"] / 1e6, ref["year"])]
    h = ref.get("history") or []
    if len(h) >= 2 and h[-1][4] is not None:
        bits.append("%s%.0f thousand on the year before" % ("+" if h[-1][4] >= 0 else "", h[-1][4] / 1000))
    first = next((r for r in h if r[0] <= 1996), h[0] if h else None)
    if first and first[0] != ref["year"]:
        bits.append("%d refineries in %d" % (first[1], first[0]))
    c = ref.get("changes") or {}
    if c.get("closed"):
        bits.append("closed since a year earlier: %s" % ", ".join("%s (%s)" % (r[2].title(), r[1]) for r in c["closed"][:3]))
    return "; ".join(bits) + "."
