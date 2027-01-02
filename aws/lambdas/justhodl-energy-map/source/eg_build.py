"""Gas for the energy map (pure): EIA's list of US liquefaction (LNG export) plants by train, EIA's state-to-state pipeline capacity
each year since 1990, and LNG exports by month and by country (EIA open data)."""
from __future__ import annotations

from datetime import date, timedelta
import re

import er_build as R

RULES = 2  # bump to read EIA's files again at the next run

# where each export plant stands, by the nearest Census place (EIA's list gives the state only)
PLACE_HINTS = {"SABINE PASS": ("LA", "JOHNSON BAYOU|HACKBERRY|CAMERON"), "CAMERON": ("LA", "HACKBERRY"), "CALCASIEU PASS": ("LA", "CAMERON"),
               "PLAQUEMINES": ("LA", "PORT SULPHUR"), "CORPUS CHRISTI": ("TX", "CORPUS CHRISTI"), "FREEPORT": ("TX", "FREEPORT"),
               "ELBA ISLAND": ("GA", "SAVANNAH"), "COVE POINT": ("MD", "LUSBY"), "GOLDEN PASS": ("TX", "SABINE PASS|PORT ARTHUR"),
               "RIO GRANDE": ("TX", "BROWNSVILLE"), "PORT ARTHUR": ("TX", "PORT ARTHUR"), "KENAI": ("AK", "NIKISKI"),
               "LAKE CHARLES": ("LA", "LAKE CHARLES"), "DRIFTWOOD": ("LA", "CARLYSS"), "WOODSIDE LOUISIANA": ("LA", "CARLYSS"),
               "COMMONWEALTH": ("LA", "CAMERON"), "CP2": ("LA", "CAMERON"), "TEXAS LNG": ("TX", "BROWNSVILLE"), "DELFIN": ("LA", "CAMERON")}


def num(v):
    return R.num(v)


def xl_date(v):
    """an Excel day number (or a date text) -> YYYY-MM"""
    x = num(v)
    if x and 20000 < x < 80000:
        d = date(1899, 12, 30) + timedelta(days=int(x))
        return "%04d-%02d" % (d.year, d.month)
    m = re.search(r"(19|20)\d\d", str(v or ""))
    return m.group(0) + "-06" if m else None


def state_code(v):
    t = re.sub(r"\s+", " ", str(v or "").strip().upper())
    return R.STATES.get(t, t[:2])


def lng_trains(rows):
    """[{project, train, bcfd, mtpa, status, start, state, group}] from EIA's liquefaction capacity sheet"""
    out, head, group, project = [], None, "", ""
    for row in rows:
        cells = [c for c in (row or [])]
        texts = [str(c).strip() for c in cells if c not in (None, "")]
        if not texts:
            continue
        low = [str(c or "").lower() for c in cells]
        if head is None and any("project name" in x for x in low):
            head = {"project": next(i for i, x in enumerate(low) if "project name" in x),
                    "train": next((i for i, x in enumerate(low) if x.strip().startswith("train")), 1),
                    "bcfd": next((i for i, x in enumerate(low) if "baseload" in x), 2),
                    "status": next((i for i, x in enumerate(low) if "status" in x), 6),
                    "start": next((i for i, x in enumerate(low) if "in-service" in x or "in service" in x), 7),
                    "state": next((i for i, x in enumerate(low) if "location" in x or "state" in x), 9)}
            continue
        if len(texts) == 1 and num(texts[0]) is None:
            group = texts[0]
            continue
        if head is None or len(cells) <= head["bcfd"]:
            continue
        bcfd = num(cells[head["bcfd"]])
        if bcfd is None or bcfd <= 0 or bcfd > 5:
            continue
        name = str(cells[head["project"]] or "").strip() or project
        project = name
        g = lambda k: cells[head[k]] if len(cells) > head[k] else None  # noqa: E731
        out.append({"project": re.sub(r"\s+", " ", name), "train": str(g("train") or "").strip(), "bcfd": round(bcfd, 3),
                    "mtpa": round(num(cells[head["bcfd"] + 1]) or 0, 2) if len(cells) > head["bcfd"] + 1 else None,
                    "status": str(g("status") or group or "").strip(), "start": xl_date(g("start")),
                    "state": state_code(g("state")), "group": group})
    return out


NOT_YET = ("construction", "approved", "proposed", "planned", "pre-filing", "permit", "fid")


def operating(t, today=None):
    """running trains: commercial, in service or still being commissioned, never one that is not built yet"""
    s = (t["status"] or "").lower()
    if any(w in s for w in NOT_YET):
        return False
    if any(w in s for w in ("operat", "service", "commission", "complet", "existing", "lng production")):
        return True
    today = today or date.today().strftime("%Y-%m")
    return bool(t["start"] and t["start"] <= today)


def building(t):
    return "construction" in (t["status"] or "").lower()


def plants(trains):
    """[{project, state, trains, operating_bcfd, building_bcfd, first, last}] largest first"""
    agg = {}
    for t in trains:
        p = agg.setdefault(t["project"], {"project": t["project"], "state": t["state"], "trains": 0, "operating_bcfd": 0.0, "building_bcfd": 0.0,
                                          "first": None, "last": None})
        p["trains"] += 1
        if operating(t):
            p["operating_bcfd"] += t["bcfd"]
        elif building(t):
            p["building_bcfd"] += t["bcfd"]
        if t["start"]:
            p["first"] = min(p["first"] or t["start"], t["start"])
            p["last"] = max(p["last"] or t["start"], t["start"])
    out = list(agg.values())
    for p in out:
        p["operating_bcfd"], p["building_bcfd"] = round(p["operating_bcfd"], 2), round(p["building_bcfd"], 2)
    out.sort(key=lambda p: (-(p["operating_bcfd"] + p["building_bcfd"]), p["project"]))
    return out


def capacity_years(trains, today):
    """[[year, operating Bcf/d at year end, added that year, under construction due that year]] from 2016"""
    rows = []
    for y in range(2016, today.year + 5):
        end = "%d-12" % y
        op = sum(t["bcfd"] for t in trains if operating(t) and t["start"] and t["start"] <= end)
        add = sum(t["bcfd"] for t in trains if operating(t) and t["start"] and t["start"][:4] == str(y))
        due = sum(t["bcfd"] for t in trains if building(t) and t["start"] and t["start"][:4] == str(y))
        if y > today.year and not due:
            continue
        rows.append([y, round(op, 2), round(add, 2), round(due, 2)])
    return rows


def place_of(project, state, places):
    up = re.sub(r"[^A-Z0-9 ]", " ", str(project or "").upper())
    for key, (st, town) in PLACE_HINTS.items():
        if key in up and (not state or st == state or state not in R.STATES.values()):
            for one in town.split("|"):
                ll = R.locate(st, one, places)
                if ll:
                    return ll
    return None


def plant_points(plist, places, frame):
    out = []
    for p in plist:
        if p["state"] in R.OFF_MAP:
            continue
        ll = place_of(p["project"], p["state"], places)
        if not ll:
            continue
        x, y = frame.xy(ll[1], ll[0])
        out.append([x, y, round(p["operating_bcfd"] + p["building_bcfd"], 2), p["project"], p["state"], p["operating_bcfd"], p["building_bcfd"]])
    out.sort(key=lambda r: -r[2])
    return out


def pipes(rows):
    """{year: {(from state, to state): MMcf/d}} for links between two states, from EIA's state-to-state table"""
    head, out = None, {}
    for row in rows:
        low = [re.sub(r"[^a-z]", "", str(c or "").lower()) for c in (row or [])]
        if head is None and "year" in low and any(x.startswith("capacity") for x in low):
            head = {"year": low.index("year"), "from": low.index("statefrom"), "to": low.index("stateto"),
                    "cap": next(i for i, x in enumerate(low) if x.startswith("capacity"))}
            continue
        if head is None or not row or len(row) <= max(head.values()):
            continue
        y, cap = num(row[head["year"]]), num(row[head["cap"]])
        a = R.STATES.get(str(row[head["from"]] or "").strip().upper(), "")
        b = R.STATES.get(str(row[head["to"]] or "").strip().upper(), "")
        if not y or not cap or cap <= 0 or not a or not b or a == b:
            continue
        d = out.setdefault(int(y), {})
        d[(a, b)] = d.get((a, b), 0) + cap
    return out


def pipe_years(pp):
    """[[year, interstate capacity MMcf/d, links, change on the year]]"""
    rows, prev = [], None
    for y in sorted(pp):
        tot = round(sum(pp[y].values()))
        rows.append([y, tot, len(pp[y]), None if prev is None else tot - prev])
        prev = tot
    return rows


def pipe_links(pp, centers, n=70):
    """the largest links of the newest year as [[x1, y1, x2, y2, MMcf/d, from, to]] between state centers"""
    if not pp:
        return []
    y = max(pp)
    out = []
    for (a, b), cap in sorted(pp[y].items(), key=lambda kv: -kv[1])[:n]:
        if a in centers and b in centers:
            out.append([centers[a][0], centers[a][1], centers[b][0], centers[b][1], round(cap), a, b])
    return out


def state_flows(pp):
    """[[state, capacity in, capacity out, net]] newest year, most capacity first"""
    if not pp:
        return []
    y = max(pp)
    agg = {}
    for (a, b), cap in pp[y].items():
        agg.setdefault(a, [0, 0])[1] += cap
        agg.setdefault(b, [0, 0])[0] += cap
    return sorted([[s, round(v[0]), round(v[1]), round(v[0] - v[1])] for s, v in agg.items()], key=lambda r: -(r[1] + r[2]))


def centers(paths_frame_states, frame):
    """state centers on the map (mean of the outline's points), from the Census outline rings"""
    out = {}
    for st, rings in paths_frame_states.items():
        pts = [p for ring in rings for p in ring]
        if not pts:
            continue
        big = max(rings, key=len)
        lon = sum(p[0] for p in big) / len(big)
        lat = sum(p[1] for p in big) / len(big)
        out[st] = frame.xy(lon, lat)
    return out


NATIONS = {"EGY": "Egypt", "NLD": "Netherlands", "ITA": "Italy", "FRA": "France", "ESP": "Spain", "DEU": "Germany", "GBR": "United Kingdom",
           "TUR": "Turkey", "KOR": "South Korea", "JPN": "Japan", "IND": "India", "CHN": "China", "TWN": "Taiwan", "BEL": "Belgium", "POL": "Poland",
           "PRT": "Portugal", "GRC": "Greece", "HRV": "Croatia", "LTU": "Lithuania", "BRA": "Brazil", "ARG": "Argentina", "CHL": "Chile", "COL": "Colombia",
           "MEX": "Mexico", "PAN": "Panama", "DOM": "Dominican Republic", "JAM": "Jamaica", "PRI": "Puerto Rico", "BGD": "Bangladesh", "PAK": "Pakistan",
           "THA": "Thailand", "SGP": "Singapore", "PHL": "Philippines", "IDN": "Indonesia", "VNM": "Vietnam", "KWT": "Kuwait", "ARE": "United Arab Emirates",
           "JOR": "Jordan", "ISR": "Israel", "MLT": "Malta", "FIN": "Finland", "SWE": "Sweden", "NOR": "Norway", "DNK": "Denmark", "IRL": "Ireland",
           "CAN": "Canada", "AUS": "Australia", "MAR": "Morocco", "SEN": "Senegal", "GIB": "Gibraltar", "CYP": "Cyprus", "ALB": "Albania", "URY": "Uruguay",
           "BHS": "Bahamas", "HTI": "Haiti", "SLV": "El Salvador", "NIC": "Nicaragua", "GTM": "Guatemala", "HND": "Honduras", "CRI": "Costa Rica"}
NOT_A_NATION = ("NA", "U.S.", "US", "USA", "TOTAL", "WORLD", "")


def exports(rows):
    """(months [[YYYY-MM, Bcf]], by country over the last 12 months [[country, Bcf]]) from EIA LNG export rows (MMcf)"""
    tot, by = {}, {}
    for r in rows:
        if str(r.get("units") or "").upper() != "MMCF" or r.get("value") in (None, ""):
            continue
        v = num(r.get("value"))
        if v is None:
            continue
        p = r.get("period")
        area = str(r.get("duoarea") or "")
        if area == "NUS-Z00":
            tot[p] = tot.get(p, 0) + v
        else:
            name = str(r.get("area-name") or "").strip()
            if name.upper() in NOT_A_NATION:
                continue
            name = NATIONS.get(name.upper(), name.title() if len(name) > 3 else name)
            by.setdefault(p, {})[name] = by.get(p, {}).get(name, 0) + v
    months = [[p, round(tot[p] / 1000, 1)] for p in sorted(tot)]
    last = sorted(by)[-12:]
    c = {}
    for p in last:
        for k, v in by[p].items():
            c[k] = c.get(k, 0) + v
    return months, [[k, round(v / 1000, 1)] for k, v in sorted(c.items(), key=lambda kv: -kv[1]) if v > 0][:25]


def read_line(g):
    if not g:
        return ""
    bits = []
    if g.get("operating_bcfd"):
        bits.append("US plants can liquefy %.1f billion cubic feet of gas a day for export" % g["operating_bcfd"])
    if g.get("building_bcfd"):
        bits.append("%.1f more are being built" % g["building_bcfd"])
    m = g.get("exports_months") or []
    if len(m) >= 13:
        a, b = sum(x[1] for x in m[-12:]), sum(x[1] for x in m[-24:-12]) if len(m) >= 24 else None
        bits.append("exports in the last 12 months: %.0f billion cubic feet%s" % (a, (" (%+.0f%% on the year before)" % (100.0 * (a / b - 1))) if b else ""))
    py = g.get("pipe_years") or []
    if py:
        bits.append("pipeline capacity across state lines adds up to %.0f billion cubic feet a day in %d (%.0f in %d)" % (py[-1][1] / 1000, py[-1][0], py[0][1] / 1000, py[0][0]))
    return "; ".join(bits) + "."
