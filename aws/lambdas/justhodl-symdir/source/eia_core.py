"""eia_core - pure rules that turn banked EIA v2 rows into named, chartable series.

Shared by the justhodl-eia-series engine (writes) and the symbol directory's eia resolver (reads); both must agree on
ids and on which shard holds an id, so the shard rule lives here and nowhere else.

Ids
  * a row that carries EIA's own series code (petroleum and natural gas routes: column "series") -> eia:<code>
    e.g. eia:RWTC (WTI spot, Cushing) - the code EIA has used for decades
  * STEO -> eia:STEO.<seriesId>; Monthly Energy Review (total-energy) -> eia:MER.<msn>; SEDS -> eia:SEDS.<seriesId>.<state>
  * every other route -> eia:<route>:<facet codes joined by '.'>[:<data field>] e.g. eia:electricity/retail-sales:CA.RES:price
Code ids have no '/' before their first ':'; the resolver finds their route through the codes map.
"""
from __future__ import annotations

import hashlib
import re

FREQ = {"annual": "A", "monthly": "M", "quarterly": "Q", "weekly": "W", "daily": "D", "hourly": "H", "local-hourly": "H",
        "four-week-average": "W"}
SKIP_FREQ = {"hourly", "local-hourly"}            # the hourly grid duplicates the daily routes; not listed series by series
LABEL_SUFFIX = ("-name", "-description", "Name", "Description")
UNIT_COLS = ("units", "unit", "unitName")
NON_KEY = {"period", "history", "dataFlagId", "timezone-description"}

TOP = {"petroleum": "Petroleum", "natural-gas": "Natural gas", "electricity": "Electricity", "coal": "Coal", "steo": "Short-term outlook (STEO)",
       "total-energy": "Monthly Energy Review", "international": "International energy", "seds": "State energy (SEDS)",
       "crude-oil-imports": "Crude oil imports", "co2-emissions": "CO2 emissions", "nuclear-outages": "Nuclear outages",
       "densified-biomass": "Densified biomass", "aeo": "Annual Energy Outlook", "ieo": "International Energy Outlook"}
SUB = {"pri": "prices", "stoc": "stocks", "sum": "summary", "move": "imports, exports and movements", "pnp": "refining and processing",
       "cons": "consumption and sales", "crd": "crude reserves and production", "enr": "reserves and drilling", "prod": "production",
       "stor": "storage", "rto": "grid operations (daily)", "retail-sales": "retail sales", "state-electricity-profiles": "state profiles",
       "facility-fuel": "power plants by fuel", "operating-generator-capacity": "generator capacity", "electric-power-operational-data": "power sector operations",
       "shipments": "shipments"}
# order of categories on the provider page: the most used first
CAT_ORDER = ["petroleum/pri", "natural-gas/pri", "petroleum/stoc", "natural-gas/stor", "steo", "petroleum/sum", "natural-gas/sum", "total-energy",
             "international", "petroleum/move", "natural-gas/move", "petroleum/pnp", "petroleum/crd", "natural-gas/prod", "natural-gas/enr",
             "petroleum/cons", "natural-gas/cons", "electricity/retail-sales", "electricity/rto", "electricity/electric-power-operational-data",
             "electricity/state-electricity-profiles", "electricity/facility-fuel", "electricity/operating-generator-capacity", "crude-oil-imports",
             "seds", "coal", "nuclear-outages", "co2-emissions", "densified-biomass", "aeo", "ieo"]


def safe(s):
    return re.sub(r"[^A-Za-z0-9._=-]", "_", str(s or ""))


def shard_of(sid, n):
    """Which of a route's n shards holds this id (engine writes, resolver reads)."""
    n = max(1, int(n or 1))
    return int(hashlib.sha1(str(sid).encode("utf-8")).hexdigest()[:8], 16) % n


def code_bucket(code):
    return hashlib.sha1(str(code).upper().encode("utf-8")).hexdigest()[:2]


def route_of(sid):
    """eia:<route>:... -> route; a code id (no '/' before the first ':') -> None (look it up in the codes map)."""
    rest = str(sid or "").split(":", 1)[1] if ":" in str(sid or "") else str(sid or "")
    head = rest.split(":", 1)[0]
    return head if "/" in head or head in TOP else None


def category(route):
    parts = route.strip("/").split("/")
    top = parts[0]
    if top in ("aeo", "ieo") and len(parts) > 1:
        return top + "/" + parts[1], "%s %s" % (TOP[top], parts[1])
    if top in ("petroleum", "natural-gas", "electricity") and len(parts) > 1:
        cid = top + "/" + parts[1]
        return cid, "%s · %s" % (TOP.get(top, top), SUB.get(parts[1], parts[1].replace("-", " ")))
    return top, TOP.get(top, top.replace("-", " ").capitalize())


def cat_rank(cid):
    for i, c in enumerate(CAT_ORDER):
        if cid == c or cid.startswith(c + "/"):
            return i
    return len(CAT_ORDER)


def label_for(row, col):
    base = re.sub(r"(?i)id$", "", col)
    for c in (col + "-name", col + "Name", col + "-description", col + "Description", base + "Name", base + "Description", base + "-name",
              base + "-description", base + "name"):
        if c != col and row.get(c) not in (None, "", "NA"):
            return str(row[c]).strip()
    return None


def key_cols(cols, fields):
    fs = set(fields or [])
    out = []
    for c in cols:
        if c in NON_KEY or c in fs or c in UNIT_COLS or c.endswith("-units"):
            continue
        if c.endswith(LABEL_SUFFIX) or c.endswith("name") and c != "name":
            continue
        out.append(c)
    return sorted(out)


def unit_for(row, field):
    for c in (field + "-units", "units", "unit", "unitName"):
        if row.get(c) not in (None, ""):
            return str(row[c]).strip()
    return None


def num(v):
    if v is None or v == "":
        return None
    try:
        x = float(v)
    except (TypeError, ValueError):
        return None
    return x if x == x and abs(x) != float("inf") else None


def iso(period, freq):
    s = str(period or "").strip()
    if re.fullmatch(r"\d{4}", s):
        return s + "-01-01"
    if re.fullmatch(r"\d{4}-\d{2}", s):
        return s + "-01"
    m = re.fullmatch(r"(\d{4})-?Q(\d)", s, re.I)
    if m:
        return "%s-%02d-01" % (m.group(1), (int(m.group(2)) - 1) * 3 + 1)
    if re.fullmatch(r"\d{4}-\d{2}-\d{2}", s):
        return s
    if re.fullmatch(r"\d{4}-\d{2}-\d{2}T\d{2}", s):
        return s[:10]
    return None


def numeric_fields(fields, rows_sample):
    """Data fields that carry numbers (coal mine rows also list text fields such as operating-company)."""
    out = []
    for f in fields or []:
        seen = [r.get(f) for r in rows_sample if r.get(f) not in (None, "")]
        if seen and sum(1 for v in seen[:200] if num(v) is not None) >= max(1, len(seen[:200]) // 2):
            out.append(f)
    return out


def series_identity(route, row, kcols, field, multi):
    """(id, name, code_id?) for one row and one data field."""
    r = route.strip("/")
    if row.get("series") and "series" in kcols:
        code = str(row["series"]).strip()
        name = row.get("series-description") or code
        return "eia:" + code.upper(), str(name).strip(), True
    if r == "steo" and row.get("seriesId"):
        return "eia:STEO." + str(row["seriesId"]).strip().upper(), str(row.get("seriesDescription") or row["seriesId"]).strip(), True
    if r == "total-energy" and row.get("msn"):
        return "eia:MER." + str(row["msn"]).strip().upper(), str(row.get("seriesDescription") or row["msn"]).strip(), True
    if r == "seds" and row.get("seriesId"):
        st = str(row.get("stateId") or "US").strip()
        nm = "%s, %s" % (str(row.get("seriesDescription") or row["seriesId"]).strip(), row.get("stateDescription") or st)
        return ("eia:SEDS.%s.%s" % (str(row["seriesId"]).strip(), st)).upper(), nm, True
    vals = [str(row.get(c) if row.get(c) is not None else "").strip() for c in kcols]
    sid = "eia:%s:%s" % (r, ".".join(vals) if vals else "all")
    if multi:
        sid += ":" + field
    labels = []
    if r.startswith(("aeo/", "ieo/")):
        for c in ("tableName", "seriesName", "regionName", "scenarioDescription"):
            if row.get(c):
                labels.append(re.sub(r"^Table\s+\d+\.\s*", "", str(row[c]).strip()))
    else:
        for c in kcols:
            lab = label_for(row, c)
            labels.append(lab or str(row.get(c) or ""))
    labels = [x for x in labels if x and x != "NA"]
    if multi or not labels:
        labels.append(field.replace("-", " "))
    return sid, " · ".join(labels), False
