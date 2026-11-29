"""World Bank and IMF figures, one small document per indicator, for a world map.

Khalid, 2026-11-29: "World Bank and IMF data (data.html) - pick any indicator (inflation, debt to GDP, reserves, current
account) and see the world".

The World Bank bank keeps one zip per indicator and the IMF bank one xml per data set; the site hands out neither.  This
module turns what they hold into documents a page can read:
  wb    one document per World Bank indicator: every economy's figure for every period the file has, the World Bank's
        own aggregates kept apart, the indicator's own name, note and source organisation;
  imf   one document per indicator of the IMF's World Economic Outlook: the same shape, the IMF's groups kept apart,
        and the year from which the figures are the IMF's projections.
Every figure is the provider's own, as printed.  Nothing is filled in, carried forward or estimated: a period without a
figure stays empty.  An economy is a row the World Bank gives a region to - in the file itself or in its main table of
economies, since many of its smaller databases ship no such table; every other row is kept apart.
"""
import csv
import io
import re
import zipfile

SCHEMA = "world-data.v1"
VERSION = "1.0.0"
PERIOD = re.compile(r"^\d{4}(Q[1-4]|M(0[1-9]|1[0-2]))?$")
NOTE_MAX, ORG_MAX, RECENT = 1500, 500, 6

# The IMF's own descriptors of its World Economic Outlook series (WEO database, "Subject Descriptor" and "Units").
IMF_NAMES = {
    "NGDP_R": "Gross domestic product, constant prices (national currency)",
    "NGDP_RPCH": "Gross domestic product, constant prices (percent change)",
    "NGDP": "Gross domestic product, current prices (national currency)",
    "NGDPD": "Gross domestic product, current prices (U.S. dollars)",
    "PPPGDP": "Gross domestic product, current prices (purchasing power parity; international dollars)",
    "NGDP_D": "Gross domestic product, deflator (index)",
    "NGDPRPC": "Gross domestic product per capita, constant prices (national currency)",
    "NGDPRPPPPC": "Gross domestic product per capita, constant prices (purchasing power parity; international dollars)",
    "NGDPPC": "Gross domestic product per capita, current prices (national currency)",
    "NGDPDPC": "Gross domestic product per capita, current prices (U.S. dollars)",
    "PPPPC": "Gross domestic product per capita, current prices (purchasing power parity; international dollars)",
    "NGAP_NPGDP": "Output gap (percent of potential GDP)",
    "PPPSH": "Gross domestic product based on purchasing-power-parity, share of world total (percent)",
    "PPPEX": "Implied PPP conversion rate (national currency per international dollar)",
    "NID_NGDP": "Total investment (percent of GDP)",
    "NGSD_NGDP": "Gross national savings (percent of GDP)",
    "PCPI": "Inflation, average consumer prices (index)",
    "PCPIPCH": "Inflation, average consumer prices (percent change)",
    "PCPIE": "Inflation, end of period consumer prices (index)",
    "PCPIEPCH": "Inflation, end of period consumer prices (percent change)",
    "TM_RPCH": "Volume of imports of goods and services (percent change)",
    "TMG_RPCH": "Volume of imports of goods (percent change)",
    "TX_RPCH": "Volume of exports of goods and services (percent change)",
    "TXG_RPCH": "Volume of exports of goods (percent change)",
    "LUR": "Unemployment rate (percent of total labor force)",
    "LE": "Employment (persons)",
    "LP": "Population (persons)",
    "GGR": "General government revenue (national currency)",
    "GGR_NGDP": "General government revenue (percent of GDP)",
    "GGX": "General government total expenditure (national currency)",
    "GGX_NGDP": "General government total expenditure (percent of GDP)",
    "GGXCNL": "General government net lending/borrowing (national currency)",
    "GGXCNL_NGDP": "General government net lending/borrowing (percent of GDP)",
    "GGSB": "General government structural balance (national currency)",
    "GGSB_NPGDP": "General government structural balance (percent of potential GDP)",
    "GGXONLB": "General government primary net lending/borrowing (national currency)",
    "GGXONLB_NGDP": "General government primary net lending/borrowing (percent of GDP)",
    "GGXWDN": "General government net debt (national currency)",
    "GGXWDN_NGDP": "General government net debt (percent of GDP)",
    "GGXWDG": "General government gross debt (national currency)",
    "GGXWDG_NGDP": "General government gross debt (percent of GDP)",
    "NGDP_FY": "Gross domestic product corresponding to fiscal year, current prices (national currency)",
    "BCA": "Current account balance (U.S. dollars)",
    "BCA_NGDPD": "Current account balance (percent of GDP)",
}
# The IMF's country groups in that data set.
IMF_GROUPS = {
    "G001": "World", "G110": "Advanced economies", "G119": "Major advanced economies (G7)", "GX123": "Other advanced economies", "G163": "Euro area", "G998": "European Union",
    "G200": "Emerging market and developing economies", "G505": "Emerging and developing Asia", "G510": "ASEAN-5", "G903": "Emerging and developing Europe",
    "G205": "Latin America and the Caribbean", "G400": "Middle East and Central Asia", "G603": "Sub-Saharan Africa",
}
# The file's SCALE attribute is how the IMF displays a series (9: in billions, 6: in millions); the figures in the file
# are in units.  It is carried as the IMF states it and never applied to a figure.
# Two places the IMF codes its own way; the World Bank's codes are used for both sources.
IMF_RECODE = {"KOS": "XKX", "WBG": "PSE"}
IMF_MIN_AREAS = 20
REFERENCE = "SP.POP.TOTL"        # the World Bank file whose table of economies is whole (every economy has a population)

FEATURED = [
    ["IMF World Economic Outlook (with projections)", "imf", ["PCPIPCH", "NGDP_RPCH", "GGXWDG_NGDP", "GGXCNL_NGDP", "BCA_NGDPD", "LUR", "NGDPD", "NGDPDPC", "PPPPC", "PPPSH", "NID_NGDP", "NGSD_NGDP", "GGR_NGDP", "GGX_NGDP", "GGXWDN_NGDP", "LP"]],
    ["World Bank: prices, growth and output", "wb", ["FP.CPI.TOTL.ZG", "NY.GDP.MKTP.KD.ZG", "NY.GDP.MKTP.CD", "NY.GDP.PCAP.CD", "NY.GDP.PCAP.PP.CD", "NV.IND.MANF.ZS", "NE.GDI.TOTL.ZS", "NY.GNS.ICTR.ZS"]],
    ["World Bank: government and money", "wb", ["GC.DOD.TOTL.GD.ZS", "GC.TAX.TOTL.GD.ZS", "GC.XPN.TOTL.GD.ZS", "MS.MIL.XPND.GD.ZS", "FM.LBL.BMNY.GD.ZS", "FS.AST.PRVT.GD.ZS", "FR.INR.RINR", "FR.INR.LEND", "CM.MKT.LCAP.GD.ZS"]],
    ["World Bank: reserves, trade and external accounts", "wb", ["FI.RES.TOTL.CD", "FI.RES.TOTL.MO", "BN.CAB.XOKA.GD.ZS", "NE.TRD.GNFS.ZS", "NE.EXP.GNFS.ZS", "NE.IMP.GNFS.ZS", "BX.KLT.DINV.WD.GD.ZS", "DT.DOD.DECT.GN.ZS", "PA.NUS.FCRF", "TX.VAL.FUEL.ZS.UN"]],
    ["World Bank: people and work", "wb", ["SP.POP.TOTL", "SP.POP.GROW", "SP.POP.65UP.TO.ZS", "SP.URB.TOTL.IN.ZS", "SP.DYN.LE00.IN", "SP.DYN.TFRT.IN", "SL.UEM.TOTL.ZS", "SL.TLF.CACT.ZS", "SI.POV.GINI"]],
]
INDEX_COLS = ["src", "id", "name", "freq", "first", "last", "economies", "best", "best_period", "file"]


def safe(code):
    """A file name for a code: letters, digits, dot, underscore and hyphen stand; anything else is written ~hex."""
    return re.sub(r"[^A-Za-z0-9._-]", lambda m: "~%02x" % ord(m.group()), str(code))


def number(cell):
    cell = (cell or "").strip()
    if not cell:
        return None
    try:
        v = float(cell)
    except ValueError:
        return None
    if v != v or abs(v) == float("inf"):
        return None
    return int(v) if v == int(v) and abs(v) < 1e15 and "." not in cell and "e" not in cell.lower() else v


def freq_of(periods):
    if any("Q" in p for p in periods):
        return "Q"
    if any("M" in p for p in periods):
        return "M"
    return "A"


def trim(periods, tables):
    """Drop the leading and trailing periods no row has a figure for."""
    have = [any(vals[i] is not None for t in tables for vals in t.values()) for i in range(len(periods))]
    if not any(have):
        return [], [{} for _ in tables]
    lo, hi = have.index(True), len(have) - 1 - have[::-1].index(True)
    return periods[lo:hi + 1], [{k: v[lo:hi + 1] for k, v in t.items()} for t in tables]


def coverage(periods, rows, upto=None):
    """How many economies have a figure in each of the newest periods (not after `upto`), and the best of them."""
    idx = [i for i, p in enumerate(periods) if upto is None or p[:4] <= str(upto)][-RECENT:]
    best = (0, None)
    for i in idx:
        n = sum(1 for v in rows.values() if v[i] is not None)
        if n >= best[0] and n:
            best = (n, periods[i])
    return best


def wb_table(raw):
    """One World Bank indicator zip as it is: the data table, the economies' regions, the indicator's own words."""
    zf = zipfile.ZipFile(io.BytesIO(raw))
    names = zf.namelist()
    out = {"head": None, "rows": [], "places": {}, "meta": {}, "preamble": {}}
    data = next((n for n in names if n.startswith("API_")), None)
    if data:
        lines = list(csv.reader(io.StringIO(zf.read(data).decode("utf-8-sig", "replace"))))
        at = next((i for i, row in enumerate(lines) if row and row[0] == "Country Name"), None)
        for row in lines[:at or 0]:
            if len(row) >= 2 and row[0]:
                out["preamble"][row[0]] = row[1]
        if at is not None:
            out["head"] = lines[at]
            out["rows"] = [row for row in lines[at + 1:] if len(row) > 4]
    for n in names:
        if n.startswith("Metadata_Country"):
            for row in csv.DictReader(io.StringIO(zf.read(n).decode("utf-8-sig", "replace"))):
                if row.get("Country Code"):
                    out["places"][row["Country Code"]] = [row.get("TableName") or "", row.get("Region") or "", row.get("IncomeGroup") or ""]
        elif n.startswith("Metadata_Indicator"):
            rows = list(csv.DictReader(io.StringIO(zf.read(n).decode("utf-8-sig", "replace"))))
            if rows:
                out["meta"] = {k: (v or "") for k, v in rows[0].items() if k}
    return out


def wb_doc(code, table, fallback_name=None, economies=None):
    """The document of one World Bank indicator, or None when its file has no figure for any economy.

    `economies` is the World Bank's main table of economies (code -> [name, region, income group]): a file that ships no
    table of its own, or an incomplete one, still has its rows told apart by it."""
    economies = economies or {}
    head = table["head"]
    if not head:
        return None
    cols = [(i, h.strip()) for i, h in enumerate(head) if i >= 4 and PERIOD.match(h.strip())]
    periods = [p for _, p in cols]
    rows, others, names = {}, {}, {}
    for row in table["rows"]:
        vals = [number(row[i]) if i < len(row) else None for i, _ in cols]
        if not any(v is not None for v in vals):
            continue
        key = row[1].strip()
        place = table["places"].get(key)
        if (place and place[1]) or key in economies:
            if key in rows:                                  # a file that prints an economy twice: the row with more figures stands
                if sum(v is not None for v in vals) <= sum(v is not None for v in rows[key]):
                    continue
            rows[key] = vals
        else:
            others[key] = vals
            names[key] = (place[0] if place and place[0] else row[0]).strip()
    periods, (rows, others) = trim(periods, [rows, others])
    if not rows:
        return None
    meta, pre = table["meta"], table["preamble"]
    updated = pre.get("Last Updated Date") or None
    best = coverage(periods, rows, upto=(updated or "9999")[:4])
    return {
        "schema": SCHEMA, "src": "wb", "id": code, "name": (meta.get("INDICATOR_NAME") or (table["rows"][0][2] if table["rows"] else "") or fallback_name or code).strip(),
        "note": (meta.get("SOURCE_NOTE") or "").strip()[:NOTE_MAX], "org": (meta.get("SOURCE_ORGANIZATION") or "").strip()[:ORG_MAX], "database": pre.get("Data Source") or None, "updated": updated,
        "freq": freq_of(periods), "periods": periods, "rows": rows, "others": others, "names": names,
        "counts": {"economies": len(rows), "others": len(others), "best": best[0], "best_period": best[1]},
    }


def places_of(table):
    """The World Bank's own table of economies: code -> [name, region, income group] (a row with a region is an economy)."""
    return {k: v for k, v in table["places"].items() if v[1]}


ATTR = re.compile(r'([\w:.-]+)="([^"]*)"')
SERIES = re.compile(r"<(?:\w+:)?Series\b([^>]*)>(.*?)</(?:\w+:)?Series>", re.S)
OBS = re.compile(r"<(?:\w+:)?Obs\b([^>]*)/?>")


def imf_header(text):
    """When the data set was published and updated.  Nothing else of its header is read."""
    head = text[:6000]
    out = {}
    for k in ("PUBLICATION_DATE", "UPDATE_DATE"):
        m = re.search(r'\b%s="([^"]*)"' % k, head)
        out[k.lower()] = m.group(1) if m else None
    m = re.search(r'<Ref agencyID="([^"]*)" id="([^"]*)" version="([^"]*)"', head)
    out["flow"] = "%s:%s(%s)" % m.groups() if m else None
    return out


def imf_series(text):
    """Every series of the World Economic Outlook file: (indicator, area, scale, {period: figure})."""
    for m in SERIES.finditer(text):
        a = dict(ATTR.findall(m.group(1)))
        if a.get("FREQUENCY", "A") != "A" or not a.get("INDICATOR") or not a.get("COUNTRY"):
            continue
        pts = {}
        for o in OBS.finditer(m.group(2)):
            oa = dict(ATTR.findall(o.group(1)))
            v = number(oa.get("OBS_VALUE"))
            if oa.get("TIME_PERIOD") and v is not None:
                pts[oa["TIME_PERIOD"]] = v
        yield a["INDICATOR"], a["COUNTRY"], a.get("SCALE"), pts


def imf_docs(text):
    """The documents of the IMF's World Economic Outlook, one per indicator it names; and what was left out."""
    head = imf_header(text)
    by, scales = {}, {}
    for ind, area, scale, pts in imf_series(text):
        if pts:
            by.setdefault(ind, {})[area] = pts
            scales.setdefault(ind, set()).add(scale)
    year = (head.get("publication_date") or "")[:4]
    docs, skipped = [], {}
    for ind in sorted(by):
        areas = by[ind]
        if ind not in IMF_NAMES:
            skipped[ind] = len(areas)
            continue
        periods = sorted(set(p for pts in areas.values() for p in pts))
        rows, others, names = {}, {}, {}
        for area, pts in areas.items():
            vals = [pts.get(p) for p in periods]
            if area in IMF_GROUPS or re.match(r"^G[X\d]\d+$", area):
                others[area] = vals
                names[area] = IMF_GROUPS.get(area, area)
            else:
                rows[IMF_RECODE.get(area, area)] = vals
        if len(rows) < IMF_MIN_AREAS:
            skipped[ind] = len(areas)
            continue
        periods, (rows, others) = trim(periods, [rows, others])
        sc = scales[ind]
        best = coverage(periods, rows, upto=int(year) - 1 if year.isdigit() else None)
        docs.append({
            "schema": SCHEMA, "src": "imf", "id": ind, "name": IMF_NAMES[ind],
            "note": "IMF World Economic Outlook database, published %s.%s National-currency series are each in the country's own currency and cannot be compared across countries." % (
                (head.get("publication_date") or "")[:10] or "(date not stated)", " Figures from %s on are the IMF's projections." % year if year.isdigit() else ""),
            "org": "International Monetary Fund, World Economic Outlook", "database": "World Economic Outlook", "updated": (head.get("publication_date") or "")[:10] or None,
            "projection_from": year if year.isdigit() else None, "scale": int(next(iter(sc))) if len(sc) == 1 and str(next(iter(sc)) or "").isdigit() else None,
            "freq": "A", "periods": periods, "rows": rows, "others": others, "names": names,
            "counts": {"economies": len(rows), "others": len(others), "best": best[0], "best_period": best[1]},
        })
    return docs, skipped, head


def index_row(doc, file):
    c = doc["counts"]
    return [doc["src"], doc["id"], doc["name"], doc["freq"], doc["periods"][0], doc["periods"][-1], c["economies"], c["best"], c["best_period"], file]


def featured(rows):
    """The short list a page opens with: only what has a document."""
    have = {(r[0], r[1]): r for r in rows}
    out = []
    for title, src, ids in FEATURED:
        items = [[src, i, have[(src, i)][2]] for i in ids if (src, i) in have]
        if items:
            out.append({"title": title, "items": items})
    return out
