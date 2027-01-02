"""ef_core -- pure shaping for the economic forecasts engine (no AWS, no network), tested in tests/test_ef_core.py."""
from __future__ import annotations

import io
import math
import re
import zipfile
from xml.sax.saxutils import unescape

IMF_INDICATORS = [
    ("NGDP_RPCH", "Real GDP growth", "%"),
    ("PCPIPCH", "Inflation (average consumer prices)", "%"),
    ("LUR", "Unemployment rate", "%"),
    ("GGXWDG_NGDP", "Government debt", "% of GDP"),
    ("GGXCNL_NGDP", "Government budget balance", "% of GDP"),
    ("BCA_NGDPD", "Current account balance", "% of GDP"),
]
SIZE_IND = "PPPGDP"
FIRST_YEAR = 1996
# groups shown, in this order, after the United States
GROUP_ORDER = ["world", "advanced economies", "emerging market and developing economies", "euro area", "european union", "g7", "g20",
               "emerging and developing asia", "asean-5", "latin america and the caribbean", "middle east and central asia",
               "emerging and developing europe", "sub-saharan africa"]
# Fed projections: (key, label, median, range high/low and central tendency stem, longer-run series)
SEP = [
    ("ff", "Federal funds rate, end of year", "FEDTARMD", "FEDTAR", "FEDTARMDLR"),
    ("gdp", "Real GDP growth, fourth quarter on fourth quarter", "GDPC1MD", "GDPC1", "GDPC1MDLR"),
    ("ur", "Unemployment rate, fourth quarter", "UNRATEMD", "UNRATE", "UNRATEMDLR"),
    ("pce", "PCE inflation, fourth quarter on fourth quarter", "PCECTPIMD", "PCECTPI", "PCECTPIMDLR"),
    ("core", "Core PCE inflation, fourth quarter on fourth quarter", "JCXFEMD", "JCXFE", None),
]
ACTUALS = [("ff", "DFEDTARU", "lin", "upper end of the target range"), ("gdp", "GDPC1", "pc1", "change from a year before, latest quarter"),
           ("ur", "UNRATE", "lin", "latest month"), ("pce", "PCEPI", "pc1", "change from a year before, latest month"),
           ("core", "PCEPILFE", "pc1", "change from a year before, latest month")]


def r(x, k=2):
    try:
        x = float(x)
    except (TypeError, ValueError):
        return None
    return round(x, k) if math.isfinite(x) else None


# ---------------------------------------------------------------- IMF
SHORT_NAMES = {"CHN": "China", "RUS": "Russia", "TUR": "Türkiye", "KOR": "South Korea", "TWN": "Taiwan", "COD": "Congo (Kinshasa)",
               "COG": "Congo (Brazzaville)", "BHS": "Bahamas", "SSD": "South Sudan", "GMB": "Gambia", "FSM": "Micronesia",
               "IRN": "Iran", "HKG": "Hong Kong", "MAC": "Macao"}


def short_name(area, label):
    """everyday names for the IMF's formal ones ("China, People's Republic of" reads as China)"""
    if area in SHORT_NAMES:
        return SHORT_NAMES[area]
    label = (label or "").strip()
    for tail in (" (Region)",):
        if label.endswith(tail):
            label = label[: -len(tail)]
    if ", Republic of" in label or ", Islamic Republic of" in label:
        label = label.split(",")[0]
    return label


def order_areas(values_by_ind, labels, groups, size, year):
    """US first, then the groups in GROUP_ORDER, then countries largest first (PPP GDP of `year`), then other groups"""
    areas = set()
    for vals in values_by_ind.values():
        areas |= set(vals)
    areas = [a for a in areas if a in labels]
    glab = {a: labels[a].lower() for a in areas if a in groups}

    def gi(a):
        lab = glab.get(a, "")
        for i, g in enumerate(GROUP_ORDER):
            if lab == g or lab.startswith(g + " ") or lab.endswith("(%s)" % g):
                return i
        return None
    first = ["USA"] if "USA" in areas else []
    gs = sorted([a for a in areas if a in groups and gi(a) is not None], key=gi)
    cs = sorted([a for a in areas if a not in groups and a != "USA"], key=lambda a: (-(r((size.get(a) or {}).get(str(year))) or 0), labels[a]))
    rest = sorted([a for a in areas if a in groups and gi(a) is None], key=lambda a: labels[a])
    return first + gs + cs, rest


def imf_rows(values_by_ind, labels, groups, size, year, prior=None):
    order, other_groups = order_areas(values_by_ind, labels, groups, size, year)
    rows = []
    for a in order + other_groups:
        row = {"id": a, "name": short_name(a, labels[a]), "kind": "group" if a in groups else "country", "shown": a in order or False, "v": {}}
        if a in other_groups:
            row["shown"] = False
        any_v = False
        for ind, _, _ in IMF_INDICATORS:
            s = (values_by_ind.get(ind) or {}).get(a) or {}
            cell = {"prev": r(s.get(str(year - 1)), 1), "now": r(s.get(str(year)), 1), "next": r(s.get(str(year + 1)), 1), "far": r(s.get(str(year + 5)), 1)}
            if prior:
                p = ((prior.get(a) or {}).get(ind)) or {}
                if isinstance(p, list):   # older snapshots held [this year, next year] without the year
                    p = {}
                was_now, was_next = p.get(str(year)), p.get(str(year + 1))
                cell["rev_now"] = r(cell["now"] - was_now, 1) if cell["now"] is not None and was_now is not None else None
                cell["rev_next"] = r(cell["next"] - was_next, 1) if cell["next"] is not None and was_next is not None else None
            if any(v is not None for v in cell.values()):
                any_v = True
            row["v"][ind] = cell
        sz = (size.get(a) or {}).get(str(year))
        row["ppp_bn"] = r(sz, 0)
        if any_v:
            rows.append(row)
    return rows


def snapshot(rows, year):
    """{area: {indicator: {year: value}}} for this year and next, so outlooks from different calendar years line up"""
    return {x["id"]: {k: {str(year): c.get("now"), str(year + 1): c.get("next")} for k, c in x["v"].items()} for x in rows}


def changed_share(a, b):
    """share of (area, indicator, year) figures held by both snapshots that differ: a new outlook moves many of them"""
    n = d = 0
    for area, inds in (a or {}).items():
        for k, v in inds.items():
            w = ((b or {}).get(area) or {}).get(k)
            if not isinstance(v, dict) or not isinstance(w, dict):
                continue
            for y in set(v) & set(w):
                if v[y] is None or w[y] is None:
                    continue
                n += 1
                if v[y] != w[y]:
                    d += 1
    return d / n if n else 1.0


def history_series(values_by_ind, first=FIRST_YEAR - 16):
    out = {}
    for ind, vals in values_by_ind.items():
        for a, s in vals.items():
            ys = sorted(int(y) for y in s if y.isdigit() and int(y) >= first and r(s[y]) is not None)
            if not ys:
                continue
            out.setdefault(a, {})[ind] = [ys[0], [r(s.get(str(y)), 2) for y in range(ys[0], ys[-1] + 1)]]
    return out


# ---------------------------------------------------------------- FRED
def fred_values(obs):
    out = []
    for o in obs or []:
        v = r(o.get("value"), 3)
        if v is not None:
            out.append((o["date"], v))
    return out


def sep_paths(vintage_obs):
    """observations asked with real-time periods -> [(release date, {year: value})] one path per FOMC projection.
    A figure the Fed left unchanged keeps its first release date, so each projection takes every figure in force on its
    release date (realtime_start <= date <= realtime_end), for that year and the years after it."""
    obs = []
    for o in vintage_obs or []:
        v = r(o.get("value"), 2)
        if v is None or not o.get("realtime_start"):
            continue
        obs.append((o["realtime_start"], o.get("realtime_end") or "9999-12-31", o["date"][:4], v))
    out = []
    for d in sorted({o[0] for o in obs}):
        path = {y: v for a, b, y, v in sorted(obs) if a <= d <= b and y >= d[:4]}
        if path:
            out.append((d, dict(sorted(path.items()))))
    return out


# ---------------------------------------------------------------- SPF workbook
def _col_index(ref):
    letters = re.match(r"[A-Z]+", ref).group(0)
    n = 0
    for ch in letters:
        n = n * 26 + ord(ch) - 64
    return n - 1


def read_xlsx(raw, want=None):
    """{sheet name: [[cell, ...], ...]} for the sheets in `want` (all when None); numbers as floats, '#N/A' as None"""
    z = zipfile.ZipFile(io.BytesIO(raw))
    wb = z.read("xl/workbook.xml").decode("utf8", "replace")
    rels = z.read("xl/_rels/workbook.xml.rels").decode("utf8", "replace")
    target = {m.group(1): m.group(2) for m in re.finditer(r'<Relationship [^>]*Id="([^"]+)"[^>]*Target="([^"]+)"', rels)}
    for m in re.finditer(r'<Relationship [^>]*Target="([^"]+)"[^>]*Id="([^"]+)"', rels):
        target.setdefault(m.group(2), m.group(1))
    shared = []
    if "xl/sharedStrings.xml" in z.namelist():
        ss = z.read("xl/sharedStrings.xml").decode("utf8", "replace")
        for si in re.findall(r"<si>(.*?)</si>", ss, re.S):
            shared.append(unescape("".join(re.findall(r"<t[^>]*>([^<]*)</t>", si))))
    out = {}
    for m in re.finditer(r'<sheet [^>]*?name="([^"]+)"[^>]*?r:id="([^"]+)"', wb):
        name, rid = unescape(m.group(1)), m.group(2)
        if want is not None and name not in want:
            continue
        path = target.get(rid, "")
        path = path.lstrip("/")
        if not path.startswith("xl/"):
            path = "xl/" + path
        xml = z.read(path).decode("utf8", "replace")
        rows = []
        for rowxml in re.findall(r"<row[^>]*>(.*?)</row>", xml, re.S):
            cells = {}
            for cm in re.finditer(r'<c r="([A-Z]+)\d+"([^>]*?)(?:/>|>(.*?)</c>)', rowxml, re.S):
                ref, attrs, inner = cm.group(1), cm.group(2), cm.group(3) or ""
                v = re.search(r"<v>([^<]*)</v>", inner)
                t = re.search(r't="([^"]+)"', attrs)
                val = None
                if t and t.group(1) == "s" and v:
                    val = shared[int(v.group(1))]
                elif t and t.group(1) in ("str", "inlineStr"):
                    tt = re.search(r"<t[^>]*>([^<]*)</t>", inner)
                    val = unescape(tt.group(1)) if tt else (v.group(1) if v else None)
                elif v:
                    try:
                        val = float(v.group(1))
                    except ValueError:
                        val = v.group(1)
                if val == "#N/A":
                    val = None
                cells[_col_index(ref)] = val
            if cells:
                rows.append([cells.get(i) for i in range(max(cells) + 1)])
        out[name] = rows
    return out


def sheet_table(rows):
    """[{header: value}] from a sheet whose first row is the header (YEAR, QUARTER, ...)"""
    if not rows:
        return []
    head = [str(h).strip().upper() if h is not None else "" for h in rows[0]]
    out = []
    for row in rows[1:]:
        d = {head[i]: row[i] for i in range(min(len(head), len(row))) if head[i]}
        if isinstance(d.get("YEAR"), float) and isinstance(d.get("QUARTER"), float):
            out.append(d)
    return out


def survey_quarters(table, col):
    """[("YYYY-Qn", value)] for one column"""
    out = []
    for d in table:
        v = d.get(col)
        if isinstance(v, float) and math.isfinite(v):
            out.append(("%d-Q%d" % (int(d["YEAR"]), int(d["QUARTER"])), round(v, 2)))
    return out


def forecast_vs_actual(table, col_this, col_next, actual, first=FIRST_YEAR):
    """for each year: the first-quarter survey's figure for that year, the figure a year earlier (next-year column of the
    year before's first-quarter survey), and what the year turned out to be"""
    q1 = {int(d["YEAR"]): d for d in table if int(d["QUARTER"]) == 1}
    out = []
    for y in sorted(set(q1) | set(actual)):
        if y < first:
            continue
        this = q1.get(y, {}).get(col_this)
        ahead = q1.get(y - 1, {}).get(col_next)
        act = actual.get(y)
        if this is None and ahead is None:
            continue
        out.append({"year": y, "q1": r(this, 2), "year_ahead": r(ahead, 2), "actual": r(act, 2),
                    "miss": r(act - this, 2) if act is not None and isinstance(this, float) else None})
    return out
