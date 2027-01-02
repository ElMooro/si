"""ns_more - readers for the smaller publishers' own ways of answering: open data portals that send plain records (Saudi Arabia, Bahrain,
Qatar, Nigeria), New Zealand's long CSV files, South Africa's code service, and workbooks laid out as grids.  Same contract as ns_read."""
import csv
import html
import io
import json
import re
import urllib.parse
import zipfile
from datetime import date

import ns_core as N
from ns_french import french


# ---------------------------------------------------------------- records with a year and a month or quarter beside it

def when(y, p=None):
    """(year cell, month or quarter cell) -> (date, frequency); without the second the first is the whole period."""
    if p is None or p == "":
        return N.period(str(y)[:10] if re.match(r"\d{4}-\d\d-\d\d", str(y)) else y)
    m = re.match(r"\s*(\d{4})", str(y or ""))
    if not m:
        return None
    t = str(p).strip()
    if re.fullmatch(r"\d{1,2}(\.0)?", t):
        q = ("M", int(float(t)))
    else:
        q = N.part_of_year(re.sub(r"\s*\d{4}$", "", re.sub(r"^\d{1,2}[\s.-]+(?=[A-Za-z])", "", t)))
    if not q or not 1 <= q[1] <= 12:
        return None
    return N.ymd(m.group(1), q[1] if q[0] == "M" else q[1] * 3 - 2), q[0]


def recs_rows(rows, e):
    """`y` the year (or whole period) column, `p` the month or quarter column, `by` the class columns, `m` {column: name} the measures,
    `drop` {column: regex} rows left out, `w` {column: regex} rows kept."""
    keep = {k: re.compile(v, re.I) for k, v in (e.get("w") or {}).items()}
    drop = {k: re.compile(v, re.I) for k, v in (e.get("drop") or {}).items()}
    acc = {}
    for r in rows:
        if any(not rx.search(str(r.get(k) or "")) for k, rx in keep.items()) or any(rx.search(str(r.get(k) or "")) for k, rx in drop.items()):
            continue
        t = when(r.get(e["y"]), r.get(e["p"]) if e.get("p") else None)
        if not t or not t[0]:
            continue
        fr = e.get("f") or t[1]
        if fr == "Q" and t[1] == "M" and t[0][5:7] in ("03", "06", "09", "12"):          # a quarter named by its last month
            t = ("%s-%02d-01" % (t[0][:4], int(t[0][5:7]) - 2), "Q")
        cls = tuple(N.clean(r.get(b)) for b in e.get("by") or [])
        for col, nm in e["m"].items():
            v = N.num(r.get(col))
            if v is not None:                                             # [name, unit, factor] where one measure is a share or a change
                acc.setdefault((cls, col, nm if isinstance(nm, str) else nm[0], fr), {})[t[0]] = v if isinstance(nm, str) or len(nm) < 3 else v * nm[2]
    vary = [i for i in range(len(e.get("by") or [])) if len({k[0][i] for k in acc}) > 1]
    out = []
    for (cls, col, nm, fr), o in acc.items():
        labs = [cls[i] for i in vary if cls[i]]
        unit = e.get("un") if isinstance(e["m"][col], str) else e["m"][col][1]
        out.append({"id": N.slugid(".".join([e["t"]] + [N.slugid(x)[:40] for x in labs] + ([col] if len(e["m"]) > 1 else []))), "name": ", ".join([e["n"]] + ([nm] if nm else []) + labs)[:300], "unit": unit,
                    "freq": fr, "cat": e["c"], "obs": list(o.items())})
    return N.finish(out, e.get("min", 6))[:e.get("max", 300)]


def recs(net, e):
    d = net.json(e["u"], timeout=90, wall=200)
    for k in (e.get("root") or "").split("."):
        if k:
            d = d[k]
    return recs_rows(d, e)


def saudi(net, e):
    """Saudi Arabia's official DataSaudi service: one cube, chosen levels and measures, whole history."""
    q = urllib.parse.urlencode({"cube": e["cube"], "drilldowns": ",".join([e["y"]] + (e.get("by") or [])), "measures": ",".join(e["m"])})
    return recs_rows(net.json("https://api.datasaudi.sa/tesseract/data.jsonrecords?" + q, timeout=90)["data"], e)


# ---------------------------------------------------------------- Stats NZ: long CSV files (Series_reference, Period, Data_value, ...)

NZ_PAGE = "https://www.stats.govt.nz/large-datasets/csv-files-for-download/"


def nz_period(p):
    m = re.fullmatch(r"(\d{4})[.](\d{1,2})", str(p).strip())
    if not m:
        return N.period(p)
    mm = int(m.group(2)) * (10 if len(m.group(2)) == 1 else 1)          # 2026.1 is October written short
    return (N.ymd(m.group(1), mm), "M") if 1 <= mm <= 12 else None


def nz_rows(raw, e, seen=None):
    want = re.compile(e["w"], re.I) if e.get("w") else None
    drop = re.compile(e["not"], re.I) if e.get("not") else None
    acc = {}
    for r in csv.DictReader(io.StringIO(raw.lstrip("\ufeff")) if isinstance(raw, str) else raw):   # a file is read line by line: some are far over 100 MB
        r = {k.strip().lower(): v for k, v in r.items() if k}
        sid, v, p = r.get("series_reference"), N.num(r.get("data_value")), nz_period(r.get("period") or "")
        if not sid or v is None or not p or r.get("suppressed") in ("Y", "y"):
            continue
        a = acc.get(sid)
        if a is None:
            labs = []
            for k in ("group", "series_title_1", "series_title_2", "series_title_3", "series_title_4", "series_title_5"):
                x = N.clean(r.get(k))
                if x and x.lower() not in [y.lower() for y in labs]:
                    labs.append(x)
            name = ", ".join(labs)
            a = acc[sid] = {"n": name, "u": r.get("units"), "mag": r.get("magnitude") or r.get("magntude"), "obs": [], "ok": not ((want and not want.search(name)) or (drop and drop.search(name)))}
        if a["ok"]:
            a["obs"].append(p[0])
            a.setdefault("v", []).append(v)
    out = []
    for sid, a in acc.items():
        if not a["ok"] or not a["obs"]:
            continue
        months = sorted({int(d[5:7]) for d in a["obs"]})
        fr = "A" if len(months) == 1 else "Q" if len(months) <= 4 else "M"
        obs = []
        for d, v in zip(a["obs"], a["v"]):
            y, m = int(d[:4]), int(d[5:7])
            obs.append((("%04d-%02d-01" % (y, m - 2)) if fr == "Q" and m % 3 == 0 else ("%04d-01-01" % y) if fr == "A" else d, v))
        u = N.clean(a["u"])
        mag = N.num(a["mag"])
        if mag:
            u += ", " + {3: "thousands", 6: "millions", 9: "billions"}.get(int(mag), "x10^%d" % int(mag))
        out.append({"id": e["t"] + "." + N.slugid(sid), "name": (e["n"] + ", " + a["n"])[:300], "unit": u.strip(", ") or None, "freq": fr, "cat": e["c"], "obs": obs})
    return N.finish(out, 8)


def nz(net, e):
    """The newest file of one release: the page lists every file with its date in the name."""
    page = html.unescape(net.text(NZ_PAGE)).replace("\\/", "/")
    links = [x for x in dict.fromkeys(re.findall(r'(?:DocumentLink"\s*:\s*"|href=")([^"]+\.(?:csv|zip))', page)) if re.search(e["l"], x, re.I)]
    if not links:
        raise RuntimeError("no file like %s on the page" % e["l"])
    raw, names, z = net.get(urllib.parse.urljoin(NZ_PAGE, links[0]), wall=200), [], None
    if raw[:2] == b"PK":
        z = zipfile.ZipFile(io.BytesIO(raw))
        names = [x for x in z.namelist() if x.lower().endswith(".csv")]
        name = next((x for x in names if re.search(e.get("f") or ".", x, re.I)), names[0])
    opened = lambda: z.open(name) if z else io.BytesIO(raw)
    with opened() as h:
        out = nz_rows(io.TextIOWrapper(h, "utf-8-sig", "replace", newline=""), e)
    if not out:
        with opened() as h:
            raise RuntimeError("no series fits; files %s; second line %s" % (names[:6], h.read(4000).split(b"\n")[1][:160]))
    return sorted(out, key=lambda s: "DWMQSA".find(s["freq"]))[:e.get("max", 300)]                # yearly tables of the same figures come last


# ---------------------------------------------------------------- South African Reserve Bank: one code at a time

def sarb(net, e):
    from datetime import date
    out = []
    for code, n, u, c, fr in e["s"]:
        rows = net.json("https://custom.resbank.co.za/SarbWebApi/WebIndicators/Shared/GetTimeseriesObservations/%s/1960-01-01/%s" % (code, date.today().isoformat()), timeout=90)
        obs = [(r["Period"][:10] if fr in "DW" else r["Period"][:8] + "01", N.num(r.get("Value"))) for r in rows if r.get("Period")]
        out.append({"id": code, "name": n, "unit": u, "freq": fr, "cat": c, "obs": obs})
    return N.finish(out)


# ---------------------------------------------------------------- workbooks laid out as grids

def book(raw, sheet=None):
    """An .xlsx or an old .xls -> the rows of its first sheet or the one whose name fits."""
    if raw[:2] == b"PK":
        from ns_read import xlsx_rows
        return xlsx_rows(raw, sheet)
    import xlrd
    wb = xlrd.open_workbook(file_contents=raw)
    s = next((x for x in wb.sheets() if re.search(sheet, x.name, re.I)), None) if sheet else wb.sheet_by_index(0)
    if s is None:
        raise ValueError("no sheet like %s in %s" % (sheet, wb.sheet_names()[:12]))
    out = []
    for i in range(s.nrows):
        row = []
        for c in s.row(i):
            if c.ctype == 3:
                try:
                    row.append("%04d-%02d-%02d" % xlrd.xldate_as_tuple(c.value, wb.datemode)[:3])
                except Exception:                                         # noqa: BLE001 - a broken date cell is just a number
                    row.append(c.value)
            else:
                row.append(c.value if c.value != "" else None)
        out.append(row)
    return out


def cell(v):
    """A number, also when the office marked it with a star."""
    return N.num(v.strip().rstrip("*") if isinstance(v, str) else v)


def xl_date(v):
    """An Excel day number in a date column -> YYYY-MM-DD (days since the end of 1899)."""
    from datetime import date, timedelta
    x = N.num(v)
    return (date(1899, 12, 30) + timedelta(days=int(x))).isoformat() if x and 10000 < x < 80000 else None


def cell_period(v, dates=False):
    if v is None:
        return None
    if dates and xl_date(v):
        return xl_date(v), "D"
    t = str(v).strip()
    if re.fullmatch(r"\d{4}\.0", t):
        t = t[:4]
    return N.period(t)


def grid_down(rows, e):
    """Time runs down: column `y` (year, may be blank under the first month) and optional column `p` (month or quarter), or `d` one column
    with the whole period.  `cols` = [[column, id, name, unit, category(, factor)], ...];
    `y0` is the first year where the sheet names a year only at its end."""
    obs = {c[1]: [] for c in e["cols"]}
    year, fr = None, e["f"]
    for r in rows[e.get("skip", 0):]:
        get = lambda i: r[i] if i is not None and i < len(r) else None
        if "d" in e:
            t = cell_period(get(e["d"]), e.get("xl"))
            d = t[0] if t else None
        else:
            m = re.match(r"\s*(\d{4})", str(get(e.get("y")) if get(e.get("y")) is not None else ""))
            if m and "y0" not in e:
                year = int(m.group(1))
            c = get(e["p"]) if "p" in e else None
            q = N.part_of_year(c) if c is not None else None
            if q is None and re.fullmatch(r"\d{1,2}(\.0)?", str(c or "").strip()):
                q = ("M", int(float(c)))
            if q is None and str(c or "").strip().rstrip(".").lower() in N.NUMERALS:
                q = (fr[:1], N.NUMERALS.index(str(c).strip().rstrip(".").lower()) + 1)
            if "p" not in e:
                q = ("A", 1) if m else None
            if "y0" in e and q:                                           # the year stands only under its December: count the Januaries
                year = e["y0"] if year is None else year + (q[1] == 1)
            d = N.ymd(year, q[1] if q[0] in "MA" else q[1] * 3 - 2) if year and q and q[0] == fr[:1] else None
        if not d:
            continue
        if fr == "M":
            d = d[:8] + "01"
        for c in e["cols"]:
            v = cell(get(c[0]))
            if v is not None:
                obs[c[1]].append((d, v * (c[5] if len(c) > 5 else 1)))
    return N.finish([{"id": e["t"] + "." + c[1], "name": c[2], "unit": c[3], "freq": fr, "cat": c[4], "obs": obs[c[1]]} for c in e["cols"]])


def layout(rows):
    """Where a central bank's bilingual table keeps its years, its months or quarters, and its English labels (right of the numbers)."""
    for i, r in enumerate(rows[:25]):
        ys = [k for k, x in enumerate(r) if re.fullmatch(r"\s*(?:19|20)\d{2}(?:\.0)?[*)\s]*", str(x if x is not None else ""))]
        if ys and i + 1 < len(rows) and sum(1 for x in rows[i + 1] if N.part_of_year(re.sub(r"[*)\d]+$", "", str(x or "")).strip()) or N.part_of_year(x)) >= 4:
            last = max(k for k, x in enumerate(rows[i + 1]) if x not in (None, ""))
            text = {}
            for q in rows[i + 2:]:
                for k in range(last + 1, len(q)):
                    if q[k] and re.search(r"[^\W\d_]{3}", str(q[k])):
                        text[k] = text.get(k, 0) + 1
            if text:
                return {"h": i, "h2": i + 1, "lab": max(text, key=text.get)}
    raise RuntimeError("the table's years and labels were not found")


def grid_across(rows, e):
    """Time runs across: row `h` holds the periods (row `h2` the months or quarters under a year), the label stands in column `lab`
    (a list of columns is joined).  `w` keeps labels that fit; with `ctx` a label without numbers heads the ones under it."""
    if e.get("auto"):
        e = dict(e, **layout(rows))
    head = rows[e["h"]]
    sub = rows[e["h2"]] if "h2" in e else None
    per, year = {}, None
    for i in range(max(len(head), len(sub or []))):
        a = head[i] if i < len(head) else None
        if sub is None:
            t = cell_period(a, e.get("xl"))
            if t:
                per[i] = t[0]
            continue
        m = re.match(r"\s*(\d{4})", str(a if a is not None else ""))
        if m:
            year = int(m.group(1))
        s = str(sub[i]).strip() if i < len(sub) and sub[i] is not None else ""
        q = N.part_of_year(s) or N.part_of_year(re.sub(r"[*)\s]+$", "", s)) or N.part_of_year(re.sub(r"[*)\d\s]+$", "", s))
        if year and q:
            per[i] = N.ymd(year, q[1] if q[0] == "M" else q[1] * 3 - 2)
    want = re.compile(e["w"], re.I) if e.get("w") else None
    cols = e["lab"] if isinstance(e["lab"], list) else [e["lab"]]
    out, seen, top = [], set(), ""
    for r in rows[max(e["h"], e.get("h2", 0)) + 1:e.get("last")]:
        lab = ", ".join(x for x in (N.clean(r[i]) for i in cols if i < len(r) and r[i] not in (None, "")) if x).strip(" -:")
        if not lab or not re.search(r"[^\W\d_]{2}", lab):
            continue
        obs = [(d[:8] + "01", cell(r[i])) for i, d in per.items() if i < len(r)]
        obs = [o for o in obs if o[1] is not None]
        if len(obs) < 6 or not any(v for _, v in obs):
            top = lab if e.get("ctx") and len(obs) == 0 else top
            continue
        full = top + ", " + lab if e.get("ctx") and top and (lab.lower() in seen or re.match(r"(index|change|total)\b", lab, re.I)) else lab
        if (want and not want.search(full)) or full.lower() in seen:
            continue
        seen.add(full.lower())
        said = ", ".join(french(N.clean(r[i])) for i in cols if i < len(r) and r[i] not in (None, "")) if e.get("fr") else full
        if said.isupper() and len(said) > 5:
            said = said[:1] + said[1:].lower()
        out.append({"id": N.slugid(e["t"] + "." + full[:70]), "name": e["n"] + ", " + said, "unit": e.get("un"), "freq": e["f"], "cat": e["c"], "obs": obs})
    return N.finish(out)[:e.get("max", 80)]


def oil_bulletin(net, e):
    """The European Commission's weekly oil bulletin, whole history: the first row holds <country>_price_with_tax_<fuel>, dates run down."""
    from ns_read import xlsx_rows
    page = html.unescape(net.text("https://energy.ec.europa.eu/data-and-analysis/weekly-oil-bulletin_en", wall=100))
    m = re.search(r'["\'](\S*Weekly_Oil_Bulletin_Prices_History[^"\'\s]*\.xlsx)', page)
    if not m:
        raise RuntimeError("the bulletin page no longer links the history workbook")
    raw = net.get(urllib.parse.urljoin("https://energy.ec.europa.eu/", m.group(1)), wall=200)
    return oil_rows(xlsx_rows(raw, "with taxes"), " with taxes") + oil_rows(xlsx_rows(raw, "wo taxes"), " without taxes")


EU2 = {"AT": "Austria", "BE": "Belgium", "BG": "Bulgaria", "CY": "Cyprus", "CZ": "Czech Republic", "DE": "Germany", "DK": "Denmark", "EE": "Estonia", "ES": "Spain", "FI": "Finland", "FR": "France", "GR": "Greece",
       "HR": "Croatia", "HU": "Hungary", "IE": "Ireland", "IT": "Italy", "LT": "Lithuania", "LU": "Luxembourg", "LV": "Latvia", "MT": "Malta", "NL": "Netherlands", "PL": "Poland", "PT": "Portugal", "RO": "Romania",
       "SE": "Sweden", "SI": "Slovenia", "SK": "Slovakia", "UK": "United Kingdom", "EU": "European Union", "EUR": "Euro Area"}
FUEL = {"euro95": ("Gasoline price (Euro 95)", "euros per 1,000 litres"), "diesel": ("Diesel price", "euros per 1,000 litres"), "heating": ("Heating oil price", "euros per 1,000 litres"), "LPG": ("LPG motor fuel price", "euros per 1,000 litres")}


def oil_rows(rows, how):
    out = []
    for i, h in enumerate(rows[0]):
        m = re.match(r"([A-Z]{2,3})_price_w\w*_tax_(\w+)", str(h or ""))
        f = next((FUEL[k] for k in FUEL if m and m.group(2).lower().startswith(k.lower())), None)
        if not m or not f or m.group(1) not in EU2:
            continue
        obs = [(xl_date(r[0]), N.num(r[i])) for r in rows[1:] if r and i < len(r) and xl_date(r[0])]
        out.append({"id": "%s.%s.%s" % (m.group(1), m.group(2)[:7], "T" if how == " with taxes" else "N"), "name": "%s: %s,%s" % (EU2[m.group(1)], f[0], how), "unit": f[1], "freq": "W", "cat": "energy",
                    "obs": [o for o in obs if o[1]]})
    return N.finish(out, 20)


ROMAN = {"I": 1, "II": 2, "III": 3, "IV": 4}


def uz_rows(d, e):
    """Uzbekistan's indicator file: one row per class or region, one key per period (2024, 2024-M01 with a Cyrillic M, 2024-Q1)."""
    d = d[0] if isinstance(d, list) else d
    rows = d.get("data") or []
    rep = [r for r in rows if str(r.get("Code")) == "1700"]               # rows are regions: keep the republic
    rows = rep or [r for r in rows if len(re.sub(r"\D", "", str(r.get("Code") or ""))) <= e.get("deep", 2)][:e.get("max", 40)]
    out = []
    for i, r in enumerate(rows):
        obs = []
        for k, v in r.items():
            m = re.match(r"^(\d{4})(?:\s*-?\s*\D{0,2}?(\d{1,2}|IV|I{1,3})\D*)?$", str(k).strip())
            if not m:
                continue
            q = ROMAN.get(m.group(2)) or (int(m.group(2)) if m.group(2) else None)
            if (e["f"] == "A") != (q is None):
                continue
            mth = 1 if q is None else (q if e["f"] == "M" else 3 * q - 2)
            if 1 <= mth <= 12:
                obs.append(("%s-%02d-01" % (m.group(1), mth), N.num(v)))
        if e.get("cum"):                                                  # the office counts from January: each period alone is the step
            c = {d: v for d, v in obs if v is not None}
            step = 1 if e["f"] == "M" else 3
            obs = [(d, v if d[5:7] == "01" else v - c[b]) for d, v in sorted(c.items()) for b in [d[:5] + "%02d-01" % (int(d[5:7]) - step)] if d[5:7] == "01" or b in c]
        if e.get("less"):                                                 # 104.2 with a year earlier at 100 is a change of 4.2 percent
            obs = [(d, None if v is None else round(v - e["less"], 6)) for d, v in obs]
        lab = N.clean(r.get("Klassifikator_en") or r.get("Klassifikator") or "")
        whole = rep or i == 0
        out.append({"id": N.slugid("%s.%s" % (e["t"], "T" if whole else (r.get("Code") or lab))), "name": e["n"] if whole else "%s, %s" % (e["n"], lab[:1].upper() + lab[1:].lower() if lab.isupper() else lab), "unit": e.get("un"),
                    "freq": e["f"], "cat": e["c"], "obs": [o for o in obs if o[1] is not None]})
    return N.finish(out, e.get("min", 6))


def uz(net, e):
    """Uzbekistan's statistics office: one indicator's file, the whole republic."""
    return uz_rows(net.json("https://api.siat.stat.uz/media/uploads/sdmx/sdmx_data_%s.json" % e["t"], timeout=60), e)


def kz_obs(row, f):
    """Kazakhstan's row: y<month><year> holds the value of the period that ends in that month."""
    out = []
    for k, v in row.items():
        m = re.fullmatch(r"y(\d{2})(\d{4})", k)
        x = N.num(v)
        if m and x is not None and 1 <= int(m.group(1)) <= 12:
            mm = int(m.group(1))
            out.append(("%s-%02d-01" % (m.group(2), 1 if f == "A" else mm - 2 if f == "Q" else mm), x))
    return [o for o in out if o[0][5:7] > "00"]


def kz(net, e):
    """Kazakhstan's bureau of statistics (its own service): the whole republic, and with `kids` the parts of one classification.
    `m` = [[terms joined with commas, name, unit(, place of the classification to open)], ...]."""
    out = []
    for m in e["m"]:
        terms = m[0].split(",")
        base = "https://taldau.stat.gov.kz/en/Api/GetIndexTreeData?p_measure_id=1&p_index_id=%s&p_period_id=%s&p_terms=%s&p_dicIds=%s" % (e["t"], e["q"], m[0], e["d"])
        for at in [0] + ([m[3]] if len(m) > 3 else []):
            u = base + "&p_term_id=%s&idx=%d&p_parent_id=%s" % (terms[at], at, terms[at] if at else "")
            for r in (net.json(u, timeout=60) or [])[:1 if not at else 40]:
                lab = N.clean(r.get("text"))
                out.append({"id": N.slugid("%s.%s%s" % (e["t"], terms[-1] if len(e["m"]) > 1 else "T", "." + str(r.get("id")) if at else "")) + ("" if e.get("one", 1) else "." + e["f"]),
                            "name": m[1] + (", " + lab[:1].lower() + lab[1:] if at else ""), "unit": m[2], "freq": e["f"], "cat": e["c"], "obs": [(d, round(v / e.get("by", 1) - (100 if m[2] == "percent" and v > 40 else 0), 6)) for d, v in kz_obs(r, e["f"])]})
    return N.finish(out, 6)


def macau_rows(doc, m, f):
    """`m` = {number: [name, unit(, factor)]}."""
    out = []
    for g in doc.get("Value") or []:
        k = str(g.get("indicatorId"))
        if k not in m:
            continue
        obs = []
        for o in g.get("dsecIndicatorData") or []:
            p, v = o.get("PeriodID"), N.num(o.get("IndicatorValue"))
            if v is None or not o.get("Year") or any("No figure" in str(x.get("DescriptionEngl") or "") or "\u6c92\u6709\u6578\u5b57" in str(x.get("Description") or "") for x in o.get("AssociatedRemark") or []):
                continue
            mm = 1 if f == "A" and p is None else p if f == "M" and p and p <= 12 else (p - 21) * 3 + 1 if f == "Q" and p and 21 <= p <= 24 else None
            if mm:
                obs.append(("%s-%02d-01" % (o["Year"], mm), v))
        out.append({"id": k, "name": m[k][0], "unit": m[k][1], "freq": f, "cat": m[k][2], "obs": obs})
    return N.finish(out, 6)


def macau(net, e):
    """Macau's statistics office (the service behind its own time series page)."""
    ids, out = [int(k) for k in e["m"]], []
    for i in range(0, len(ids), 8):
        body = {"indicator_ids": ids[i:i + 8], "language": "en-US", "types": ["VAL"] * len(ids[i:i + 8]), "dataPeriods": [{"M": "Monthly", "Q": "Quarterly", "A": "Yearly"}[e["f"]]], "fromYear": 1980,
                "toYear": date.today().year}
        out += macau_rows(net.json("https://www.dsec.gov.mo/TimeSeriesApi/App/IndicatorValue/LatestSameEndPeriodv3", data=json.dumps(body).encode(), headers={"Content-Type": "application/json"}, timeout=90), e["m"], e["f"])
    return out


def buba_obs(x):
    """The Bundesbank's SDMX answer: dates and values in the unit the series names (its power of ten applied)."""
    ml = re.search(r'id="BBK_UNIT_MULT" value="(\d+)"', x)
    f = 10 ** int(ml.group(1)) if ml else 1
    out = []
    for o in re.findall(r"<generic:Obs(?:\s[^>]*)?>(.*?)</generic:Obs>", x, re.S):
        d, v = re.search(r'ObsDimension[^>]*? value="([^"]+)"', o), re.search(r'ObsValue[^>]*? value="([^"]+)"', o)
        q, n = N.period(d.group(1)) if d else None, N.num(v.group(1)) if v else None
        if q and n is not None:
            out.append((q[0], n * f))
    return out


DE_UNIT = {"Anzahl": "number", "Prozent": "percent", "%": "percent", "Anteil": "percent", "% p.a.": "percent", "vH": "percent", "Mrd EUR": "euros, billions", "Mio EUR": "euros, millions", "EUR": "euros", "EURO": "euros", "Euro": "euros", "eur": "euros", "euro": "euros", "Durchschnitt=100": "index",
           "Tsd": "thousands", "Tsd Personen": "people, thousands", "Personen": "people", "Stunden": "hours"}
DROP = {"germany", "absolute value", "total", "all", "s1", "calculation method not applicable"}


def buba_name(t):
    """'Employed persons / Germany / Absolute value / Calendar and seasonally adjusted' -> 'Employed persons, seasonally adjusted'."""
    parts, out = [N.clean(x) for x in html.unescape(t).split(" / ")], []
    for x in parts:
        low = x.lower()
        if not x or low in DROP or low.startswith("unadjusted") or low.startswith("neither seasonally"):
            continue
        x = "seasonally adjusted" if "seasonally" in low and "adjust" in low else x
        if x.lower() not in [y.lower() for y in out]:
            out.append(x)
    return ", ".join(out).replace(" pursuant to section 16 Social Security Code III", "").replace(", Social Security Code III and Social Security Code II", "")


def buba_rows(x, e):
    """`x` the answer as it came (bytes, up to 160 MB) or as text.  One series is taken apart at a time, and only the best `max` are held."""
    x = x.encode() if isinstance(x, str) else x
    most = e.get("max", 400)
    best = lambda rows: N.finish(sorted(rows, key=lambda s: ("WMQSA".find(s["freq"]), "unadj" in s["name"])), 6)[:most]
    want, drop = re.compile(e.get("w") or "."), re.compile(e["not"]) if e.get("not") else None
    out = []
    for m in re.finditer(rb"<generic:Series\b.*?</generic:Series>", x, re.S):
        s = m.group(0).decode("utf-8", "replace")
        head = dict(re.findall(r'<generic:Value id="(\w+)" value="([^"]*)"', s[:s.find("<generic:Obs")]))
        key = head.get("BBK_ID", "").split(".", 1)[-1]
        name = buba_name(head.get("BBK_TITLE_ENG") or head.get("BBK_TITLE") or "")
        if not key or not name or not want.search(key + " " + name) or (drop and drop.search(key + " " + name)):
            continue
        u = html.unescape(head.get("BBK_UNIT_ENG") or head.get("BBK_UNIT") or "")
        u = DE_UNIT.get(u) or (re.sub(r"\s*=\s*100", " = 100", u) if u else None)
        if u and head.get("BBK_UNIT_MULT", "0") != "0":                   # the values were made whole: so is the unit
            u = u.replace(", billions", "").replace(", millions", "").replace(", thousands", "").replace("thousands", "number")
        for tail, said in (e.get("say") or {}).items():                   # rows the office titles only by their chapter
            if key.endswith(tail):
                name = said + (", seasonally adjusted" if ".S." in key or ".Y." in key else "")
        name = re.sub(r"^Germany/", "", name) + (", long series" if key.endswith(".L") else "")
        name = re.sub(r", SU[A-Z]?\d{2,4}\w*$", "", name)
        out.append({"id": N.slugid(e["t"] + "." + key), "name": name[:290], "unit": u, "freq": {"H": "S"}.get(key[0], key[0]), "cat": e["c"], "obs": buba_obs(s)})
        if len(out) >= 2 * most + 100:
            out = best(out)
    return best(out)


def buba(net, e):
    """Bundesbank: a whole open data flow, or the part of it a series key names."""
    return buba_rows(net.get("https://api.statistiken.bundesbank.de/rest/data/%s%s" % (e["t"], "/" + e["key"] if e.get("key") else ""), timeout=120, wall=280), e)


def grid(net, e):
    """A workbook at one address, or the newest one a page links (`page` + `l`)."""
    u = e.get("u")
    if e.get("page"):
        page = html.unescape(net.text(e["page"], wall=100)).replace("\\/", "/")
        links = [x for x in dict.fromkeys(re.findall(r'["\'(]([^"\'()<>\s]{4,300}\.xlsx?(?:\?[^"\'<>\s]{0,80})?)["\')]', page, re.I)) if re.search(e["l"], x, re.I)]
        if not links:
            raise RuntimeError("no workbook like %s on the page" % e["l"])
        u = urllib.parse.urljoin(e["page"], links[-1 if e.get("newest") == "last" else 0].replace(" ", "%20"))
    rows = book(net.get(u, wall=200), e.get("sheet"))
    if e.get("find"):                                                     # the heading row moves when a note is added above it
        at = next((i for i, r in enumerate(rows) if any(re.search(e["find"], str(x or ""), re.I) for x in r)), None)
        if at is None:
            raise RuntimeError("no row like %s" % e["find"])
        rows = rows[at:]
    return grid_down(rows, e) if e.get("cols") else grid_across(rows, e)


_MON = {m: i for i, m in enumerate(("january february march april may june july august september october november december").split(), 1)}


def _newest(links):
    """The link whose words name the latest month and year (release pages called ...-november-2026), else the first."""
    def key(x):
        m = re.search(r"(january|february|march|april|may|june|july|august|september|october|november|december)[-_ ]+(\d{4})", x, re.I)
        return (int(m.group(2)), _MON[m.group(1).lower()]) if m else (0, 0)
    return max(links, key=key) if any(key(x) != (0, 0) for x in links) else links[0]


def csvlink(net, e):
    """A CSV whose address changes with every release: start at `page`, follow the link matching each regex in `hops` (the newest
    month where links name one), and read the CSV found last like csvfile does."""
    import ns_read as NR
    u = e["page"]
    for rx in e["hops"]:
        page = html.unescape(net.text(u, wall=100)).replace("\\/", "/")
        links = [x for x in dict.fromkeys(re.findall(r'["\'(]([^"\'()<>\s]{4,400})["\')]', page)) if re.search(rx, x, re.I)]
        if not links:
            raise RuntimeError("no link like %s on %s" % (rx, u))
        u = urllib.parse.urljoin(u, _newest(links).replace(" ", "%20"))
    return NR.csvfile(net, dict(e, u=u))


def ifo_vintage(net, e):
    """ifo's real-time workbook (one sheet a measure, months down, one column a release): the newest release's value for every
    month, i.e. the rightmost figure in each row.  `sheets` = [[sheet regex, id, name, unit], ...]."""
    import zipfile
    raw = net.get(e["u"], wall=200)
    names = re.findall(r'<sheet\b[^>]*name="([^"]+)"', zipfile.ZipFile(io.BytesIO(raw)).read("xl/workbook.xml").decode("utf-8", "replace"))
    out = []
    for rx, sid, name, unit in e["sheets"]:
        sh = next((n for n in names if re.search(rx, n, re.I)), None)
        if not sh:
            continue
        obs = []
        for r in book(raw, "^%s$" % re.escape(sh)):
            if not r:
                continue
            p = N.period(r[0])
            if not p:
                continue
            v = next((N.num(x) for x in reversed(r[1:]) if N.num(x) is not None), None)
            if v is not None:
                obs.append((p[0], v))
        out.append({"id": sid, "name": name, "unit": unit, "freq": "M", "cat": e["c"], "obs": obs})
    return N.finish(out)


NBP_RATES = {"ref": "Reference rate", "lom": "Lombard rate", "dep": "Deposit rate", "red": "Rediscount rate", "dys": "Discount rate"}


def nbp_rows(texts, today=None):
    """Narodowy Bank Polski's base rates: every decision in its archive file (from 1998) and the current file, as the rate in force at
    the end of each month, so a month with no decision carries the last one on."""
    today = today or date.today()
    steps = {k: {} for k in NBP_RATES}
    for txt in texts:
        for at, body in re.findall(r'<pozycje\s+obowiazuje_od="(\d{4}-\d{2}-\d{2})"\s*>(.*?)</pozycje>', txt, re.S):
            for k, v in re.findall(r'<pozycja\s+id="(\w+)"\s+oprocentowanie="([\d,\.]+)"', body):
                if k in steps:
                    steps[k][at] = float(v.replace(",", "."))
        for k, v, at in re.findall(r'<pozycja\s+id="(\w+)"[^>]*?oprocentowanie="([\d,\.]+)"\s+obowiazuje_od="(\d{4}-\d{2}-\d{2})"', txt, re.S):
            if k in steps:
                steps[k][at] = float(v.replace(",", "."))
    out = []
    for k, ch in steps.items():
        if not ch:
            continue
        ds = sorted(ch)
        y, m = int(ds[0][:4]), int(ds[0][5:7])
        obs, i, cur = [], 0, None
        while (y, m) <= (today.year, today.month):
            end = "%04d-%02d-31" % (y, m)
            while i < len(ds) and ds[i] <= end:
                cur = ch[ds[i]]
                i += 1
            obs.append(["%04d-%02d-01" % (y, m), cur])
            m += 1
            if m > 12:
                y, m = y + 1, 1
        out.append({"id": "rates." + k, "name": "Poland: " + NBP_RATES[k] + " (National Bank of Poland, in force at month end)", "unit": "Percent", "freq": "M", "cat": "rates", "obs": obs})
    return N.finish(out)


def nbp(net, e):
    """National Bank of Poland's base rates (archive + current XML files, no key)."""
    return nbp_rows([net.text("https://static.nbp.pl/dane/stopy/stopy_procentowe_archiwum.xml", wall=60), net.text("https://static.nbp.pl/dane/stopy/stopy_procentowe.xml", wall=60)])


def boe_rows(txt, names):
    """Bank of England database CSV (DATE, one column a series code) -> one monthly series a code."""
    lines = [x.split(",") for x in txt.strip().splitlines() if x.strip()]
    if not lines:
        return []
    hdr = [h.strip() for h in lines[0]]
    out = []
    for j, code in enumerate(hdr[1:], 1):
        if code not in names:
            continue
        nm, unit = names[code]
        obs = []
        for r in lines[1:]:
            if len(r) > j:
                try:
                    from datetime import datetime as _dt
                    d = _dt.strptime(r[0].strip(), "%d %b %Y").strftime("%Y-%m-01")
                except ValueError:
                    continue
                v = N.num(r[j].strip())
                if v is not None:
                    obs.append([d, v])
        out.append({"id": code, "name": "United Kingdom: " + nm, "unit": unit, "freq": "M", "cat": "money", "obs": obs})
    return N.finish(out)


def boe(net, e):
    """Bank of England's statistical database: the chosen series codes, whole history, one CSV (no key)."""
    names = {c: (n, u) for c, n, u in e["codes"]}
    u = ("https://www.bankofengland.co.uk/boeapps/database/_iadb-fromshowcolumns.asp?csv.x=yes&Datefrom=01/Jan/1963&Dateto=now"
         "&SeriesCodes=%s&CSVF=TN&UsingCodes=Y&VPD=Y&VFD=N" % ",".join(names))
    return boe_rows(net.text(u, wall=90), names)


def csd_rows(doc, e):
    """Hong Kong Census and Statistics Department API table -> the series picked by `pick` ({field: value}), one a picked row set."""
    out = []
    for sid, name, unit, pick in e["series"]:
        obs = []
        for x in doc.get("dataSet") or []:
            if all(str(x.get(k)) == str(v) for k, v in pick.items()):
                per, f = str(x.get("period") or ""), x.get("freq")
                v = N.num(x.get("figure"))
                if v is None or len(per) < 6:
                    continue
                y, m = int(per[:4]), int(per[4:6])
                if f == "Q":
                    m = (m - 1) // 3 * 3 + 1
                obs.append(["%04d-%02d-01" % (y, m), v])
        out.append({"id": sid, "name": "Hong Kong: " + name, "unit": unit, "freq": e.get("f", "Q"), "cat": e.get("c", "business"), "obs": obs})
    return N.finish(out)


def csd(net, e):
    """Hong Kong C&SD's own API, one table (no key)."""
    return csd_rows(json.loads(net.text("https://www.censtatd.gov.hk/api/get.php?id=%s&lang=en&full_series=1" % e["t"], wall=90)), e)


BCEAO_CU = [("BJ", "Benin"), ("BF", "Burkina Faso"), ("CI", "Cote d'Ivoire"), ("GW", "Guinea-Bissau"), ("ML", "Mali"), ("NE", "Niger"), ("SN", "Senegal"), ("TG", "Togo"), ("UEMOA", "WAEMU union")]


def bceao_cu_rows(text):
    """Table 7.3 of BCEAO's quarterly statistics bulletin (capacity utilisation of firms, per cent): a year and quarter (or a quarter
    alone, the year carried down) followed by one figure per country and the union; the table stops at its change lines."""
    hdr = re.search(r"^.*B[ée]nin.*Burkina.*$", text, re.M)
    if not hdr:
        return []
    start = hdr.start()
    cols = {k: [] for k, _ in BCEAO_CU}
    year = None
    for ln in text[start:].splitlines()[1:]:
        ln = ln.strip()
        if ln.startswith("Variation") or ln.startswith("Tableau"):
            break
        m = re.match(r"^(?:(\d{4})\s+)?T([1-4])\s*(?:\(\*\))?\s+((?:-?\d+,\d+\s*){9})$", ln)
        if not m:
            continue
        year = int(m.group(1)) if m.group(1) else year
        if year is None:
            continue
        vals = [float(x.replace(",", ".")) for x in m.group(3).split()]
        d = "%04d-%02d-01" % (year, (int(m.group(2)) - 1) * 3 + 1)
        for (k, _), v in zip(BCEAO_CU, vals):
            cols[k].append([d, v])
    return N.finish([{"id": "cu." + k, "name": "%s: capacity utilisation of firms (BCEAO quarterly statistics bulletin, table 7.3)" % nm, "unit": "Percent",
                      "freq": "Q", "cat": "business", "obs": cols[k]} for k, nm in BCEAO_CU], min_obs=4)


def bceao_cu(net, e):
    """BCEAO's newest quarterly statistics bulletin (PDF; its address changes each issue): found from the publication page, newest file
    folder first, read with the pypdf copy kept in this engine; the first page whose table gives rows is used."""
    import pypdf
    page = net.text(e["page"], wall=60)
    links = list(dict.fromkeys(re.findall(r'href="([^"]*Bulletin[^"]*Trimestriel[^"]*\.pdf)"', page, re.I)))
    if not links:
        raise RuntimeError("no bulletin link on the publication page")
    links.sort(key=lambda x: (re.search(r"/files/(\d{4}-\d{2})/", x) or re.search(r"()", x)).group(1), reverse=True)
    seen = []
    for link in links[:3]:
        u = urllib.parse.urljoin(e["page"], link)
        pdf = pypdf.PdfReader(io.BytesIO(net.get(u, wall=120)))
        seen.append("%s:%d pages" % (link.rsplit("/", 1)[-1][:60], len(pdf.pages)))
        for p in pdf.pages:
            t = p.extract_text() or ""
            if "Burkina" in t and re.search(r"utilisation", t, re.I) and re.search(r"7\.3", t):
                rows = bceao_cu_rows(t)
                if rows:
                    return rows
    raise RuntimeError("table 7.3 not found in %s" % "; ".join(seen))


READ = {"bceao_cu": bceao_cu, "boe": boe, "csd": csd, "nbp": nbp, "kz": kz, "macau": macau, "buba": buba, "oil_bulletin": oil_bulletin, "uz": uz, "recs": recs, "saudi": saudi, "nz": nz, "sarb": sarb, "grid": grid, "ifo_vintage": ifo_vintage, "csvlink": csvlink}
