"""ns_more - readers for the smaller publishers' own ways of answering: open data portals that send plain records (Saudi Arabia, Bahrain,
Qatar, Nigeria), New Zealand's long CSV files, South Africa's code service, and workbooks laid out as grids.  Same contract as ns_read."""
import csv
import html
import io
import re
import urllib.parse
import zipfile

import ns_core as N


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
        q = N.part_of_year(re.sub(r"\s*\d{4}$", "", t))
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
        cls = tuple(N.clean(r.get(b)) for b in e.get("by") or [])
        for col, nm in e["m"].items():
            v = N.num(r.get(col))
            if v is not None:
                acc.setdefault((cls, col, nm, fr), {})[t[0]] = v
    vary = [i for i in range(len(e.get("by") or [])) if len({k[0][i] for k in acc}) > 1]
    out = []
    for (cls, col, nm, fr), o in acc.items():
        labs = [cls[i] for i in vary if cls[i]]
        unit = e.get("un")
        if isinstance(unit, dict):
            unit = unit.get(col)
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
    for r in csv.DictReader(io.StringIO(raw.lstrip("\ufeff"))):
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
    raw = net.get(urllib.parse.urljoin(NZ_PAGE, links[0]), wall=200)
    if raw[:2] == b"PK":
        z = zipfile.ZipFile(io.BytesIO(raw))
        names = [x for x in z.namelist() if x.lower().endswith(".csv")]
        name = next((x for x in names if re.search(e.get("f") or ".", x, re.I)), names[0])
        raw = z.read(name)
    return nz_rows(raw.decode("utf-8-sig", "replace"), e)[:e.get("max", 300)]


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
        out.append({"id": N.slugid(e["t"] + "." + full[:70]), "name": e["n"] + ", " + full, "unit": e.get("un"), "freq": e["f"], "cat": e["c"], "obs": obs})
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
        lab = N.clean(r.get("Klassifikator_en") or r.get("Klassifikator") or "")
        whole = rep or i == 0
        out.append({"id": N.slugid("%s.%s" % (e["t"], "T" if whole else (r.get("Code") or lab))), "name": e["n"] if whole else "%s, %s" % (e["n"], lab[:1].upper() + lab[1:].lower() if lab.isupper() else lab), "unit": e.get("un"),
                    "freq": e["f"], "cat": e["c"], "obs": [o for o in obs if o[1] is not None]})
    return N.finish(out, e.get("min", 6))


def uz(net, e):
    """Uzbekistan's statistics office: one indicator's file, the whole republic."""
    return uz_rows(net.json("https://api.siat.stat.uz/media/uploads/sdmx/sdmx_data_%s.json" % e["t"], timeout=60), e)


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


READ = {"oil_bulletin": oil_bulletin, "uz": uz, "recs": recs, "saudi": saudi, "nz": nz, "sarb": sarb, "grid": grid}
