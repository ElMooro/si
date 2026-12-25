"""justhodl-manufacturing - manufacturing, capacity use and industrial output: where the US factory cycle stands, where
it is heading, and how the rest of the world's factories compare.

Khalid, 2026-12-12: "I was thinking manufacturing and capacity utilization and industrial output should have their own
engine and also would metals demand for ex help us predict which industries are booming and which are bust"

Free official sources only (FRED copies unless noted): Federal Reserve G.17 output and capacity use by market and
industry group, Census M3 orders, shipments, backlog and inventories, the New York, Philadelphia and Dallas Fed
manufacturing surveys, the Richmond Fed survey (its own workbook), BLS factory payrolls, hours and overtime, Cass
freight and rail carloads, IMF metal prices and BLS metal producer prices, AISI weekly raw steel output (banked here
week by week), OECD manufacturing production for other countries (warehouse copy).

Two readings:
  - strength now: output on the year, the change in capacity use, factory payroll momentum and the regional survey
    average, each against its own history;
  - cycle ahead: a combination fixed in advance from the factory-cycle literature (regional survey average,
    book-to-bill, capital goods orders momentum, inventories-to-shipments falling, hours rising) and tested against
    manufacturing output over the following year, 1996-2009 and then 2010 onward. The test is rerun on every build and
    published with the reading.

The metals question was tested separately (see METALS_TEST): metals demand added to the industry ranking improves
the 1996-2009 fit but adds little after 2010 and nothing since 2018, so it informs this page but is not in the
industry-cycle ranking. A live time-series check of metals against next-year manufacturing output is rerun each build.

Writes data/manufacturing.json and data/manufacturing/history.json (monthly since 2000 for the charts); banks AISI weeks
at data/manufacturing/aisi-bank.json; logs a graded signal (manufacturing_cycle) on XLI vs SPY when a new data month
moves the cycle-ahead score past 65 or below 35.
"""
try:  # FRED first, the publisher's own number when FRED is missing or late (aws/shared/direct_stand_in)
    import direct_stand_in  # noqa: F401
except Exception:  # noqa: BLE001 - it never blocks the engine
    pass
from datetime import date, datetime, timezone
import csv
import gzip
import io
import json
import math
import os
import re
import time
import urllib.error
import urllib.parse
import urllib.request
import zipfile

import mf_catalog as C

ENGINE = "justhodl-manufacturing"
VERSION = "1.0.2"
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
DOCUMENT = "data/manufacturing.json"
HISTORY = "data/manufacturing/history.json"
STATE = "data/manufacturing/_state.json"
AISI_BANK = "data/manufacturing/aisi-bank.json"
SIGNAL_TYPE = "manufacturing_cycle"
UA = "JustHodl-research/1.0 (+https://justhodl.ai)"
BROWSER_UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0 Safari/537.36"
HISTORY_FROM = "2000-01"
BOOM, BUST = 65.0, 35.0
MIN_HIST = 48
CLIP = 3.0
IN_SAMPLE = ("1996-01", "2009-12")
OUT_OF_SAMPLE = ("2010-01", None)
FORWARD_PARTS = {"regional": ("Regional Fed survey average (activity)", 1.0),
                 "book_to_bill": ("Book-to-bill (orders vs shipments, against its past year)", 1.0),
                 "capital_orders_3m": ("Capital goods orders, 3-month growth", 1.0),
                 "inv_ship_6m": ("Inventories to shipments, 6-month change (falling is good)", -1.0),
                 "hours_6m": ("Factory weekly hours, 6-month change", 1.0)}
STRENGTH_PARTS = {"ip_yoy": ("Manufacturing output on the year (3-month average)", 1.0),
                  "cu_6m": ("Capacity use, 6-month change", 1.0),
                  "jobs_3m": ("Factory payrolls, 3-month growth", 1.0),
                  "regional": ("Regional Fed survey average (activity)", 1.0)}

# Research run 2026-12-12 (task "manufacturing engine"), on the industry-cycle panel of 24 manufacturing industries:
# a metals-demand term (each industry's 1996-2009 sensitivity to metals momentum x that month's metals momentum)
# added to the industry-cycle boom/bust ranking. Rank correlation with next-year output vs all manufacturing.
METALS_TEST = {
    "asked": "Does metals demand help predict which industries boom and which bust?",
    "run": "2026-12-12",
    "method": "Each industry's sensitivity to metals momentum was estimated on 1996-2009 only, then a metals term "
              "(sensitivity x the month's metals momentum) was added to the existing industry boom/bust ranking and "
              "the ranking was scored on 2010 onward, unchanged.",
    "baseline": {"in_sample_ic": 0.182, "out_of_sample_ic": 0.155, "out_2010_2017": 0.135, "out_2018_on": 0.176},
    "rows": [
        {"variant": "Broad metals basket fixed in advance (metal prices, copper, aluminum, metal producer prices, "
                    "primary metals orders), quarter weight", "in_sample_ic": 0.245, "out_of_sample_ic": 0.161,
         "out_2010_2017": 0.153, "out_2018_on": 0.170},
        {"variant": "Same basket, half weight", "in_sample_ic": 0.260, "out_of_sample_ic": 0.157,
         "out_2010_2017": 0.164, "out_2018_on": 0.150},
        {"variant": "IMF metals price index alone, half weight (best after the fact)", "in_sample_ic": 0.251,
         "out_of_sample_ic": 0.191, "out_2010_2017": 0.211, "out_2018_on": 0.171},
        {"variant": "Primary metals orders alone, half weight (best on 1996-2009)", "in_sample_ic": 0.298,
         "out_of_sample_ic": 0.148},
        {"variant": "Steel mill prices alone, half weight", "in_sample_ic": 0.236, "out_of_sample_ic": 0.096},
    ],
    "verdict": "Not added to the industry ranking. Metals demand fits 1996-2009 well (rank correlation 0.18 to about "
               "0.25) but after 2010 the version fixed in advance adds almost nothing (0.155 to 0.161) and since 2018 it "
               "makes the ranking slightly worse. Only the metals price index alone looks better after 2010, and it was "
               "picked by looking at those years. For the whole factory sector, metal prices barely lead output a year "
               "ahead (correlations near 0.1). Metals stay on this page as context: they move with the cycle rather "
               "than ahead of it.",
}


# ---------------------------------------------------------------- month helpers
def mi(m):
    return int(m[:4]) * 12 + int(m[5:7]) - 1


def ms(i):
    return "%04d-%02d" % (i // 12, i % 12 + 1)


def to_map(pts):
    out = {}
    for m, v in pts or []:
        if v is None:
            continue
        try:
            out[mi(m)] = float(v)
        except (TypeError, ValueError):
            pass
    return out


def rnd(v, n=2):
    return None if v is None else round(v, n)


def avg(s, i, n):
    vals = [s.get(j) for j in range(i - n + 1, i + 1)]
    if any(v is None for v in vals):
        return None
    return sum(vals) / n


def lg(a, b):
    if a is None or b is None or a <= 0 or b <= 0:
        return None
    return math.log(a / b)


def pc(g, times=1):
    """A log change as the percent change it stands for (0.1129 is 11.95%, not 11.3%), at a yearly rate when times is 4."""
    return None if g is None else (math.exp(g * times) - 1) * 100


def zscores(series, min_hist=MIN_HIST, clip=CLIP):
    """Each month's reading against the readings up to and including that month (no look-ahead)."""
    out, n, mean, m2 = {}, 0, 0.0, 0.0
    for i in sorted(series):
        x = series[i]
        n += 1
        d = x - mean
        mean += d / n
        m2 += d * (x - mean)
        if n >= min_hist:
            sd = math.sqrt(m2 / (n - 1)) if n > 1 else 0
            if sd > 0:
                out[i] = max(-clip, min(clip, (x - mean) / sd))
    return out


def to_score(z):
    return max(0.0, min(100.0, 50.0 + 50.0 * math.tanh(z / 1.6)))


def corr(xs, ys):
    n = len(xs)
    if n < 24:
        return None
    mx, my = sum(xs) / n, sum(ys) / n
    vx = sum((x - mx) ** 2 for x in xs)
    vy = sum((y - my) ** 2 for y in ys)
    if not vx or not vy:
        return None
    return sum((x - mx) * (y - my) for x, y in zip(xs, ys)) / math.sqrt(vx * vy)


# ---------------------------------------------------------------- doors
def http(url, timeout=45, tries=3, ua=UA, accept="*/*"):
    last = None
    for i in range(tries):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": ua, "Accept": accept})
            with urllib.request.urlopen(req, timeout=timeout) as r:
                raw = r.read()
            return gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw
        except urllib.error.HTTPError as e:
            last = "HTTP %s" % e.code
            if e.code in (400, 401, 403, 404):
                break
            time.sleep(2.0 * (i + 1) + (8 if e.code == 429 else 0))
        except Exception as e:  # noqa: BLE001 - a door that does not answer is reported, never raised
            last = type(e).__name__
            time.sleep(2.0 * (i + 1))
    raise RuntimeError(last or "no answer")


def fred(ids, key, start="1960-01-01", log=print, pause=0.55):
    out, missing = {}, []
    for sid in ids:
        url = "https://api.stlouisfed.org/fred/series/observations?" + urllib.parse.urlencode(
            {"series_id": sid, "api_key": key, "file_type": "json", "observation_start": start})
        try:
            d = json.loads(http(url, accept="application/json"))
            pts = []
            for o in d.get("observations", []):
                v = o.get("value")
                if v not in (None, ".", ""):
                    try:
                        pts.append((o["date"][:7], float(v)))
                    except ValueError:
                        pass
            if pts:
                out[sid] = pts
            else:
                missing.append("FRED %s: empty" % sid)
        except Exception as e:  # noqa: BLE001
            missing.append("FRED %s: %s" % (sid, str(e)[:40]))
        time.sleep(pause)
    log("[fred] %d of %d series answered" % (len(out), len(ids)))
    return out, missing


def xlsx_table(body, sheet_index=0):
    """First sheet of an xlsx workbook as rows of {column letter: text}, standard library only."""
    z = zipfile.ZipFile(io.BytesIO(body))
    shared = []
    if "xl/sharedStrings.xml" in z.namelist():
        x = z.read("xl/sharedStrings.xml").decode("utf-8", "replace")
        for si in re.findall(r"<si>(.*?)</si>", x, re.S):
            shared.append("".join(re.findall(r"<t[^>]*>(.*?)</t>", si, re.S)))
    sheets = sorted([n for n in z.namelist() if re.match(r"xl/worksheets/sheet\d+\.xml", n)],
                    key=lambda s: int(re.findall(r"\d+", s)[-1]))
    x = z.read(sheets[sheet_index]).decode("utf-8", "replace")
    rows = []
    for row in re.findall(r"<row[^>]*>(.*?)</row>", x, re.S):
        cells = {}
        for c in re.finditer(r'<c r="([A-Z]+)\d+"([^>]*?)(?:/>|>(.*?)</c>)', row, re.S):
            ref, attrs, inner = c.group(1), c.group(2), c.group(3) or ""
            v = re.search(r"<v>(.*?)</v>", inner, re.S)
            t = re.search(r't="(\w+)"', attrs)
            val = v.group(1) if v else "".join(re.findall(r"<t[^>]*>(.*?)</t>", inner, re.S))
            if t and t.group(1) == "s" and val.isdigit() and int(val) < len(shared):
                val = shared[int(val)]
            cells[ref] = val
        rows.append(cells)
    return rows


def richmond_from_rows(rows):
    """Richmond Fed workbook rows -> {field: [(YYYY-MM, value)]}. Dates are Excel serial numbers."""
    if not rows:
        return {}
    head = {v: k for k, v in rows[0].items()}
    cols = {f: head.get(name) for f, name in C.RICHMOND_COLS.items()}
    out = {f: [] for f in cols}
    for r in rows[1:]:
        try:
            d = date.fromordinal(date(1899, 12, 30).toordinal() + int(float(r.get("A"))))
        except (TypeError, ValueError):
            continue
        for f, col in cols.items():
            if not col:
                continue
            try:
                out[f].append((d.strftime("%Y-%m"), float(r.get(col))))
            except (TypeError, ValueError):
                pass
    return {f: v for f, v in out.items() if v}


AISI_RE = re.compile(r"week ending (?:on )?([A-Z][a-z]+ \d{1,2}, ?\d{4}),? domestic raw steel production was ([\d,]+) net tons,? "
                     r"(?:while|and) the capability utilization rate was ([\d.]+) ?(?:percent|%)", re.I)
AISI_YAGO = re.compile(r"Production was ([\d,]+) net tons in the week ending (?:on )?([A-Z][a-z]+ \d{1,2}, ?\d{4}),? (?:while|and) the "
                       r"capability utilization then was ([\d.]+) ?(?:percent|%)", re.I)


def parse_aisi(html):
    text = re.sub(r"<[^>]+>", " ", html or "")
    text = text.replace("&#8217;", "'").replace("&nbsp;", " ").replace("&#160;", " ").replace("\xa0", " ")
    text = re.sub(r"\s+", " ", text)
    text = re.sub(r" ([,.])", r"\1", text)
    out = []
    for rx in (AISI_RE, AISI_YAGO):
        for m in rx.finditer(text):
            if rx is AISI_RE:
                d, tons, util = m.group(1), m.group(2), m.group(3)
            else:
                tons, d, util = m.group(1), m.group(2), m.group(3)
            try:
                day = datetime.strptime(d, "%B %d, %Y").date().isoformat()
            except ValueError:
                continue
            out.append({"week": day, "tons": int(tons.replace(",", "")), "utilization": float(util), "current": rx is AISI_RE})
    return out


def aisi_snippet(html):
    """The page's own sentence about raw steel output, for the log when the reading cannot be parsed."""
    text = re.sub(r"\s+", " ", re.sub(r"<[^>]+>", " ", html or ""))
    i = text.lower().find("raw steel production")
    return text[max(0, i - 120):i + 260] if i >= 0 else "no 'raw steel production' sentence on the page"


def kei_from_csv(text):
    """OECD KEI warehouse CSV -> {area: {"index": [(m, v)], "yoy": [(m, v)]}} for manufacturing production (C)."""
    rd = csv.reader(io.StringIO(text))
    head = next(rd, [])
    ix = {h: i for i, h in enumerate(head)}
    need = ("MEASURE", "FREQ", "ACTIVITY", "TRANSFORMATION", "REF_AREA", "TIME_PERIOD", "OBS_VALUE")
    if any(k not in ix for k in need):
        return {}
    out = {}
    for row in rd:
        try:
            if row[ix["MEASURE"]] != "PRVM" or row[ix["FREQ"]] != "M" or row[ix["ACTIVITY"]] != "C":
                continue
            tr = row[ix["TRANSFORMATION"]]
            kind = "yoy" if tr == "GY" else "index" if tr == "_Z" else None
            if not kind:
                continue
            out.setdefault(row[ix["REF_AREA"]], {"index": [], "yoy": []})[kind].append(
                (row[ix["TIME_PERIOD"]][:7], float(row[ix["OBS_VALUE"]])))
        except (ValueError, IndexError):
            continue
    for a in out.values():
        for k in a:
            a[k].sort()
    return out


# ---------------------------------------------------------------- readings
def stats(pts, kind):
    """Latest reading of a series with the changes that suit its kind."""
    s = to_map(pts)
    if not s:
        return None
    i = max(s)
    v = s[i]
    out = {"month": ms(i), "value": rnd(v, 3 if kind == "ratio" else 2)}
    if kind in ("idx", "usd"):
        out["chg_1m_pct"] = rnd(pc(lg(v, s.get(i - 1))), 2)
        g3 = lg(avg(s, i, 3), avg(s, i - 3, 3))
        out["ann_3m_pct"] = rnd(pc(g3, 4), 1)
        y = lg(v, s.get(i - 12))
        out["yoy_pct"] = rnd(pc(y), 1)
        hi = max(s[j] for j in s if j > i - 120)
        out["vs_10y_high_pct"] = rnd((v / hi - 1) * 100, 1) if hi else None
    elif kind in ("pct", "ratio"):
        out["chg_1m"] = rnd(v - s[i - 1], 3) if i - 1 in s else None
        out["chg_12m"] = rnd(v - s[i - 12], 3) if i - 12 in s else None
        hist = [s[j] for j in s]
        out["long_run_avg"] = rnd(sum(hist) / len(hist), 2)
        out["vs_long_run"] = rnd(v - sum(hist) / len(hist), 2)
        out["percentile"] = rnd(sum(1 for x in hist if x <= v) / len(hist) * 100, 0)
        out["since"] = ms(min(s))
    elif kind == "di":
        out["avg_3m"] = rnd(avg(s, i, 3), 1)
        out["year_ago"] = rnd(s.get(i - 12), 1)
    return out


def rows_for(table, F):
    out = []
    for key, name, sid, kind in table:
        st = stats(F.get(sid), kind)
        out.append({"key": key, "name": name, "series": sid, "kind": kind, **(st or {"month": None})})
    return out


def regional_avg(F, richmond=None):
    """Average of the regional activity indexes each month (3-month averages), with at least two surveys."""
    maps = [to_map(F.get(d["activity"])) for _, _, d in C.SURVEYS if d.get("activity")]
    maps = [{i: avg(m, i, 3) for i in m if avg(m, i, 3) is not None} for m in maps if m]
    zs = [zscores(m) for m in maps]
    out_z, out_level = {}, {}
    for i in set().union(*[set(m) for m in maps]) if maps else []:
        vals = [m[i] for m in maps if i in m]
        if len(vals) >= 2 or (vals and i < mi("2001-07")):
            out_level[i] = sum(vals) / len(vals)
        zv = [z[i] for z in zs if i in z]
        if zv:
            out_z[i] = sum(zv) / len(zv)
    return out_level, out_z


def measures(F, regional_z):
    ip = to_map(F.get("IPMAN"))
    no, vs, ti = to_map(F.get("AMTMNO")), to_map(F.get("AMTMVS")), to_map(F.get("AMTMTI"))
    cap = to_map(F.get("ANDENO"))
    cu, emp, hrs = to_map(F.get("CUMFNS")), to_map(F.get("MANEMP")), to_map(F.get("AWHMAN"))
    m = {k: {} for k in ("book_to_bill", "capital_orders_3m", "inv_ship_6m", "hours_6m", "ip_yoy", "cu_6m", "jobs_3m")}
    btb = {}
    for i in no:
        a, b = avg(no, i, 3), avg(vs, i, 3)
        if a and b:
            btb[i] = a / b
    for i in btb:
        past = [btb.get(j) for j in range(i - 11, i + 1)]
        if all(p is not None for p in past):
            m["book_to_bill"][i] = (btb[i] - sum(past) / 12) * 100
    for i in cap:
        g = lg(avg(cap, i, 3), avg(cap, i - 3, 3))
        if g is not None:
            m["capital_orders_3m"][i] = g * 400
    isr = {i: ti[i] / vs[i] for i in ti if vs.get(i)}
    isr3 = {i: avg(isr, i, 3) for i in isr if avg(isr, i, 3) is not None}
    for i in isr3:
        if i - 6 in isr3:
            m["inv_ship_6m"][i] = (isr3[i] - isr3[i - 6]) * 100
    for i in hrs:
        a, b = avg(hrs, i, 3), avg(hrs, i - 6, 3)
        if a is not None and b is not None:
            m["hours_6m"][i] = a - b
    for i in ip:
        g = lg(avg(ip, i, 3), avg(ip, i - 12, 3))
        if g is not None:
            m["ip_yoy"][i] = g * 100
    for i in cu:
        a, b = avg(cu, i, 3), avg(cu, i - 6, 3)
        if a is not None and b is not None:
            m["cu_6m"][i] = a - b
    for i in emp:
        g = lg(avg(emp, i, 3), avg(emp, i - 3, 3))
        if g is not None:
            m["jobs_3m"][i] = g * 400
    z = {k: zscores(v) for k, v in m.items()}
    z["regional"] = regional_z
    return m, z


def composite(z, parts, need=3):
    months = set()
    for k in parts:
        months |= set(z.get(k) or {})
    out = {}
    for i in months:
        vals = [w * z[k][i] for k, (_, w) in parts.items() if i in (z.get(k) or {})]
        if len(vals) >= need:
            out[i] = sum(vals) / len(vals)
    return out


def current_month(comp, z, parts):
    """Latest month at which every part that is still publishing (within 4 months of the newest) has a reading."""
    if not comp:
        return None
    ends = [max(z[k]) for k in parts if z.get(k)]
    newest = max(ends)
    i = min(e for e in ends if e >= newest - 4)
    while i >= min(comp) and i not in comp:
        i -= 1
    return i if i in comp else max(comp)


def stage_of(fwd, strength):
    if fwd is None:
        return None
    if fwd >= BOOM:
        return "Booming" if (strength or 50) >= 50 else "About to boom"
    if fwd <= BUST:
        return "Busting" if (strength or 50) < 50 else "About to bust"
    return "Leaning up" if fwd >= 50 else "Leaning down"


def forward_growth(ip, i, horizon=12, skip=1):
    g = lg(ip.get(i + skip + horizon), ip.get(i + skip))
    return None if g is None else g * 100


def test(comp, ip, lo, hi):
    xs, ys = [], []
    for i, v in comp.items():
        if i >= lo and (hi is None or i <= hi):
            f = forward_growth(ip, i)
            if f is not None:
                xs.append(v)
                ys.append(f)
    if len(xs) < 24:
        return {"months": len(xs)}
    sc = [to_score(x) for x in xs]
    boom = [y for s, y in zip(sc, ys) if s >= BOOM]
    bust = [y for s, y in zip(sc, ys) if s <= BUST]
    c = corr(xs, ys)
    return {"months": len(xs), "first": ms(min(i for i in comp if i >= lo)),
            "correlation": rnd(c, 3),
            "avg_next_year_output_pct": rnd(sum(ys) / len(ys), 2),
            "after_boom_readings": {"n": len(boom), "avg_next_year_output_pct": rnd(sum(boom) / len(boom), 2) if boom else None,
                                    "output_grew_share": rnd(sum(1 for y in boom if y > 0) / len(boom), 3) if boom else None},
            "after_bust_readings": {"n": len(bust), "avg_next_year_output_pct": rnd(sum(bust) / len(bust), 2) if bust else None,
                                    "output_fell_share": rnd(sum(1 for y in bust if y < 0) / len(bust), 3) if bust else None}}


def part_tests(z, parts, ip, lo, hi):
    out = {}
    for k, (label, w) in parts.items():
        t = test({i: w * v for i, v in (z.get(k) or {}).items()}, ip, lo, hi)
        out[k] = {"label": label, "correlation": t.get("correlation"), "months": t.get("months")}
    return out


def metals_live_check(F, ip):
    """Time series: metal price momentum (6 months) against manufacturing output over the following year."""
    out = []
    a0, a1, b0 = mi(IN_SAMPLE[0]), mi(IN_SAMPLE[1]), mi(OUT_OF_SAMPLE[0])
    for sid, label in (("PMETAINDEXM", "Metals price index"), ("PCOPPUSDM", "Copper"), ("PALUMUSDM", "Aluminum"),
                       ("WPU1017", "Steel mill prices"), ("A31SNO", "Primary metals orders"),
                       ("IPG3311A2S", "Iron and steel output")):
        s = to_map(F.get(sid))
        mom = {}
        for i in s:
            g = lg(avg(s, i, 3), avg(s, i - 6, 3))
            if g is not None:
                mom[i] = g * 100
        z = zscores(mom)
        t_in, t_out = test(z, ip, a0, a1), test(z, ip, b0, None)
        out.append({"series": sid, "name": label, "in_sample_correlation": t_in.get("correlation"),
                    "out_of_sample_correlation": t_out.get("correlation")})
    return out


def world_rows(kei):
    rows = []
    for area, d in kei.items():
        yoy, idx = d.get("yoy") or [], d.get("index") or []
        if not yoy and not idx:
            continue
        last = yoy[-1] if yoy else None
        im = to_map(idx)
        three = None
        if im:
            i = max(im)
            g = lg(avg(im, i, 3), avg(im, i - 3, 3))
            three = rnd(pc(g, 4), 1)
        rows.append({"area": area, "name": C.KEI_NAMES.get(area, area), "month": last[0] if last else (idx[-1][0] if idx else None),
                     "yoy_pct": rnd(last[1], 1) if last else None, "ann_3m_pct": three,
                     "yoy_6m_ago": rnd(dict(yoy).get(ms(mi(last[0]) - 6)), 1) if last else None})
    newest = max((r["month"] for r in rows if r["month"]), default=None)
    for r in rows:
        r["stale"] = bool(newest and r["month"] and mi(newest) - mi(r["month"]) > 6)
    us = [r for r in rows if r["area"] == "USA"]
    rest = sorted([r for r in rows if r["area"] != "USA"],
                  key=lambda r: (r["stale"], r["yoy_pct"] is None, -(r["yoy_pct"] or 0)))
    return us + rest


def leaders_order(rows, first_keys, field):
    top = [r for k in first_keys for r in rows if r["key"] == k]
    rest = sorted([r for r in rows if r["key"] not in first_keys],
                  key=lambda r: (r.get(field) is None, -(r.get(field) or 0)))
    return top + rest


# ---------------------------------------------------------------- build
def build(src, now, log=print, market=None):
    F = src["fred"]
    ip = to_map(F.get("IPMAN"))
    reg_level, reg_z = regional_avg(F)
    m, z = measures(F, reg_z)
    fwd = composite(z, FORWARD_PARTS)
    strength = composite(z, STRENGTH_PARTS)
    i_f = current_month(fwd, z, FORWARD_PARTS)
    i_s = current_month(strength, z, STRENGTH_PARTS)
    fwd_score = rnd(to_score(fwd[i_f]), 1) if i_f is not None else None
    str_score = rnd(to_score(strength[i_s]), 1) if i_s is not None else None
    fwd_3m = rnd(to_score(fwd[i_f - 3]), 1) if i_f is not None and i_f - 3 in fwd else None
    stage = stage_of(fwd_score, str_score)
    a0, a1, b0 = mi(IN_SAMPLE[0]), mi(IN_SAMPLE[1]), mi(OUT_OF_SAMPLE[0])

    def parts_now(parts, i):
        out = []
        for k, (label, w) in parts.items():
            zz = (z.get(k) or {}).get(i)
            raw = (m.get(k) or {}).get(i) if k != "regional" else reg_level.get(i)
            out.append({"key": k, "label": label, "sign": w, "z": rnd(zz, 2), "raw": rnd(raw, 2),
                        "score": rnd(to_score(w * zz), 1) if zz is not None else None})
        return out

    output = leaders_order(rows_for(C.OUTPUT, F), ["total", "manufacturing"], "yoy_pct")
    capacity = leaders_order(rows_for(C.CAPACITY, F), ["total", "manufacturing"], "vs_long_run")
    surveys = []
    for key, name, d in C.SURVEYS:
        row = {"key": key, "name": name}
        for f, sid in d.items():
            row[f] = stats(F.get(sid), "di")
        surveys.append(row)
    rich = src.get("richmond") or {}
    if rich:
        row = {"key": "richmond", "name": "Richmond Fed Fifth District"}
        for f, pts in rich.items():
            row["activity" if f == "composite" else f] = stats(pts, "di")
        surveys.append(row)
    surveys.sort(key=lambda r: -(((r.get("activity") or {}).get("avg_3m")) or -999))
    aisi = sorted(src.get("aisi") or [], key=lambda w: w["week"])
    steel_week = None
    if aisi and (now.date() - date.fromisoformat(aisi[-1]["week"])).days <= 21:
        last = aisi[-1]
        yago = [a for a in aisi if abs((date.fromisoformat(a["week"]) - date.fromisoformat(last["week"])).days + 364) <= 3]
        steel_week = {**last, "weeks_banked": len(aisi),
                      "year_ago_tons": yago[-1]["tons"] if yago else None,
                      "yoy_pct": rnd((last["tons"] / yago[-1]["tons"] - 1) * 100, 1) if yago else None,
                      "year_ago_utilization": yago[-1]["utilization"] if yago else None,
                      "recent": aisi[-26:]}
    world = world_rows(src.get("kei") or {})

    def mrow(sid):
        return stats(F.get(sid), "idx")
    mfg_ip, cu_now = mrow("IPMAN"), stats(F.get("CUMFNS"), "pct")
    month = ms(i_f) if i_f is not None else None
    tilt = ("leaning toward growth" if (fwd_score or 50) >= 50 else "leaning toward contraction")
    sentence = None
    if fwd_score is not None and mfg_ip and cu_now:
        sentence = ("Factory output is %s%.1f%% on the year and capacity use is %.1f%% (long-run average %.1f%%). "
                    "The cycle-ahead score is %.0f of 100 (%s), %s." % (
                        "+" if (mfg_ip.get("yoy_pct") or 0) >= 0 else "", mfg_ip.get("yoy_pct") or 0,
                        cu_now["value"], cu_now["long_run_avg"], fwd_score, stage, tilt))
    rec = to_map(F.get(C.RECESSION))
    hist = []
    nom, cap_o = to_map(F.get("AMTMNO")), to_map(F.get("ANDENO"))
    cu, tcu = to_map(F.get("CUMFNS")), to_map(F.get("TCU"))
    metal, steel = to_map(F.get("PMETAINDEXM")), to_map(F.get("WPU1017"))
    emp, hrs = to_map(F.get("MANEMP")), to_map(F.get("AWHMAN"))
    for i in range(mi(HISTORY_FROM), max(ip) + 1 if ip else 0):
        def yoy(s):
            g = lg(s.get(i), s.get(i - 12))
            return rnd(pc(g), 2)
        hist.append({"m": ms(i), "ip": rnd(ip.get(i), 2), "ip_yoy": yoy(ip), "cu": rnd(cu.get(i), 2), "tcu": rnd(tcu.get(i), 2),
                     "orders_yoy": yoy(nom), "capital_orders_yoy": yoy(cap_o),
                     "book_to_bill": rnd(m["book_to_bill"].get(i), 2), "regional": rnd(reg_level.get(i), 1),
                     "payrolls": rnd(emp.get(i), 0), "hours": rnd(hrs.get(i), 1),
                     "metals_yoy": yoy(metal), "steel_price_yoy": yoy(steel),
                     # a month past the headline month still lacks its orders, so its score is not comparable yet
                     "score": rnd(to_score(fwd[i]), 1) if i in fwd and i_f is not None and i <= i_f else None,
                     "strength": rnd(to_score(strength[i]), 1) if i in strength else None,
                     "rec": int(rec.get(i) or 0)})
    world_hist = {}
    for r in world[:16]:
        d = (src.get("kei") or {}).get(r["area"]) or {}
        world_hist[r["area"]] = [[mm, rnd(v, 1)] for mm, v in d.get("yoy") or [] if mm >= HISTORY_FROM]
    spy = (market or {}).get("SPY")
    xli = (market or {}).get("XLI")
    doc = {"engine": ENGINE, "version": VERSION, "catalog_version": C.VERSION, "generated_at": now.isoformat(),
           "data_month": month,
           "headline": {"forward_score": fwd_score, "forward_score_3m_ago": fwd_3m, "strength_score": str_score,
                        "strength_month": ms(i_s) if i_s is not None else None, "stage": stage, "sentence": sentence},
           "market": [{"key": "sp500", "name": "S&P 500 (SPY)", **(spy or {})},
                      {"key": "industrials", "name": "Industrials fund (XLI)", **(xli or {})}],
           "forward_parts": parts_now(FORWARD_PARTS, i_f) if i_f is not None else [],
           "strength_parts": parts_now(STRENGTH_PARTS, i_s) if i_s is not None else [],
           "output": output, "capacity": capacity, "capacity_growth": rows_for(C.CAPACITY_GROWTH, F),
           "orders": rows_for(C.ORDERS, F), "surveys": surveys,
           "regional_now": {"month": ms(max(reg_level)) if reg_level else None,
                            "value": rnd(reg_level[max(reg_level)], 1) if reg_level else None},
           "jobs": rows_for(C.JOBS, F), "freight": rows_for(C.FREIGHT, F),
           "metals": leaders_order(rows_for(C.METALS, F), ["metals_index"], "yoy_pct"),
           "steel_week": steel_week, "world": world,
           "test": {"target": "manufacturing output (Fed G.17) growth over the 12 months after the next",
                    "in_sample_years": "%s to %s" % IN_SAMPLE, "out_of_sample_years": "%s onward" % OUT_OF_SAMPLE[0],
                    "rule": "Fixed in advance, equal weights, no fitting: the regional survey average, book-to-bill, "
                            "capital goods orders momentum, inventories-to-shipments (falling is good) and factory "
                            "hours, each against its own past only.",
                    "in_sample": test(fwd, ip, a0, a1), "out_of_sample": test(fwd, ip, b0, None),
                    "parts_in_sample": part_tests(z, FORWARD_PARTS, ip, a0, a1),
                    "parts_out_of_sample": part_tests(z, FORWARD_PARTS, ip, b0, None),
                    "caveats": ["Readings use today's revised data, not what was known at the time.",
                                "A correlation near 0.15 is a modest edge: the whole factory sector is hard to call a "
                                "year ahead, and single parts swing between periods (survey levels helped before 2010 "
                                "and hurt after; book-to-bill did the reverse)."]},
           "metals_test": METALS_TEST, "metals_live_check": metals_live_check(F, ip),
           "thresholds": {"boom": BOOM, "bust": BUST},
           "links": {"industries": "/industry-cycle.html"},
           "sources": [
               {"name": "Federal Reserve Board, G.17 Industrial Production and Capacity Utilization",
                "link": "https://www.federalreserve.gov/releases/g17/"},
               {"name": "U.S. Census Bureau, Manufacturers' Shipments, Inventories and Orders (M3)",
                "link": "https://www.census.gov/manufacturing/m3/index.html"},
               {"name": "Federal Reserve Bank of New York, Empire State Manufacturing Survey",
                "link": "https://www.newyorkfed.org/survey/empire/empiresurvey_overview"},
               {"name": "Federal Reserve Bank of Philadelphia, Manufacturing Business Outlook Survey",
                "link": "https://www.philadelphiafed.org/surveys-and-data/regional-economic-analysis/manufacturing-business-outlook-survey"},
               {"name": "Federal Reserve Bank of Dallas, Texas Manufacturing Outlook Survey",
                "link": "https://www.dallasfed.org/research/surveys/tmos"},
               {"name": "Federal Reserve Bank of Richmond, Fifth District Manufacturing Survey",
                "link": "https://www.richmondfed.org/region_communities/regional_data_analysis/surveys/manufacturing"},
               {"name": "U.S. Bureau of Labor Statistics, payrolls, hours and producer prices", "link": "https://www.bls.gov/"},
               {"name": "Cass Information Systems, Cass Freight Index; Association of American Railroads (via FRED)",
                "link": "https://fred.stlouisfed.org/"},
               {"name": "International Monetary Fund, Primary Commodity Prices (via FRED)",
                "link": "https://www.imf.org/en/Research/commodity-prices"},
               {"name": "American Iron and Steel Institute, weekly raw steel production",
                "link": "https://www.steel.org/industry-data/"},
               {"name": "OECD, Key Economic Indicators (manufacturing production)", "link": "https://data-explorer.oecd.org/"}],
           "missing": src.get("missing") or []}
    return doc, {"engine": ENGINE, "generated_at": now.isoformat(), "months": hist, "world": world_hist}


def market_check(log=print):
    try:
        import polygon_bankfirst as pb
    except Exception as e:  # noqa: BLE001
        log("[market] bank reader unavailable: %s" % e)
        return {}
    out = {}
    for t in ("SPY", "XLI"):
        try:
            px = pb.closes(t, sessions=260, complete_only=False)
        except Exception as e:  # noqa: BLE001
            log("[market] %s: %s" % (t, e))
            px = []
        if len(px) < 30:
            continue
        last = px[-1][1]

        def ret(n):
            return rnd((last / px[-1 - n][1] - 1) * 100, 1) if len(px) > n and px[-1 - n][1] else None
        out[t] = {"date": px[-1][0], "close": rnd(last, 2), "r1m": ret(21), "r3m": ret(63), "r12m": ret(252)}
    if "SPY" in out and "XLI" in out:
        for k in ("r1m", "r3m", "r12m"):
            if out["XLI"].get(k) is not None and out["SPY"].get(k) is not None:
                out["XLI"][k + "_vs_spy"] = rnd(out["XLI"][k] - out["SPY"][k], 1)
    return out


def fetch_all(s3, log=print):
    from managed_secret import managed_secret
    key = managed_secret(("FRED_API_KEY", "FRED_KEY"), ("/justhodl/fred/api-key",))
    F, missing = fred(C.fred_ids(), key, log=log)
    src = {"fred": F, "missing": missing}
    try:
        src["richmond"] = richmond_from_rows(xlsx_table(http(C.RICHMOND_URL, timeout=90, ua=BROWSER_UA)))
        log("[richmond] %d fields" % len(src["richmond"]))
    except Exception as e:  # noqa: BLE001
        missing.append("Richmond Fed workbook: %s" % str(e)[:60])
    bank = {}
    try:
        bank = json.loads(s3.get_object(Bucket=BUCKET, Key=AISI_BANK)["Body"].read())
    except Exception:  # noqa: BLE001
        pass
    weeks = {w["week"]: w for w in bank.get("weeks", [])}
    try:
        page = http(C.AISI_URL, ua=BROWSER_UA, accept="text/html").decode("utf-8", "replace")
        got = parse_aisi(page)
        if not any(w["current"] for w in got):
            missing.append("AISI weekly steel: this week's sentence was not found on the page")
            log("[aisi] %s" % aisi_snippet(page))
        for w in got:
            w = {k: v for k, v in w.items() if k != "current"}
            weeks[w["week"]] = w
    except Exception as e:  # noqa: BLE001
        missing.append("AISI weekly steel: %s" % str(e)[:60])
    src["aisi"] = sorted(weeks.values(), key=lambda w: w["week"])
    try:
        raw = s3.get_object(Bucket=BUCKET, Key=C.KEI_KEY)["Body"].read()
        src["kei"] = kei_from_csv((gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw).decode("utf-8", "replace"))
        log("[oecd] %d areas" % len(src["kei"]))
    except Exception as e:  # noqa: BLE001
        missing.append("OECD KEI warehouse: %s" % str(e)[:60])
    return src


def log_signal_if_new(doc, table=None, log=print):
    from signals_emit import log_signal
    xli = next((r for r in doc["market"] if r["key"] == "industrials"), {})
    fs = doc["headline"]["forward_score"]
    if not xli.get("close") or fs is None or BUST < fs < BOOM:
        return 0
    if table is None:
        import boto3
        table = boto3.resource("dynamodb", region_name="us-east-1").Table("justhodl-signals")
    direction = "OUTPERFORM" if fs >= BOOM else "UNDERPERFORM"
    ok = log_signal(table, SIGNAL_TYPE, "XLI", direction, [30, 91, 182], float(xli["close"]), confidence=0.5,
                    rationale="Manufacturing cycle-ahead score %.0f (%s), data month %s" % (fs, doc["headline"]["stage"],
                                                                                          doc["data_month"]),
                    benchmark="SPY", signal_value=str(fs),
                    metadata={"engine": ENGINE, "stage": doc["headline"]["stage"], "data_month": doc["data_month"]})
    log("[signals] %s" % ("logged" if ok else "not logged"))
    return 1 if ok else 0


def run(s3, now=None, dry=False, log=print, src=None, signals=True):
    now = now or datetime.now(timezone.utc)
    t0 = time.time()
    src = src or fetch_all(s3, log=log)
    doc, hist = build(src, now, log=log, market=market_check(log=log))
    doc["took_seconds"] = round(time.time() - t0, 1)
    if dry:
        return doc, hist, 0
    body = json.dumps(doc, separators=(",", ":"), allow_nan=False).encode("utf-8")
    s3.put_object(Bucket=BUCKET, Key=DOCUMENT, Body=body, ContentType="application/json", CacheControl="public, max-age=300")
    s3.put_object(Bucket=BUCKET, Key=HISTORY, Body=json.dumps(hist, separators=(",", ":")).encode("utf-8"),
                  ContentType="application/json", CacheControl="public, max-age=900")
    if src.get("aisi"):
        s3.put_object(Bucket=BUCKET, Key=AISI_BANK, ContentType="application/json",
                      Body=json.dumps({"engine": ENGINE, "updated": now.isoformat(), "weeks": src["aisi"]}).encode("utf-8"))
    state = {}
    try:
        state = json.loads(s3.get_object(Bucket=BUCKET, Key=STATE)["Body"].read())
    except Exception:  # noqa: BLE001
        pass
    logged = 0
    if signals and doc["data_month"] and doc["data_month"] != state.get("signal_month"):
        logged = log_signal_if_new(doc, log=log)
        state["signal_month"] = doc["data_month"]
    state.update({"at": now.isoformat(), "data_month": doc["data_month"], "bytes": len(body), "signals_logged": logged})
    s3.put_object(Bucket=BUCKET, Key=STATE, Body=json.dumps(state).encode("utf-8"), ContentType="application/json")
    log("[manufacturing] wrote %s (%d bytes), data month %s" % (DOCUMENT, len(body), doc["data_month"]))
    return doc, hist, logged


def lambda_handler(event=None, context=None):
    import boto3
    event = event or {}
    s3 = boto3.client("s3", region_name="us-east-1")
    doc, _, logged = run(s3, dry=bool(event.get("dry")), signals=not event.get("no_signals"))
    return {"ok": True, "data_month": doc["data_month"], "forward_score": doc["headline"]["forward_score"],
            "stage": doc["headline"]["stage"], "signals": logged, "missing": doc["missing"]}
