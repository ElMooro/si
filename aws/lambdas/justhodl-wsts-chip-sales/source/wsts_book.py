"""wsts_book - reads WSTS's free Historical Billings Report and builds the chip sales reading (no network, no AWS).

The figures are World Semiconductor Trade Statistics' (WSTS) publicly available monthly worldwide semiconductor sales,
from the free "Historical Billings Report" workbook (https://www.wsts.org/67/Historical-Billings-Report): sales by
region (Americas, Europe, Japan, Asia Pacific, Worldwide) in thousands of US dollars, month by month since 1986, and
their three-month moving averages.

WSTS's terms for this use (Tobias Proettel, WSTS, to Khalid, 2026-12-11): the public monthly figures may be shown as
charts and tables and used as an input to a derived semiconductor cycle indicator; WSTS is named as the source and
linked wherever the figures appear; subscription data are not used; and WSTS figures may go only to an AI tool that
runs entirely on the owner's own machine - NEVER to an online AI service. Nothing in this module or its engine calls
any AI service, and the reading it writes carries that rule (ai_use) for every reader.

The cycle reading is arithmetic on the published numbers (no model): the year-on-year change of the worldwide
three-month average, which way it is moving, how long the current upturn or downturn has run against past ones, and
how the two other chip reads the platform keeps (Korea's chip exports, Taiwan's hardware chain sales) agree with it.
"""
from datetime import date
import io
import re
import statistics
import xml.etree.ElementTree as ET
import zipfile

VERSION = "1.0.0"
SCHEMA = "wsts-chip-sales.v1"
REGIONS = ("Americas", "Europe", "Japan", "Asia Pacific", "Worldwide")
KEYS = {"Americas": "americas", "Europe": "europe", "Japan": "japan", "Asia Pacific": "asia_pacific", "Worldwide": "worldwide"}
MONTHS = ("January", "February", "March", "April", "May", "June", "July", "August", "September", "October", "November", "December")
PAGE = "https://www.wsts.org/67/Historical-Billings-Report"
PUBLISHER = "World Semiconductor Trade Statistics (WSTS)"
CITATION = "Source: WSTS, Historical Billings Report (public monthly data)"
AI_USE = ("WSTS figures and anything derived from them may not be sent to or processed by any online AI service, "
          "including online versions of AI tools. Only a non-commercial AI tool running entirely on the owner's own "
          "machine may use them (WSTS terms, 2026-12-11).")
STEADY_PP = 2.0           # a change in the year-on-year growth of less than this many points over three months is "steady"
NS = {"m": "http://schemas.openxmlformats.org/spreadsheetml/2006/main",
      "r": "http://schemas.openxmlformats.org/officeDocument/2006/relationships",
      "p": "http://schemas.openxmlformats.org/package/2006/relationships"}


class Shape(ValueError):
    """The workbook is not laid out the way this reader knows."""


# ------------------------------------------------------------------------------------------------------ the workbook
def _col(ref):
    n = 0
    for ch in ref:
        if ch.isalpha():
            n = n * 26 + (ord(ch.upper()) - 64)
    return n - 1


def sheets_of(raw):
    """{sheet name: [[cell, ...], ...]} with column A at index 0 and row 1 at index 0; numbers as floats."""
    try:
        z = zipfile.ZipFile(io.BytesIO(raw))
    except zipfile.BadZipFile as exc:
        raise Shape("not an .xlsx workbook") from exc
    names = set(z.namelist())
    shared = []
    if "xl/sharedStrings.xml" in names:
        for si in ET.fromstring(z.read("xl/sharedStrings.xml")).findall("m:si", NS):
            shared.append("".join(t.text or "" for t in si.iter("{%s}t" % NS["m"])))
    book = ET.fromstring(z.read("xl/workbook.xml"))
    rels = {x.get("Id"): x.get("Target") for x in ET.fromstring(z.read("xl/_rels/workbook.xml.rels")).findall("p:Relationship", NS)}
    out = {}
    for sh in book.find("m:sheets", NS).findall("m:sheet", NS):
        target = rels.get(sh.get("{%s}id" % NS["r"]), "")
        path = target.lstrip("/") if target.startswith("/") else "xl/" + target
        if path not in names:
            continue
        rows = []
        for row in ET.fromstring(z.read(path)).iter("{%s}row" % NS["m"]):
            cells = {}
            for c in row.findall("m:c", NS):
                v, kind = c.find("m:v", NS), c.get("t")
                if kind == "inlineStr":
                    val = "".join(t.text or "" for t in c.iter("{%s}t" % NS["m"]))
                elif v is None or v.text is None:
                    continue
                elif kind == "s":
                    val = shared[int(v.text)]
                elif kind in ("str", "e"):
                    val = v.text
                else:
                    try:
                        val = float(v.text)
                    except ValueError:
                        val = v.text
                cells[_col(c.get("r") or "A")] = val
            idx = int(row.get("r") or len(rows) + 1) - 1
            while len(rows) < idx:
                rows.append([])
            rows.append([cells.get(i) for i in range(max(cells) + 1)] if cells else [])
        out[sh.get("name")] = rows
    return out


def _num(v):
    if isinstance(v, bool):
        return None
    if isinstance(v, (int, float)):
        return float(v) if v == v else None
    try:
        return float(str(v).replace(",", "").strip())
    except (TypeError, ValueError):
        return None


def _year(v):
    n = _num(v)
    return int(n) if n is not None and n == int(n) and 1980 <= n <= 2100 else None


def table(rows, what, min_years=10):
    """{region key: {"YYYY-MM": thousands of dollars}} from one sheet; a blank or zero cell is a month not yet published."""
    head = None
    for i, row in enumerate(rows[:12]):
        cells = [str(c or "").strip() for c in row]
        if all(m in cells for m in MONTHS):
            head = (i, {m: cells.index(m) for m in MONTHS})
            break
    if head is None:
        raise Shape("%s: no row naming the twelve months" % what)
    start, col = head
    out = {KEYS[r]: {} for r in REGIONS}
    year, years, seen = None, set(), set()
    for row in rows[start + 1:]:
        if not row or row[0] in (None, ""):
            continue
        y = _year(row[0])
        if y is not None:
            year = y
            years.add(y)
            continue
        label = str(row[0]).strip()
        if label not in KEYS or year is None:
            continue
        seen.add(label)
        for k, m in enumerate(MONTHS):
            c = col[m]
            v = _num(row[c]) if c < len(row) else None
            if v is not None and v > 0:
                out[KEYS[label]]["%d-%02d" % (year, k + 1)] = v
    missing = [r for r in REGIONS if r not in seen]
    if missing:
        raise Shape("%s: no rows for %s" % (what, ", ".join(missing)))
    if len(years) < min_years or len(out["worldwide"]) < 12 * min_years:
        raise Shape("%s: only %d years, %d worldwide months" % (what, len(years), len(out["worldwide"])))
    return out


def read(sheets, min_years=10):
    """The workbook's two tables, checked: {"monthly": table, "mma3": table, "checks": {...}}."""
    names = {str(k).strip().lower(): k for k in sheets}
    monthly_name = names.get("monthly data") or next((names[k] for k in names if "month" in k and "mma" not in k), None)
    mma_name = names.get("3mma") or next((names[k] for k in names if "mma" in k or "moving" in k), None)
    if monthly_name is None:
        raise Shape("no 'Monthly Data' sheet (sheets: %s)" % ", ".join(map(str, sheets)))
    monthly = table(sheets[monthly_name], monthly_name, min_years)
    mma3 = table(sheets[mma_name], mma_name, min_years) if mma_name is not None else None
    world = monthly["worldwide"]
    off = []
    for m, w in world.items():
        parts = [monthly[k].get(m) for k in ("americas", "europe", "japan", "asia_pacific")]
        if all(p is not None for p in parts) and abs(sum(parts) - w) > max(0.005 * w, 2.0):
            off.append(m)
    if len(off) > 3:
        raise Shape("the regions do not add up to Worldwide in %d months (first %s)" % (len(off), off[0]))
    return {"monthly": monthly, "mma3": mma3, "checks": {"regions_add_up_except": sorted(off),
                                                          "sheets": [str(s) for s in sheets]}}


# ------------------------------------------------------------------------------------------------------ arithmetic
def shift(month, n):
    y, m = int(month[:4]), int(month[5:7])
    k = y * 12 + (m - 1) + n
    return "%d-%02d" % (k // 12, k % 12 + 1)


def months_between(a, b):
    return (int(b[:4]) * 12 + int(b[5:7])) - (int(a[:4]) * 12 + int(a[5:7]))


def change(now, before):
    return None if now is None or before in (None, 0) else round((now / before - 1.0) * 100.0, 2)


def bn(thousands, digits=3):
    return None if thousands is None else round(thousands / 1e6, digits)


def own_mma3(series):
    out = {}
    for m in series:
        trio = [series.get(shift(m, -k)) for k in (0, 1, 2)]
        if all(t is not None for t in trio):
            out[m] = sum(trio) / 3.0
    return out


def word(now, before):
    if now is None or before is None:
        return None
    return "quickening" if now - before > STEADY_PP else "slowing" if before - now > STEADY_PP else "steady"


def stage(growth, three_months_ago):
    """Where the cycle is, from the year-on-year growth of the three-month average and its move over three months."""
    if growth is None:
        return None
    d = None if three_months_ago is None else growth - three_months_ago
    if growth >= 0:
        if d is None:
            return "growing"
        return "growing faster" if d > STEADY_PP else "growing, but slowing" if d < -STEADY_PP else "growing, steady"
    if d is None:
        return "shrinking"
    return "shrinking faster" if d < -STEADY_PP else "shrinking, but easing" if d > STEADY_PP else "shrinking, steady"


def phases(growth):
    """Upturns (growth of the three-month average at or above zero) and downturns, from a {month: growth} series."""
    out, cur = [], None
    for m in sorted(growth):
        g = growth[m]
        side = "upturn" if g >= 0 else "downturn"
        if cur is None or cur["kind"] != side or months_between(cur["end"], m) != 1:
            if cur:
                out.append(cur)
            cur = {"kind": side, "start": m, "end": m, "months": 0, "extreme_pct": g, "extreme_month": m}
        cur["end"] = m
        cur["months"] += 1
        if (side == "upturn" and g > cur["extreme_pct"]) or (side == "downturn" and g < cur["extreme_pct"]):
            cur["extreme_pct"], cur["extreme_month"] = g, m
    if cur:
        out.append(cur)
    for p in out:
        p["extreme_pct"] = round(p["extreme_pct"], 2)
    return out


def percentile(values, x):
    vals = [v for v in values if v is not None]
    if not vals or x is None:
        return None
    return round(100.0 * sum(1 for v in vals if v <= x) / len(vals), 1)


# ------------------------------------------------------------------------------------------------------ the reading
def series_rows(book):
    """One row per month (oldest first): worldwide monthly and three-month average, their growth, the regions' averages."""
    mon, mma = book["monthly"], book["mma3"] or {}
    avg = {k: (mma.get(k) or own_mma3(mon[k])) for k in KEYS.values()}
    rows = []
    for m in sorted(mon["worldwide"]):
        row = {"m": m}
        for k in KEYS.values():
            v, a = mon[k].get(m), avg[k].get(m)
            row[k] = bn(v)
            row[k + "_3mma"] = bn(a)
            row[k + "_3mma_yoy"] = change(a, avg[k].get(shift(m, -12)))
        row["worldwide_yoy"] = change(mon["worldwide"].get(m), mon["worldwide"].get(shift(m, -12)))
        trailing = [mon["worldwide"].get(shift(m, -k)) for k in range(12)]
        before = [mon["worldwide"].get(shift(m, -12 - k)) for k in range(12)]
        row["worldwide_12m"] = bn(sum(trailing), 2) if all(t is not None for t in trailing) else None
        row["worldwide_12m_yoy"] = change(sum(trailing), sum(before)) if all(t is not None for t in trailing + before) else None
        rows.append(row)
    return rows


def cycle(rows):
    """The derived cycle indicator on the worldwide three-month average (arithmetic only)."""
    growth = {r["m"]: r["worldwide_3mma_yoy"] for r in rows if r["worldwide_3mma_yoy"] is not None}
    if not growth:
        return {"ok": False, "why": "no month has a year-earlier average to compare with"}
    last = max(growth)
    g, g3 = growth[last], growth.get(shift(last, -3))
    peaks = phases(growth)
    now = peaks[-1]
    past = [p for p in peaks[:-1] if p["kind"] == now["kind"]]
    lengths = [p["months"] for p in past]
    return {
        "ok": True, "month": last, "growth_3mma_yoy_pct": g, "growth_3_months_ago_pct": g3,
        "move_pp": None if g3 is None else round(g - g3, 2), "direction": word(g, g3), "stage": stage(g, g3),
        "phase": {"kind": now["kind"], "since": now["start"], "months": now["months"], "extreme_pct": now["extreme_pct"],
                  "extreme_month": now["extreme_month"],
                  "past_median_months": statistics.median(lengths) if lengths else None,
                  "past_longest_months": max(lengths) if lengths else None, "past_count": len(lengths)},
        "percentile_since_start": percentile(growth.values(), g),
        "phases": peaks,
        "rule": ("growth = the worldwide three-month average sales against the same three months a year earlier; "
                 "the stage reads its level (growing at or above zero, shrinking below) and its move over three months "
                 "(more than %.0f points up = faster, more than %.0f points down = slowing, otherwise steady). An upturn "
                 "or downturn is a run of months on one side of zero." % (STEADY_PP, STEADY_PP)),
    }


def _sign(v):
    return None if v is None else ("growing" if v >= 0 else "shrinking")


def chip_cycle(wsts_cycle, korea=None, taiwan=None):
    """The chip cycle reading: WSTS's worldwide sales are one input; Korea's chip exports and Taiwan's hardware chain sales
    (the platform's own banks, read through korea_trade_read and taiwan_read) are the others. Each input gives a level
    (growing or shrinking on the year) and a direction (quickening, steady, slowing); the reading counts agreement."""
    inputs = []
    if wsts_cycle.get("ok"):
        inputs.append({"id": "wsts", "name": "World chip sales (WSTS, three-month average)", "month": wsts_cycle["month"],
                       "yoy_pct": wsts_cycle["growth_3mma_yoy_pct"], "level": _sign(wsts_cycle["growth_3mma_yoy_pct"]),
                       "direction": wsts_cycle["direction"], "page": "/wsts-chip-sales.html", "source": PUBLISHER, "link": PAGE})
    if korea and korea.get("yoy_pct") is not None:
        inputs.append({"id": "korea", "name": "Korea's chip exports (trade ministry)", "month": korea.get("month"),
                       "yoy_pct": korea.get("yoy_pct"), "level": _sign(korea.get("yoy_pct")), "direction": korea.get("trend"),
                       "page": "/korea-trade.html", "source": "Korea's Ministry of Trade, Industry and Resources"})
    if taiwan and (taiwan.get("yoy_3m") is not None or taiwan.get("yoy") is not None):
        y = taiwan.get("yoy_3m") if taiwan.get("yoy_3m") is not None else taiwan.get("yoy")
        inputs.append({"id": "taiwan", "name": "Taiwan's hardware chain sales (three months on the year)", "month": taiwan.get("month"),
                       "yoy_pct": y, "level": _sign(y), "direction": taiwan.get("trend"),
                       "page": "/taiwan-revenue.html", "source": "Taiwan-listed companies' monthly revenue filings"})
    if not inputs:
        return {"ok": False, "why": "no input could be read", "inputs": []}
    growing = sum(1 for i in inputs if i["level"] == "growing")
    up = sum(1 for i in inputs if i["direction"] == "quickening")
    down = sum(1 for i in inputs if i["direction"] == "slowing")
    n = len(inputs)
    anchor = wsts_cycle.get("stage") if wsts_cycle.get("ok") else None
    if growing == n and up > down:
        verdict = "expanding and gathering pace"
    elif growing == n and down > up:
        verdict = "expanding, but losing pace"
    elif growing == n and up and up == down:
        verdict = "expanding; the reads split on whether it is speeding up or slowing"
    elif growing == n:
        verdict = "expanding at a steady pace"
    elif growing == 0 and up > down:
        verdict = "contracting, but the decline is easing"
    elif growing == 0 and down > up:
        verdict = "contracting, and the decline is deepening"
    elif growing == 0 and up and up == down:
        verdict = "contracting; the reads split on whether the decline is easing or deepening"
    elif growing == 0:
        verdict = "contracting"
    else:
        verdict = "mixed: the reads disagree on whether chip sales are growing"
    return {"ok": True, "verdict": verdict, "anchor_stage": anchor, "inputs": inputs,
            "agreement": {"inputs": n, "growing": growing, "quickening": up, "slowing": down,
                          "steady_or_unknown": n - up - down},
            "rule": "every input is read on its own published figures; the verdict counts how many are growing on the year and "
                    "how many are quickening against slowing. WSTS's world sales are one input among %d." % n}


def headline(c, cc, rows):
    if not c.get("ok"):
        return "WSTS chip sales: %s" % c.get("why")
    last = rows[-1] if rows else {}
    name = "%s %s" % (MONTHS[int(c["month"][5:7]) - 1], c["month"][:4])
    g = c["growth_3mma_yoy_pct"]
    s = "World chip sales, %s: $%.1fbn a month on the three-month average, %s%.1f%% on the year (%s)." % (
        name, last.get("worldwide_3mma") or 0, "+" if g >= 0 else "−", abs(g), c["stage"])
    if cc.get("ok"):
        s += " Chip cycle: %s." % cc["verdict"]
    return s


def build(book, today, stamp, workbook_url=None, korea=None, taiwan=None, problems=None, fetched=None):
    rows = series_rows(book)
    c = cycle(rows)
    cc = chip_cycle(c, korea, taiwan)
    last = rows[-1]
    regions = []
    for label in REGIONS:
        k = KEYS[label]
        regions.append({"key": k, "name": label, "month_bn": last[k], "mma3_bn": last[k + "_3mma"],
                        "mma3_yoy_pct": last[k + "_3mma_yoy"],
                        "share_pct": None if not last["worldwide_3mma"] or last[k + "_3mma"] is None else round(100.0 * last[k + "_3mma"] / last["worldwide_3mma"], 1)})
    y, m = int(last["m"][:4]), int(last["m"][5:7])
    ytd = [r["worldwide"] for r in rows if r["m"].startswith("%d-" % y)]
    ytd_before = [r["worldwide"] for r in rows if r["m"].startswith("%d-" % (y - 1)) and int(r["m"][5:7]) <= m]
    behind = months_between(last["m"], "%d-%02d" % (today.year, today.month))
    return {
        "schema": SCHEMA, "engine": "justhodl-wsts-chip-sales", "version": VERSION, "ok": True,
        "generated_at": stamp, "month": last["m"], "months_behind": behind, "stale": behind > 3,
        "headline": headline(c, cc, rows),
        "source": {"publisher": PUBLISHER, "publication": "Historical Billings Report (public monthly data, free download)",
                   "page": PAGE, "workbook": workbook_url, "citation": CITATION, "fetched": fetched,
                   "terms": "WSTS's publicly available monthly figures, used with WSTS named as the source and linked "
                            "(WSTS, 2026-12-11). Subscription data are not used. Copyright WSTS; all rights reserved by WSTS.",
                   "units": "billions of US dollars (WSTS publishes thousands of US dollars)"},
        "ai_use": AI_USE,
        "latest": {"month": last["m"], "worldwide_bn": last["worldwide"], "worldwide_3mma_bn": last["worldwide_3mma"],
                   "worldwide_3mma_yoy_pct": last["worldwide_3mma_yoy"], "worldwide_yoy_pct": last["worldwide_yoy"],
                   "worldwide_12m_bn": last["worldwide_12m"], "worldwide_12m_yoy_pct": last["worldwide_12m_yoy"],
                   "ytd_bn": round(sum(v for v in ytd if v is not None), 2), "ytd_months": len(ytd),
                   "ytd_yoy_pct": change(sum(ytd), sum(ytd_before)) if len(ytd) == len(ytd_before) and all(v is not None for v in ytd + ytd_before) else None,
                   "regions": regions},
        "cycle": c,
        "chip_cycle": cc,
        "rows": rows,
        "checks": book.get("checks"),
        "problems": sorted(set(problems or [])),
    }
