"""justhodl-worldbank-wgi — World Bank Worldwide Governance Indicators (Kaufmann & Kraay), annual 1996→.

Public Excel in the WGI download zip (no key):
  https://www.worldbank.org/content/dam/sites/govindicators/doc/wgidataset_excel.zip  -> wgidataset.xlsx (long format)
  columns: code, countryname, year, indicator (cc ge pv rq rl va), estimate, stddev, nsource, pctrank, pctranklower, pctrankupper
Six dimensions: Voice & Accountability, Political Stability / No Violence, Government Effectiveness, Regulatory Quality,
Rule of Law, Control of Corruption. We publish the estimate (−2.5 … +2.5) per country per dimension and a latest-year
percentile grid. Descriptive only.
"""
from __future__ import annotations

import io
import re
import zipfile

import risk_sources as RS

SLUG = "worldbank-wgi"
ZIP = "https://www.worldbank.org/content/dam/sites/govindicators/doc/wgidataset_excel.zip"
# Since the 2025 revision the World Bank writes each release to its own workbook; the zip above stopped at 2023.
NEW = "https://www.worldbank.org/content/dam/sites/govindicators/doc/wgidataset_with_sourcedata-2026.xlsx"
MAX_SHEET = 220 * 1024 * 1024           # unpacked bytes of one sheet this function's memory can read
PAGE = "https://www.worldbank.org/en/publication/worldwide-governance-indicators"
DIMS = {"va": "Voice and Accountability", "pv": "Political Stability and Absence of Violence",
        "ge": "Government Effectiveness", "rq": "Regulatory Quality", "rl": "Rule of Law", "cc": "Control of Corruption"}


def parse(rows):
    """long rows -> {(code, ind): {'name':..., 'est': [[date, v]], 'rank': [[date, v]]}}"""
    header = [str(h).strip().lower() if h is not None else "" for h in rows[0]]
    col = {h: i for i, h in enumerate(header)}
    for need in ("code", "countryname", "year", "indicator", "estimate", "pctrank"):
        if need not in col:
            raise RuntimeError(f"WGI workbook header changed: {header}")
    out = {}
    for r in rows[1:]:
        if not r or len(r) <= col["pctrank"]:
            continue
        code, ind = r[col["code"]], r[col["indicator"]]
        if not code or ind not in DIMS:
            continue
        try:
            y = int(float(r[col["year"]]))
        except (TypeError, ValueError):
            continue
        d = f"{y}-12-31"
        slot = out.setdefault((str(code), ind), {"name": r[col["countryname"]], "est": [], "rank": []})
        v = RS.parse_num(r[col["estimate"]])
        if v is not None:
            slot["est"].append([d, v])
        v = RS.parse_num(r[col["pctrank"]])
        if v is not None:
            slot["rank"].append([d, v])
    return out


def _dim(text):
    """'cc' for 'cc', 'CC.EST', 'Control of Corruption' ...; None for anything else."""
    t = str(text or "").strip().lower()
    if t in DIMS:
        return t
    for k, name in DIMS.items():
        if t.startswith(name.lower()[:14]) or re.match(r"(gov_wgi_)?%s[._]" % k, t):
            return k
    return None


def _columns(header):
    """Find the columns of the revised workbook by what they are called, whatever the exact wording."""
    h = [str(x or "").strip().lower() for x in header]

    def pick(*tests):
        for test in tests:
            for i, x in enumerate(h):
                if x and test(x):
                    return i
        return None
    return {"code": pick(lambda x: x in ("code", "iso3", "countrycode"), lambda x: "code" in x and ("economy" in x or "country" in x)),
            "name": pick(lambda x: x in ("countryname", "country", "economy"), lambda x: "name" in x and ("economy" in x or "country" in x)),
            "year": pick(lambda x: x == "year"),
            "ind": pick(lambda x: x == "indicator", lambda x: "dimension" in x or "indicator" in x),
            "est": pick(lambda x: x == "estimate", lambda x: x.startswith("governance estimate")),
            "rank": pick(lambda x: x == "pctrank", lambda x: x.startswith("percentile rank") and "low" not in x and "up" not in x)}


def parse_new(sheets):
    """[(sheet name, rows)] of the revised workbook -> the same shape as parse(). Raises when it isn't surely that."""
    out = {}
    for name, rows in sheets:
        for at, row in enumerate(rows[:8]):
            c = _columns(row)
            if None not in (c["code"], c["year"], c["est"]):
                break
        else:
            continue
        for r in rows[at + 1:]:
            get = lambda k: r[c[k]] if c[k] is not None and c[k] < len(r) else None
            code, ind = get("code"), _dim(get("ind")) if c["ind"] is not None else _dim(name)
            v = RS.parse_num(get("est"))
            try:
                y = int(float(get("year")))
            except (TypeError, ValueError):
                continue
            if not code or not ind or v is None:
                continue
            slot = out.setdefault((str(code), ind), {"name": get("name") or str(code), "est": [], "rank": []})
            slot["est"].append([f"{y}-12-31", v])
            rk = RS.parse_num(get("rank"))
            if rk is not None:
                slot["rank"].append([f"{y}-12-31", rk])
    values = [p[1] for s in out.values() for p in s["est"]]
    if len({c for c, _ in out}) < 180 or {i for _, i in out} != set(DIMS):
        raise RuntimeError("revised WGI workbook: economies or dimensions missing")
    if max(abs(v) for v in values) > 5 or abs(sum(values) / len(values)) > 0.5:
        raise RuntimeError("revised WGI workbook: not on the estimate scale")
    for s in out.values():
        s["est"].sort()
        s["rank"].sort()
        if len({d for d, _ in s["est"]}) != len(s["est"]):
            raise RuntimeError("revised WGI workbook: a year appears twice")
    return out


def fill_ranks(data):
    """Percentile among the economies of that year and dimension, where the workbook gives none. Returns True if used."""
    if any(s["rank"] for s in data.values()):
        return False
    pool = {}
    for (code, ind), s in data.items():
        for d, v in s["est"]:
            pool.setdefault((ind, d), []).append(v)
    for (code, ind), s in data.items():
        for d, v in s["est"]:
            xs = pool[(ind, d)]
            s["rank"].append([d, 100.0 * sum(x < v for x in xs) / (len(xs) - 1) if len(xs) > 1 else 50.0])
    return True


def read_new(blob):
    book = RS.Xlsx(blob)
    if max(i.file_size for i in book.z.infolist()) > MAX_SHEET:
        raise RuntimeError("revised WGI workbook is too large to read here")
    return parse_new((name, book.rows(name)) for name in book.sheet_names())


def load(pk):
    """The revised workbook; the older zip (to 2023) when that is refused or isn't understood."""
    try:
        blob = RS.http_get(NEW, timeout=120, retries=0)
        data = read_new(blob)
        pk.raw(NEW.rsplit("/", 1)[-1], blob, "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet", url=NEW)
        return data
    except Exception as exc:  # noqa: BLE001
        pk.file_status(NEW.rsplit("/", 1)[-1], NEW, f"not used: {exc}")
        pk.note(f"The World Bank's newer workbook could not be used on this run ({str(exc)[:120]}), so the older download, which ends in 2023, is shown.")
    blob = RS.http_get(ZIP, timeout=120)
    pk.raw("wgidataset_excel.zip", blob, "application/zip", url=ZIP)
    z = zipfile.ZipFile(io.BytesIO(blob))
    name = next((n for n in z.namelist() if n.lower().endswith(".xlsx")), None)
    if not name:
        raise RuntimeError(f"WGI zip has no xlsx: {z.namelist()}")
    return parse(RS.Xlsx(z.read(name)).rows(0))


def build(event):
    pk = RS.Packet(
        SLUG, "World Bank WGI", "World Bank Worldwide Governance Indicators (WGI)",
        "Six aggregate governance indicators for ~210 economies since 1996 — voice and accountability, political stability "
        "and absence of violence, government effectiveness, regulatory quality, rule of law, control of corruption — "
        "combining 30+ underlying data sources. Governance quality is the slow-moving backdrop behind sovereign ratings "
        "and default histories. Read from the World Bank's public download.",
        {"provider": "World Bank — Kaufmann & Kraay", "url": PAGE, "docs": "https://www.worldbank.org/en/publication/worldwide-governance-indicators/interactive-data-access",
         "license": "CC BY 4.0", "cadence": "annual (autumn update)"},
        cadence="weekly")
    pk.hot_tail = 8                     # 1,284 annual series: eight years in the hot packet, full history in warm
    data = load(pk)
    own_ranks = fill_ranks(data)
    latest_year = max(int(p[0][:4]) for s in data.values() for p in s["est"]) if data else None
    grid = {}
    for (code, ind), s in sorted(data.items()):
        rec = pk.add_series(f"{ind.upper()}_{code}", f"{s['name']} — {DIMS[ind]} (estimate)", s["est"], unit="estimate −2.5…+2.5",
                            freq="annual", group=ind, iso3=code, country=s["name"])
        if rec:
            g = grid.setdefault(code, {"name": s["name"], "year": rec["date"][:4]})
            rk = next((v for d, v in reversed(s["rank"]) if d == rec["date"]), None)
            g[ind] = round(rec["latest"], 2)
            g[ind + "_rank"] = round(rk, 1) if rk is not None else None
            prior = next((v for d, v in s["est"] if d[:4] == str(int(rec["date"][:4]) - 5)), None)
            g[ind + "_chg5"] = round(rec["latest"] - prior, 2) if prior is not None else None
    rows = []
    for code, g in grid.items():
        avg = [g.get(k) for k in DIMS if g.get(k) is not None]
        rows.append([code, g["name"], g["year"]] + [g.get(k + "_rank") for k in DIMS] +
                    [round(sum(avg) / len(avg), 2) if avg else None, g.get("pv_chg5")])
    rows.sort(key=lambda r: (r[-2] if r[-2] is not None else 9))
    pk.add_table("grid", ["ISO3", "Country", "Year"] + [DIMS[k] + " (pct rank)" for k in DIMS] + ["Mean estimate", "Δ5y political stability"], rows,
                 title=f"Governance percentile ranks, {latest_year}", note="Percentile rank 0–100 among all economies that year; mean estimate averages the six point estimates (−2.5 … +2.5). Sorted weakest first.")
    if rows:
        pk.kpi("Economies covered", str(len(rows)), f"latest year {latest_year} · six dimensions", "info")
        worst = rows[0]
        pk.kpi("Weakest mean governance", f"{worst[1]}", f"mean estimate {worst[-2]}", "neg")
        fall = sorted([r for r in rows if r[-1] is not None], key=lambda r: r[-1])[:3]
        if fall:
            pk.kpi("Largest 5y fall, political stability", f"{fall[0][1]} {fall[0][-1]:+.2f}", ", ".join(f"{r[1]} {r[-1]:+.2f}" for r in fall[1:]), "warning")
        us = grid.get("USA")
        if us:
            pk.kpi("United States", f"RL {us.get('rl')} · PV {us.get('pv')}", f"rule of law / political stability estimates, {us['year']}", "info")
    pk.note("Estimates are in standard-normal units (mean 0, s.d. 1 across economies each year); differences of less than ~0.3 are usually "
            "within the margin of error. The World Bank updates the series each autumn with a one-year lag.")
    if own_ranks:
        pk.note("The newer workbook gives no percentile ranks; they are worked out here as the share of economies with a lower estimate that year.")
    return pk


def lambda_handler(event, context=None):
    return RS.run(SLUG, build, event)
