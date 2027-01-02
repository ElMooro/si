"""Pure building blocks of the credit cycle book: BIS bulk flat files (credit-to-GDP gaps, debt service ratios, real house prices,
total credit) -> every country's credit cycle, the Basel warning zone, a test of the warning against later house price slumps.
No network here."""
from __future__ import annotations

import csv
import io

WARN = 10.0          # Basel III countercyclical buffer guide: a gap above 10 points is the top of the scale
BUILD = 2.0          # buffer guidance starts at a gap of 2 points
SLUMP = -10.0        # real house prices 10% below the quarter's level at some point in the next 12 quarters
CRUNCH = -5.0        # private credit-to-GDP 5 points below the quarter's level at some point in the next 12 quarters
AHEAD = 12
SPLIT = "2000-Q1"
FIRST = "US"
AGG = {"XM", "5R", "4T", "G2", "5A", "XW"}


def code(v):
    v = (v or "").strip()
    return v.split(":", 1)[0].strip() if ":" in v else v


def label(v):
    v = (v or "").strip()
    return v.split(":", 1)[1].strip() if ":" in v else v


def parse_flat(text):
    """BIS bulk flat CSV ('CODE:Label' headers and 'CODE: label' cells) -> (rows of {dim: code}, {area code: name}, headers)"""
    rd = csv.reader(io.StringIO(text.lstrip("\ufeff")))
    hdr = next(rd)
    keys = [h.split(":", 1)[0].strip() for h in hdr]
    rows, names = [], {}
    for raw in rd:
        if len(raw) < len(keys) - 3:
            continue
        row = {}
        for k, v in zip(keys, raw):
            row[k] = v.strip() if k in ("TIME_PERIOD", "OBS_VALUE", "TITLE_TS") else code(v)
            if k in ("BORROWERS_CTY", "REF_AREA") and ":" in v:
                names[code(v)] = label(v)
        rows.append(row)
    return rows, names, keys


def to_sdmx_csv(rows, keys):
    """the same rows written the way the old SDMX-CSV bank files are (codes only), so data/warm/bis readers keep working"""
    keep = [k for k in keys if k not in ("STRUCTURE", "STRUCTURE_ID", "ACTION")]
    out = io.StringIO()
    w = csv.writer(out, lineterminator="\n")
    w.writerow(keep)
    for r in rows:
        if r.get("TIME_PERIOD") and r.get("OBS_VALUE") not in (None, ""):
            w.writerow([r.get(k, "") for k in keep])
    return out.getvalue()


def num(v):
    try:
        x = float(v)
        return x if x == x and abs(x) < 1e12 else None
    except (TypeError, ValueError):
        return None


def series(rows, area_key, want, value_key="OBS_VALUE"):
    """{area: {period: value}} for rows matching every want item"""
    out = {}
    for r in rows:
        if any(r.get(k) != v for k, v in want.items()):
            continue
        x = num(r.get(value_key))
        p = r.get("TIME_PERIOD")
        if x is None or not p or "-Q" not in p:
            continue
        out.setdefault(r.get(area_key), {})[p] = x
    return out


def qadd(p, n):
    y, q = int(p[:4]), int(p[-1])
    k = y * 4 + (q - 1) + n
    return "%d-Q%d" % (k // 4, k % 4 + 1)


def extract(gap_rows, dsr_rows, spp_rows, tc_rows):
    gap = series(gap_rows, "BORROWERS_CTY", {"CG_DTYPE": "C"})
    ratio = series(gap_rows, "BORROWERS_CTY", {"CG_DTYPE": "A"})
    trend = series(gap_rows, "BORROWERS_CTY", {"CG_DTYPE": "B"})
    dsr = {s: series(dsr_rows, "BORROWERS_CTY", {"DSR_BORROWERS": s}) for s in ("P", "H", "N")}
    hy = series(spp_rows, "REF_AREA", {"VALUE": "R", "UNIT_MEASURE": "771"})
    hi = series(spp_rows, "REF_AREA", {"VALUE": "R", "UNIT_MEASURE": "628"})
    credit = {}
    for sector in ("P", "H", "N", "G"):
        best = {}
        for val in ("M", "N"):
            s = series(tc_rows, "BORROWERS_CTY", {"TC_BORROWERS": sector, "TC_LENDERS": "A", "UNIT_TYPE": "770", "VALUATION": val, "TC_ADJUST": "A"})
            for a, v in s.items():
                if a not in best or (len(v) > len(best[a]) + 8):
                    best[a] = v
        credit[sector] = best
    return {"gap": gap, "ratio": ratio, "trend": trend, "dsr": dsr["P"], "dsr_h": dsr["H"], "dsr_n": dsr["N"], "house_yoy": hy, "house": hi,
            "credit_h": credit["H"], "credit_n": credit["N"], "credit_g": credit["G"], "credit_p": credit["P"]}


def last(s):
    if not s:
        return None, None
    p = max(s)
    return p, s[p]


def pct_rank(s, v):
    vals = [x for x in s.values() if x is not None]
    if not vals or v is None:
        return None
    return round(100.0 * sum(1 for x in vals if x <= v) / len(vals))


def zone(g):
    if g is None:
        return None
    return "warn" if g > WARN else "build" if g > BUILD else "calm"


def ahead_min(s, p, n=AHEAD):
    """lowest value in the n quarters after p (None if fewer than n quarters are known)"""
    if qadd(p, n) > max(s):
        return None
    vals = [s.get(qadd(p, k)) for k in range(1, n + 1)]
    vals = [v for v in vals if v is not None]
    return min(vals) if vals else None


def slump_after(house, p):
    base = house.get(p)
    lo = ahead_min(house, p) if base else None
    if lo is None:
        return None
    return (lo / base - 1) * 100 <= SLUMP


def crunch_after(ratio, p):
    base = ratio.get(p)
    lo = ahead_min(ratio, p) if base is not None else None
    if lo is None:
        return None
    return lo - base <= CRUNCH


def row(a, name, d):
    g = d["gap"].get(a, {})
    gp, gv = last(g)
    out = {"a": a, "n": name, "q": gp, "gap": round(gv, 1) if gv is not None else None, "zone": zone(gv)}
    if gp:
        prev = g.get(qadd(gp, -4))
        out["gap_c4"] = round(gv - prev, 1) if prev is not None else None
        out["gap_pct"] = pct_rank(g, gv)
        hi_p = max(g, key=lambda k: g[k])
        out["gap_max"], out["gap_max_q"] = round(g[hi_p], 1), hi_p
        n = 0
        k = gp
        while k in g and g[k] > WARN:
            n += 1
            k = qadd(k, -1)
        out["warn_q"] = n
    rp, rv = last(d["ratio"].get(a, {}))
    out["ratio"] = round(rv, 1) if rv is not None else None
    ds = d["dsr"].get(a, {})
    dp, dv = last(ds)
    if dp:
        avg = sum(ds.values()) / len(ds)
        prev = ds.get(qadd(dp, -4))
        out.update({"dsr": round(dv, 1), "dsr_q": dp, "dsr_avg": round(avg, 1), "dsr_dev": round(dv - avg, 1), "dsr_c4": round(dv - prev, 1) if prev is not None else None})
    hp, hv = last(d["house_yoy"].get(a, {}))
    if hp:
        out.update({"house_yoy": round(hv, 1), "house_q": hp})
    hs = d["house"].get(a, {})
    if hs:
        lp, lv = last(hs)
        peak = max(hs.values())
        pk = max(hs, key=lambda k: hs[k])
        out.update({"house_dd": round((lv / peak - 1) * 100, 1), "house_peak_q": pk})
    for k in ("credit_h", "credit_n", "credit_g"):
        p, v = last(d[k].get(a, {}))
        if p:
            out[k] = round(v, 1)
    sig = []
    if out.get("gap") is not None and out["gap"] > WARN:
        sig.append("credit gap above 10")
    if out.get("dsr_dev") is not None and out["dsr_dev"] > 2:
        sig.append("debt service well above its average")
    if out.get("house_yoy") is not None and out["house_yoy"] > 8:
        sig.append("real house prices up fast")
    out["signals"] = sig
    return out


def test(d):
    """pooled over countries: how often a real house price slump (or a credit squeeze) followed within 3 years, after quarters with a gap
    above 10 against any quarter, before 2000 and from 2000"""
    out = {}
    for what, key, fn in (("slump", "house", slump_after), ("crunch", "ratio", crunch_after)):
        for per, lo, hi in (("early", "0000", SPLIT), ("late", SPLIT, "9999")):
            hit_w = n_w = hit_a = n_a = 0
            countries = set()
            for a, g in d["gap"].items():
                if a in AGG:
                    continue
                ref = d[key].get(a, {})
                if not ref:
                    continue
                for p, gv in g.items():
                    if not (lo <= p < hi) or p not in ref:
                        continue
                    res = fn(ref, p)
                    if res is None:
                        continue
                    n_a += 1
                    hit_a += res
                    if gv > WARN:
                        n_w += 1
                        hit_w += res
                        countries.add(a)
            out["%s_%s" % (what, per)] = {"n_warn": n_w, "hit_warn": hit_w, "share_warn": round(100.0 * hit_w / n_w) if n_w else None,
                                         "n_all": n_a, "share_all": round(100.0 * hit_a / n_a) if n_a else None, "countries": len(countries)}
    return out


def episodes(d):
    """first quarter a gap went above 10 after 8 or more quarters at or below it, and what followed"""
    out = []
    for a, g in d["gap"].items():
        ks = sorted(g)
        below = 0
        for p in ks:
            v = g[p]
            if v > WARN:
                if below >= 8:
                    e = {"a": a, "q": p, "gap": round(v, 1)}
                    h = d["house"].get(a, {})
                    e["slump"] = slump_after(h, p) if p in h else None
                    r = d["ratio"].get(a, {})
                    e["crunch"] = crunch_after(r, p) if p in r else None
                    # deepest real house price fall within 3 years
                    if p in h:
                        lo = ahead_min(h, p)
                        e["house_low"] = round((lo / h[p] - 1) * 100, 1) if lo else None
                    peak = max((g[qadd(p, k)] for k in range(0, 24) if qadd(p, k) in g), default=v)
                    e["peak"] = round(peak, 1)
                    out.append(e)
                below = 0
            else:
                below += 1
    out.sort(key=lambda e: e["q"], reverse=True)
    return out


def pack(s, digits=1):
    """{period: v} -> [first period, [values]] with None gaps, quarter by quarter"""
    if not s:
        return None
    ks = sorted(s)
    p, end, vals = ks[0], ks[-1], []
    while p <= end:
        v = s.get(p)
        vals.append(round(v, digits) if v is not None else None)
        p = qadd(p, 1)
    return [ks[0], vals]


def years(d, areas):
    """year-end gap for every country since 1980 for the heat grid"""
    out = {}
    for a in areas:
        g = d["gap"].get(a, {})
        row = {}
        for y in range(1980, 2100):
            for q in (4, 3, 2, 1):
                p = "%d-Q%d" % (y, q)
                if p in g:
                    row[y] = round(g[p], 1)
                    break
        if row:
            out[a] = row
    return out


def read_line(rows):
    if not rows:
        return ""
    us = next((r for r in rows if r["a"] == FIRST), None)
    warn = [r for r in rows if r.get("zone") == "warn" and r["a"] not in AGG]
    s = ""
    if us and us.get("gap") is not None:
        s += "US private credit is %s points %s its long-run trend (%s)." % (abs(us["gap"]), "above" if us["gap"] >= 0 else "below", us["q"])
    if warn:
        s += " Above the Basel warning line of 10: " + ", ".join("%s %+.1f" % (r["n"], r["gap"]) for r in warn[:6]) + "."
    else:
        s += " No country is above the Basel warning line of 10."
    return s.strip()


def build(gap_rows, dsr_rows, spp_rows, tc_rows, names, today):
    d = extract(gap_rows, dsr_rows, spp_rows, tc_rows)
    areas = sorted(set(d["gap"]) | set(d["dsr"]) | set(d["house_yoy"]))
    rows = [row(a, names.get(a, a), d) for a in areas]
    first = [r for r in rows if r["a"] == FIRST]
    groups = [r for a in ("XW", "XM", "5R", "4T", "G2", "5A") for r in rows if r["a"] == a]
    rest = sorted([r for r in rows if r["a"] != FIRST and r["a"] not in AGG], key=lambda r: (r.get("gap") is None, -(r.get("gap") or 0), r["n"]))
    rows = first + groups + rest
    hist = {}
    for a in areas:
        h = {k: pack(d[k].get(a, {})) for k in ("gap", "ratio", "trend", "dsr", "dsr_h", "dsr_n", "house_yoy", "credit_h", "credit_n")}
        hist[a] = {k: v for k, v in h.items() if v}
    newest = max((r["q"] for r in rows if r.get("q")), default=None)
    return {"today": today.isoformat(), "newest": newest, "rows": rows, "hist": hist, "years": years(d, [r["a"] for r in rows]),
            "test": test(d), "episodes": episodes(d), "read": read_line(rows),
            "rules": {"warn": WARN, "build": BUILD, "slump": SLUMP, "crunch": CRUNCH, "ahead_quarters": AHEAD, "split": SPLIT},
            "counts": {"countries": sum(1 for r in rows if r["a"] not in AGG and r.get("gap") is not None), "areas": len(rows), "warn": sum(1 for r in rows if r.get("zone") == "warn" and r["a"] not in AGG),
                       "build": sum(1 for r in rows if r.get("zone") == "build" and r["a"] not in AGG)}}
