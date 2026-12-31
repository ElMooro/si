"""Pure building blocks of the jobs breakdown: US payroll jobs industry by industry (BLS), pay and hours, the household survey, the
breadth of hiring across industries and a test of whether narrow hiring came before recessions and S&P 500 falls. No network here."""
from __future__ import annotations

from jb_items import ITEMS, OTHER

SPLIT = "2008-01"           # breadth rule looked at on 1991-2007, judged on 2008 onward
NARROW = 50.0               # fewer than half of industries adding jobs over 3 months
AHEAD = 12
LONG_FROM = "1996-01"
TOTAL = "CES0000000001"


def madd(m, n):
    y, mo = int(m[:4]), int(m[5:7]) + n
    while mo > 12:
        y, mo = y + 1, mo - 12
    while mo < 1:
        y, mo = y - 1, mo + 12
    return "%04d-%02d" % (y, mo)


def parse_bls(series_list):
    """BLS API 'series' list -> {seriesID: {YYYY-MM: value}} (annual averages and blanks dropped)"""
    out = {}
    for s in series_list or []:
        d = out.setdefault(s.get("seriesID"), {})
        for x in s.get("data") or []:
            p = str(x.get("period") or "")
            if not p.startswith("M") or p == "M13":
                continue
            try:
                d["%s-%s" % (x["year"], p[1:])] = float(x["value"])
            except (TypeError, ValueError, KeyError):
                continue
    return {k: v for k, v in out.items() if v}


def chg(s, m, n):
    a, b = s.get(m), s.get(madd(m, -n))
    return None if a is None or b is None else round(a - b, 1)


def pct(s, m, n):
    a, b = s.get(m), s.get(madd(m, -n))
    return None if not a or not b else round((a / b - 1) * 100, 2)


def pct_rank(vals, x):
    if not vals or x is None:
        return None
    return round(100.0 * sum(1 for v in vals if v < x) / len(vals))


def item_row(code, name, section, level, leaf, s, total_now):
    if not s:
        return None
    m = max(s)
    v = s[m]
    c3 = chg(s, m, 3)
    hist = [x for x in (pct(s, k, 12) for k in s if k >= LONG_FROM) if x is not None]
    peak_m = max(s, key=lambda k: s[k])
    return {"c": code, "n": name, "sec": section, "lv": level, "leaf": leaf, "m": m, "v": round(v, 1), "m1": chg(s, m, 1), "m3": None if c3 is None else round(c3 / 3, 1),
            "y1": chg(s, m, 12), "y1p": pct(s, m, 12), "y1p_prev": pct(s, madd(m, -12), 12), "pct": pct_rank(hist, pct(s, m, 12)),
            "share": round(100.0 * v / total_now, 2) if total_now else None, "off_peak": round((v / s[peak_m] - 1) * 100, 2), "peak_m": peak_m,
            "losing": c3 is not None and c3 < 0}


def breadth(series):
    """each month: share of leaf industries with more jobs than 3 months earlier, and than 1 month earlier"""
    leaves = [c for c, _, _, _, leaf in ITEMS if leaf and c in series]
    ms = sorted({m for c in leaves for m in series[c]})
    out = []
    for m in ms:
        a3 = [series[c][m] > series[c][madd(m, -3)] for c in leaves if m in series[c] and madd(m, -3) in series[c]]
        a1 = [series[c][m] > series[c][madd(m, -1)] for c in leaves if m in series[c] and madd(m, -1) in series[c]]
        if len(a3) >= 25:
            out.append({"m": m, "b3": round(100.0 * sum(a3) / len(a3), 1), "b1": round(100.0 * sum(a1) / len(a1), 1) if a1 else None, "n": len(a3)})
    return out


def other_rows(series):
    rows = []
    for code, name, kind in OTHER:
        s = series.get(code) or {}
        if not s:
            continue
        m = max(s)
        r = {"c": code, "n": name, "k": kind, "m": m, "v": s[m], "prev": s.get(madd(m, -1)), "y1": s.get(madd(m, -12))}
        if kind == "pay":
            r["yoy"] = pct(s, m, 12)
            a, b = s.get(m), s.get(madd(m, -3))
            r["ann3"] = round(((a / b) ** 4 - 1) * 100, 2) if a and b else None
        if kind == "rate":
            avg3 = lambda k: (sum(s.get(madd(k, -i)) for i in range(3)) / 3) if all(s.get(madd(k, -i)) is not None for i in range(3)) else None
            now3 = avg3(m)
            lows = [x for x in (avg3(madd(m, -i)) for i in range(1, 13)) if x is not None]
            r["rise"] = round(now3 - min(lows), 2) if now3 is not None and lows else None
            r["low12"] = min(s.get(madd(m, -i)) for i in range(12) if s.get(madd(m, -i)) is not None)
        rows.append(r)
    return rows


def narrow_test(b, usrec, spx):
    """months with narrow hiring (b3 below NARROW) against the rest: how often a recession began within AHEAD months (and none was under
    way), and how often the S&P 500 fell 10% from that month's close within AHEAD months"""
    out = {}
    for name, lo, hi in (("early", "1900-01", SPLIT), ("late", SPLIT, "2100-01")):
        box = {"on": [0, 0, 0, 0], "off": [0, 0, 0, 0]}
        first = last = None
        for r in b:
            m = r["m"]
            if not (lo <= m < hi) or madd(m, AHEAD) > max(usrec or {"0": 0}) or usrec.get(m) is None:
                continue
            k = "on" if r["b3"] < NARROW else "off"
            if usrec.get(m) == 0:
                box[k][0] += 1
                box[k][1] += 1 if any(usrec.get(madd(m, i)) == 1 for i in range(1, AHEAD + 1)) else 0
            if m in spx and madd(m, AHEAD) in spx:
                box[k][2] += 1
                low = min(spx.get(madd(m, i), spx[m]) for i in range(1, AHEAD + 1))
                box[k][3] += 1 if low / spx[m] - 1 <= -0.10 else 0
            first = first or m
            last = m
        o = {"from": first, "to": last}
        for k in ("on", "off"):
            n, h, n2, h2 = box[k]
            o[k + "_n"], o[k + "_rec"] = n, (round(100.0 * h / n) if n else None)
            o[k + "_sn"], o[k + "_fall"] = n2, (round(100.0 * h2 / n2) if n2 else None)
        out[name] = o
    e, l = out["early"], out["late"]
    ok = all((x["on_n"] or 0) >= 6 and x["on_rec"] is not None and x["off_rec"] is not None and x["on_rec"] >= x["off_rec"] + 15 for x in (e, l))
    okf = all((x["on_sn"] or 0) >= 6 and x["on_fall"] is not None and x["off_fall"] is not None and x["on_fall"] >= x["off_fall"] + 10 for x in (e, l))
    out["verdict"] = "held up in both periods" if ok else ("too few narrow months to judge" if min(e.get("on_n") or 0, l.get("on_n") or 0) < 6 else "no edge")
    out["verdict_fall"] = "held up in both periods" if okf else "no edge"
    out["rule"] = {"narrow": NARROW, "ahead": AHEAD, "split": SPLIT}
    return out


def years(series, b):
    s = series.get(TOTAL) or {}
    out = []
    for y in sorted({m[:4] for m in s}):
        d, p = s.get(y + "-12"), s.get(str(int(y) - 1) + "-12")
        if d is None or p is None:
            continue
        bb = [r["b3"] for r in b if r["m"][:4] == y]
        out.append({"y": int(y), "jobs": round(d - p), "b3": round(sum(bb) / len(bb), 1) if bb else None})
    return out


def pack(s, since="1939-01", nd=1):
    ks = [k for k in sorted(s) if k >= since]
    if not ks:
        return None
    out, m = [], ks[0]
    while m <= ks[-1]:
        v = s.get(m)
        out.append(None if v is None else round(v, nd))
        m = madd(m, 1)
    return [ks[0], out]


def revisions(old, new):
    """the two months before the newest, as first fetched against now, for total payrolls (thousands of jobs)"""
    o, n = (old or {}).get(TOTAL) or {}, new.get(TOTAL) or {}
    if not n:
        return []
    m = max(n)
    out = []
    for k in (1, 2):
        mm = madd(m, -k)
        if mm in o and mm in n and madd(mm, -1) in o and madd(mm, -1) in n:
            was, now = o[mm] - o[madd(mm, -1)], n[mm] - n[madd(mm, -1)]
            if abs(now - was) >= 0.05:
                out.append({"m": mm, "was": round(was), "now": round(now), "by": round(now - was)})
    return out


def read_line(rows, other, b):
    t = next((r for r in rows if r["c"] == TOTAL), None)
    if not t:
        return ""
    m1 = t["m1"]
    verb = "added %.0fk jobs" % m1 if m1 is not None and m1 >= 0 else ("lost %.0fk jobs" % -m1 if m1 is not None else "changed jobs by an unknown number")
    s = "US employers %s in %s (3-month average %s)." % (verb, t["m"], ("%+.0fk" % t["m3"]) if t["m3"] is not None else "?")
    u = next((r for r in other if r["c"] == "LNS14000000"), None)
    if u:
        s += " Unemployment %.1f%%." % u["v"]
    if b:
        s += " %.0f%% of industries added jobs over 3 months." % b[-1]["b3"]
    leaves = [r for r in rows if r["leaf"] and r["y1"] is not None]
    if leaves:
        hi = max(leaves, key=lambda r: r["y1"])
        lo = min(leaves, key=lambda r: r["y1"])
        s += " Most added in a year: %s (%+.0fk); most lost: %s (%+.0fk)." % (hi["n"], hi["y1"], lo["n"], lo["y1"])
    return s


def build(series, old, usrec, spx, today):
    tot = series.get(TOTAL) or {}
    total_now = tot[max(tot)] if tot else None
    rows = [x for x in (item_row(c, n, sec, lv, leaf, series.get(c) or {}, total_now) for c, n, sec, lv, leaf in ITEMS) if x]
    b = breadth(series)
    other = other_rows(series)
    lines = {r["c"]: pack(series[r["c"]], "1990-01") for r in rows}
    lines[TOTAL] = pack(tot)
    for c, _, _ in OTHER:
        if series.get(c):
            lines[c] = pack(series[c], "1948-01", 2)
    return {"today": today.isoformat(), "newest": max(tot) if tot else None, "rows": rows, "other": other, "breadth": [[r["m"], r["b3"], r["b1"]] for r in b],
            "lines": lines, "years": years(series, b), "test": narrow_test(b, usrec, spx), "revisions": revisions(old, series), "read": read_line(rows, other, b),
            "counts": {"items": len(rows), "leaves": sum(1 for r in rows if r["leaf"])}, "rules": {"narrow": NARROW, "ahead": AHEAD, "split": SPLIT}}
