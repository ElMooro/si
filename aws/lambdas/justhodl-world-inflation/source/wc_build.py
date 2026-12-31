"""Pure building blocks of the world inflation and real rates book: every country's consumer price inflation (BIS), its central bank's
policy rate (BIS), the real policy rate (policy rate less inflation), and its currency against the dollar (BIS). No network here."""
from __future__ import annotations

import csv
import io

SPLIT = "2009-01"        # real-rate currency test looked at on 1996-2008, judged on 2009 onward
LONG_FROM = "1996-01"
HOT = 5.0
AHEAD = 12
JOIN = {"AT": "1999-01", "BE": "1999-01", "DE": "1999-01", "ES": "1999-01", "FI": "1999-01", "FR": "1999-01", "IE": "1999-01", "IT": "1999-01", "LU": "1999-01",
        "NL": "1999-01", "PT": "1999-01", "GR": "2001-01", "SI": "2007-01", "CY": "2008-01", "MT": "2008-01", "SK": "2009-01", "EE": "2011-01",
        "LV": "2014-01", "LT": "2015-01", "HR": "2023-01", "BG": "2026-01"}     # the month each country took up the euro
EURO = set(JOIN)
FIRST = ("US", "XM")


def code(v):
    return str(v or "").split(":", 1)[0].strip()


def label(v):
    s = str(v or "")
    return s.split(":", 1)[1].strip() if ":" in s else s.strip()


def madd(m, n):
    y, mo = int(m[:4]), int(m[5:7]) + n
    while mo > 12:
        y, mo = y + 1, mo - 12
    while mo < 1:
        y, mo = y - 1, mo + 12
    return "%04d-%02d" % (y, mo)


def num(v):
    try:
        x = float(v)
        return x if x == x and abs(x) < 1e12 else None
    except (TypeError, ValueError):
        return None


def flat_rows(src):
    """BIS flat CSV (the text, or an open text file read line by line so a large file never sits in memory whole) -> iterator of
    {dim: value} with codes split off"""
    rd = csv.reader(io.StringIO(src) if isinstance(src, str) else src)
    hdr = [h.split(":", 1)[0].strip().lstrip("\ufeff") for h in next(rd)]
    for raw in rd:
        if len(raw) < len(hdr) - 4:
            continue
        yield dict(zip(hdr, raw))


def read_cpi(text):
    """-> ({area: {YYYY-MM: yoy %}}, {area: name}); monthly only"""
    yoy, names = {}, {}
    for r in flat_rows(text):
        if code(r.get("FREQ")) != "M" or code(r.get("UNIT_MEASURE")) != "771":
            continue
        a = code(r.get("REF_AREA"))
        p = (r.get("TIME_PERIOD") or "").strip()
        v = num(r.get("OBS_VALUE"))
        if len(p) == 7 and v is not None:
            yoy.setdefault(a, {})[p] = round(v, 2)
            names[a] = label(r.get("REF_AREA"))
    return {a: dict(sorted(s.items())) for a, s in yoy.items()}, names


def read_fx(text):
    """-> {area: {YYYY-MM: units of currency per US dollar at month end}}"""
    out = {}
    for r in flat_rows(text):
        if code(r.get("FREQ")) != "M" or code(r.get("COLLECTION")) != "E":
            continue
        p = (r.get("TIME_PERIOD") or "").strip()
        v = num(r.get("OBS_VALUE"))
        if len(p) == 7 and v:
            out.setdefault(code(r.get("REF_AREA")), {})[p] = v
    return {a: dict(sorted(s.items())) for a, s in out.items()}


def at_or_before(s, m, back=2):
    for k in range(back + 1):
        v = s.get(madd(m, -k))
        if v is not None:
            return v
    return None


def fx_change(fx, a, m, n):
    """the currency's move against the dollar over n months to m, in % (positive = the currency rose)"""
    s = fx.get(a) or {}
    now, then = s.get(m), s.get(madd(m, -n))
    if not now or not then:
        return None
    return round((then / now - 1) * 100, 2)


def pct_rank(vals, x):
    if not vals or x is None:
        return None
    return round(100.0 * sum(1 for v in vals if v < x) / len(vals))


def row(a, name, cpi, pol, fx):
    s = cpi.get(a) or {}
    if not s:
        return None
    m = max(s)
    v = s[m]
    p = pol.get(a) or {}
    rate = at_or_before(p, m)
    rate_y = at_or_before(p, madd(m, -12))
    v_y = s.get(madd(m, -12))
    hist = [x for k, x in s.items() if k >= LONG_FROM]
    real = None if rate is None else round(rate - v, 2)
    real_y = None if rate_y is None or v_y is None else round(rate_y - v_y, 2)
    fxa = "XM" if a in EURO else a
    fm = max((fx.get(fxa) or {"": 0})) if fx.get(fxa) else None
    return {"a": a, "n": name, "m": m, "cpi": v, "cpi_3m": s.get(madd(m, -3)), "cpi_1y": v_y, "avg": round(sum(hist) / len(hist), 2) if hist else None,
            "pct": pct_rank(hist, v), "peak": max(hist) if hist else None, "rate": rate, "rate_1y": rate_y, "real": real, "real_1y": real_y,
            "fx_m": fm, "fx12": fx_change(fx, fxa, fm, 12) if fm else None, "fx60": fx_change(fx, fxa, fm, 60) if fm else None,
            "rising": v_y is not None and s.get(madd(m, -3)) is not None and v > s[madd(m, -3)] and v > v_y, "first": min(s), "euro": a in EURO}


def real_test(cpi, pol, fx):
    """Each month from 1996: rank areas by real policy rate (euro members after 1999 counted once as the euro area). The top third's
    currencies against the bottom third's, against the dollar over the next 12 months (spot, interest not counted). Split at SPLIT."""
    months = sorted({m for s in cpi.values() for m in s if m >= LONG_FROM})
    rows = []
    for m in months:
        pick = []
        for a, s in cpi.items():
            if (a in EURO and m >= JOIN[a]) or (a == "XM" and m < "1999-01") or a == "US":
                continue
            v = s.get(m)
            r = (pol.get(a) or {}).get(m)
            g = fx_change(fx, "XM" if a in EURO and m >= JOIN[a] else a, madd(m, AHEAD), AHEAD)
            if v is None or r is None or g is None:
                continue
            pick.append((r - v, g))
        if len(pick) < 9:
            continue
        pick.sort()
        k = len(pick) // 3
        lo = sum(x[1] for x in pick[:k]) / k
        hi = sum(x[1] for x in pick[-k:]) / k
        rows.append((m, hi, lo, len(pick)))
    out = {}
    for name, a, b in (("early", "1900-01", SPLIT), ("late", SPLIT, "2100-01")):
        sel = [x for x in rows if a <= x[0] < b]
        if not sel:
            out[name] = {"n": 0}
            continue
        out[name] = {"from": sel[0][0], "to": sel[-1][0], "n": len(sel), "areas": round(sum(x[3] for x in sel) / len(sel)),
                     "high": round(sum(x[1] for x in sel) / len(sel), 2), "low": round(sum(x[2] for x in sel) / len(sel), 2),
                     "high_beat": round(100.0 * sum(1 for x in sel if x[1] > x[2]) / len(sel))}
        out[name]["gap"] = round(out[name]["high"] - out[name]["low"], 2)
    e, l = out["early"], out["late"]
    ok = all(x.get("n", 0) >= 60 and x["gap"] >= 1.0 and x["high_beat"] >= 55 for x in (e, l))
    out["verdict"] = "held up in both periods" if ok else ("too few months to judge" if min(e.get("n", 0), l.get("n", 0)) < 60 else "no edge")
    out["rule"] = {"ahead_months": AHEAD, "split": SPLIT, "third": True}
    return out


def years(cpi, pol):
    """each year (December): middle inflation across countries, share above HOT, share with real rates below zero"""
    ys = sorted({m[:4] for s in cpi.values() for m in s if m[5:] == "12"})
    out = []
    for y in ys:
        m = y + "-12"
        v = sorted(s[m] for a, s in cpi.items() if m in s and not (a in EURO and m >= JOIN[a]))
        if len(v) < 10:
            continue
        reals = [pol[a][m] - cpi[a][m] for a in cpi if m in cpi[a] and m in (pol.get(a) or {}) and not (a in EURO and m >= JOIN[a])]
        out.append({"y": int(y), "n": len(v), "mid": round(v[len(v) // 2], 2), "hot": round(100.0 * sum(1 for x in v if x > HOT) / len(v)),
                    "neg_real": round(100.0 * sum(1 for x in reals if x < 0) / len(reals)) if reals else None})
    return out


def pack(s, since="1960-01"):
    ks = [k for k in sorted(s) if k >= since]
    if not ks:
        return None
    out, m = [], ks[0]
    while m <= ks[-1]:
        out.append(s.get(m))
        m = madd(m, 1)
    return [ks[0], out]


def read_line(rows):
    us = next((r for r in rows if r["a"] == "US"), None)
    if not us:
        return ""
    s = "US consumer prices rose %.1f%% on a year to %s" % (us["cpi"], us["m"])
    if us.get("real") is not None:
        s += "; with the Fed's rate at %.2f%%, the real policy rate is %+.1f points." % (us["rate"], us["real"])
    else:
        s += "."
    c = [r for r in rows if r["a"] not in ("US", "XM") and not r["euro"] and r["m"] >= madd(us["m"], -3)]
    if c:
        hi = max(c, key=lambda r: r["cpi"])
        s += " Highest inflation: %s %.1f%%." % (hi["n"], hi["cpi"])
        rr = [r for r in c if r.get("real") is not None]
        if rr:
            t = max(rr, key=lambda r: r["real"])
            b = min(rr, key=lambda r: r["real"])
            s += " Highest real rate: %s %+.1f; lowest: %s %+.1f." % (t["n"], t["real"], b["n"], b["real"])
    return s


def with_ecb(pol):
    """euro members carry the ECB's rate from the month they took up the euro (the BIS lists it under the euro area only)"""
    out = dict(pol)
    for a, j in JOIN.items():
        xm = {m: v for m, v in (pol.get("XM") or {}).items() if m >= j}
        out[a] = dict(sorted({**{m: v for m, v in (pol.get(a) or {}).items() if m < j}, **xm}.items()))
    return out


def build(cpi, names, pol, fx, today):
    test = real_test(cpi, pol, fx)
    pol = with_ecb(pol)
    rows = [x for x in (row(a, names.get(a, a), cpi, pol, fx) for a in cpi) if x]
    first = [r for r in rows if r["a"] in FIRST]
    first.sort(key=lambda r: FIRST.index(r["a"]))
    rest = sorted([r for r in rows if r["a"] not in FIRST], key=lambda r: -(r["cpi"] if r["cpi"] is not None else -99))
    rows = first + rest
    lines = {r["a"]: {"cpi": pack(cpi[r["a"]]), "rate": pack({k: v for k, v in (pol.get(r["a"]) or {}).items()}),
                      "real": pack({m: round((pol.get(r["a"]) or {})[m] - v, 2) for m, v in cpi[r["a"]].items() if m in (pol.get(r["a"]) or {})})} for r in rows}
    newest = max((r["m"] for r in rows), default=None)
    return {"today": today.isoformat(), "newest": newest, "rows": rows, "lines": lines, "years": years(cpi, pol), "test": test,
            "read": read_line(rows), "counts": {"areas": len(rows), "with_rate": sum(1 for r in rows if r["rate"] is not None)},
            "rules": {"hot": HOT, "split": SPLIT, "long_from": LONG_FROM}}
