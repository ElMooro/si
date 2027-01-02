"""Pure building blocks of the inflation breakdown (consumer prices by component). No network here."""
from __future__ import annotations

from ib_items import ITEMS, GAUGES, SECTIONS

SPLIT = "2000-01"           # breadth rule looked at on 1978-1999, judged on 2000 onward
HOT = 4.0                   # an item is running hot above 4% a year
AHEAD = 6                   # months ahead for the test
LONG_FROM = "1996-01"


def add_months(m, n):
    y, mo = int(m[:4]), int(m[5:7]) + n
    while mo > 12:
        y, mo = y + 1, mo - 12
    while mo < 1:
        y, mo = y - 1, mo + 12
    return "%04d-%02d" % (y, mo)


def parse_bls(series_list):
    """BLS API 'series' list -> {seriesID: {YYYY-MM: value}} (annual averages M13 and blanks dropped)"""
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
    return out


def yoy(s, m):
    a, b = s.get(m), s.get(add_months(m, -12))
    return round((a / b - 1) * 100, 2) if a and b else None


def ann(s, m, n):
    a, b = s.get(m), s.get(add_months(m, -n))
    return round(((a / b) ** (12.0 / n) - 1) * 100, 2) if a and b else None


def yoy_line(s):
    return {m: v for m, v in ((m, yoy(s, m)) for m in sorted(s)) if v is not None}


def pct_rank(vals, x):
    if not vals or x is None:
        return None
    return round(100.0 * sum(1 for v in vals if v < x) / len(vals))


def item_row(code, name, section, level, leaf, nsa, sa):
    s = nsa.get(code) or {}
    if not s:
        return None
    last = max(s)
    y = yoy(s, last)
    line = yoy_line(s)
    hist = [v for m, v in line.items() if m >= LONG_FROM]
    a = sa.get(code) or {}
    sa_last = max(a) if a else None
    return {"c": code, "n": name, "sec": section, "lv": level, "leaf": leaf, "month": last, "yoy": y,
            "yoy_3m_ago": yoy(s, add_months(last, -3)), "yoy_1y_ago": yoy(s, add_months(last, -12)),
            "m1": ann(a, sa_last, 1) if sa_last == last else None, "m3": ann(a, sa_last, 3) if sa_last == last else None,
            "m6": ann(a, sa_last, 6) if sa_last == last else None, "sa": bool(a),
            "pct": pct_rank(hist, y), "avg": round(sum(hist) / len(hist), 2) if hist else None, "first": min(s)}


def breadth(nsa):
    """each month: how many leaf items are read, share above HOT, share falling in price, share speeding up (YoY above 3 months before),
    and the middle leaf's YoY"""
    leaves = [c for c, _n, _s, _l, lf in ITEMS if lf]
    lines = {c: yoy_line(nsa.get(c) or {}) for c in leaves}
    months = sorted({m for ln in lines.values() for m in ln})
    out = []
    for m in months:
        now = [ln[m] for ln in lines.values() if m in ln]
        acc = [1 if ln[m] > ln[add_months(m, -3)] else 0 for ln in lines.values() if m in ln and add_months(m, -3) in ln]
        if len(now) < 15:
            continue
        now_s = sorted(now)
        out.append({"m": m, "n": len(now), "hot": round(100.0 * sum(1 for v in now if v > HOT) / len(now), 1),
                    "fall": round(100.0 * sum(1 for v in now if v < 0) / len(now), 1),
                    "acc": round(100.0 * sum(acc) / len(acc), 1) if acc else None, "mid": round(now_s[len(now_s) // 2], 2)})
    return out


def breadth_test(rows, core):
    """When more than 60% of items were speeding up, was core inflation higher AHEAD months later more often than in any month?
    And under 40%, lower more often? Split at SPLIT."""
    cl = yoy_line(core)
    res = {}
    for name, lo, hi in (("early", "1900-01", SPLIT), ("late", SPLIT, "2100-01")):
        sel = []
        for r in rows:
            m = r["m"]
            if not (lo <= m < hi) or r["acc"] is None:
                continue
            a, b = cl.get(m), cl.get(add_months(m, AHEAD))
            if a is None or b is None:
                continue
            sel.append((r["acc"], b > a))
        up = [u for a, u in sel if a > 60]
        dn = [u for a, u in sel if a < 40]
        base = sum(1 for _a, u in sel if u) / len(sel) * 100 if sel else None
        res[name] = {"from": None, "n": len(sel), "base_up": round(base) if base is not None else None,
                     "n_wide": len(up), "up_after_wide": round(100.0 * sum(up) / len(up)) if up else None,
                     "n_narrow": len(dn), "down_after_narrow": round(100.0 * sum(1 for u in dn if not u) / len(dn)) if dn else None}
        if sel:
            ms = [r["m"] for r in rows if lo <= r["m"] < hi and r["acc"] is not None]
            res[name]["from"], res[name]["to"] = ms[0], ms[-1]
    e, l = res["early"], res["late"]

    def wide_ok(x):
        return x["n_wide"] >= 24 and x["up_after_wide"] is not None and x["base_up"] is not None and x["up_after_wide"] >= x["base_up"] + 8

    def narrow_ok(x):
        return x["n_narrow"] >= 24 and x["down_after_narrow"] is not None and x["base_up"] is not None and x["down_after_narrow"] >= (100 - x["base_up"]) + 8

    def say(ok, n):
        return "held up in both periods" if ok else ("too few months to judge" if n < 24 else "no edge")
    res["wide"] = say(wide_ok(e) and wide_ok(l), min(e["n_wide"], l["n_wide"]))
    res["narrow"] = say(narrow_ok(e) and narrow_ok(l), min(e["n_narrow"], l["n_narrow"]))
    res["verdict"] = "held up in both periods" if res["wide"] == res["narrow"] == "held up in both periods" else (
        "only the narrow side held up" if res["narrow"] == "held up in both periods" else (
            "only the wide side held up" if res["wide"] == "held up in both periods" else res["wide"]))
    res["rule"] = {"wide": 60, "narrow": 40, "ahead_months": AHEAD, "split": SPLIT}
    return res


def gauge_rows(fred):
    out = []
    for gid, name, kind in GAUGES:
        s = fred.get(gid) or {}
        if not s:
            continue
        last = max(s)
        if kind == "idx":
            now, a3, y1 = yoy(s, last), ann(s, last, 3), yoy(s, add_months(last, -12))
            line = yoy_line(s)
        elif kind == "ann":
            ks = sorted(s)
            def avg(n, end=None):
                kk = [k for k in ks if k <= (end or last)][-n:]
                return round(sum(s[k] for k in kk) / len(kk), 2) if len(kk) == n else None
            now, a3, y1 = avg(12), avg(3), avg(12, add_months(last, -12))
            line = {}
            for i in range(11, len(ks)):
                line[ks[i]] = round(sum(s[k] for k in ks[i - 11:i + 1]) / 12, 2)
        else:
            now, a3, y1 = s[last], None, s.get(add_months(last, -12))
            line = dict(s)
        out.append({"id": gid, "n": name, "kind": kind, "month": last, "yoy": None if now is None else round(now, 2), "m3": a3,
                    "yoy_1y_ago": None if y1 is None else round(y1, 2), "line": [[m, round(v, 2)] for m, v in sorted(line.items()) if m >= "1977-01"]})
    return out


def years(nsa, codes=("SA0", "SA0L1E", "SAH1", "SASL2RS")):
    out = []
    s0 = nsa.get("SA0") or {}
    for y in sorted({m[:4] for m in s0}):
        dec = y + "-12"
        row = {"y": int(y)}
        for c in codes:
            row[c] = yoy(nsa.get(c) or {}, dec)
        if row["SA0"] is not None:
            out.append(row)
    return out


MONTHS = ["January", "February", "March", "April", "May", "June", "July", "August", "September", "October", "November", "December"]


def month_name(m):
    return "%s %s" % (MONTHS[int(m[5:7]) - 1], m[:4]) if m and len(m) >= 7 else str(m)


def read_line(rows, br):
    by = {r["c"]: r for r in rows}
    h, c, sc, sh = by.get("SA0"), by.get("SA0L1E"), by.get("SASL2RS"), by.get("SAH1")
    if not h or not c:
        return ""
    s = "Consumer prices rose %.1f%% in the year to %s; core (less food and energy) %.1f%%." % (h["yoy"], month_name(h["month"]), c["yoy"])
    if c.get("m3") is not None:
        s += " Over the last 3 months core ran at %.1f%% a year." % c["m3"]
    if sh and sc:
        s += " Shelter %.1f%%, services less shelter %.1f%%." % (sh["yoy"], sc["yoy"])
    if br:
        b = br[-1]
        s += " %d of %d items rose faster than %d%% a year; %d%% are speeding up." % (round(b["hot"] * b["n"] / 100), b["n"], HOT, round(b["acc"] or 0))
    return s


def build(nsa, sa, fred, today):
    rows = [r for r in (item_row(c, n, s, lv, lf, nsa, sa) for c, n, s, lv, lf in ITEMS) if r]
    order = {s: i for i, s in enumerate(SECTIONS)}
    pos = {c: i for i, (c, *_r) in enumerate(ITEMS)}
    rows.sort(key=lambda r: (order[r["sec"]], pos[r["c"]]))
    br = breadth(nsa)
    lines = {r["c"]: [[m, v] for m, v in yoy_line(nsa[r["c"]]).items()] for r in rows}
    m3 = {}
    for c in ("SA0", "SA0L1E", "SASL2RS", "SAH1", "SACL1E", "SASLE"):
        a = sa.get(c) or {}
        m3[c] = [[m, v] for m, v in ((m, ann(a, m, 3)) for m in sorted(a)) if v is not None]
    leaves = sorted([r for r in rows if r["leaf"] and r["yoy"] is not None], key=lambda r: -r["yoy"])
    return {"today": today.isoformat(), "newest": max((r["month"] for r in rows), default=None), "rows": rows,
            "hottest": leaves[:12], "coolest": leaves[::-1][:12], "lines": lines, "m3": m3, "breadth": br,
            "test": breadth_test(br, nsa.get("SA0L1E") or {}), "gauges": gauge_rows(fred), "years": years(nsa),
            "read": read_line(rows, br), "counts": {"items": len(rows), "leaves": sum(1 for r in rows if r["leaf"])},
            "rules": {"hot": HOT, "split": SPLIT, "ahead": AHEAD, "long_from": LONG_FROM}}
