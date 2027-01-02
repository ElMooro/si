"""Trend turns core: the same month-by-month year change and turn rule the long view draws (jh-long-history.js).

Kept free of AWS so the tests and the research script can run it on recorded data.

A turn is a month where the change from a year earlier crosses zero and stays on the new side for the next three
months. A crossing less than three months old is "waiting": it has crossed but has not had three months to hold.
"""
from __future__ import annotations

import math

MONTHS = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"]
HOLD = 3


def is_num(v):
    return isinstance(v, (int, float)) and not isinstance(v, bool) and math.isfinite(v)


def add_months(m, k):
    y, mo = int(m[:4]), int(m[5:7]) - 1 + k
    y += mo // 12
    mo %= 12
    return "%04d-%02d" % (y, mo + 1)


def months_between(a, b):
    """Whole months from a to b (b later is positive)."""
    return (int(b[:4]) - int(a[:4])) * 12 + int(b[5:7]) - int(a[5:7])


def label(m):
    return "%s %s" % (MONTHS[int(m[5:7]) - 1], m[:4])


def monthly(pairs, last=False):
    """Average observations into months, or keep the last one (month-end close for prices)."""
    s, n, end = {}, {}, {}
    for p in pairs or []:
        if not p or len(p) < 2:
            continue
        m = str(p[0])[:7]
        v = p[1]
        if isinstance(v, str):
            try:
                v = float(v)
            except ValueError:
                continue
        if len(m) != 7 or m[4] != "-" or not is_num(v):
            continue
        s[m] = s.get(m, 0.0) + v
        n[m] = n.get(m, 0) + 1
        end[m] = v
    return [[m, end[m] if last else s[m] / n[m]] for m in sorted(s)]


def fill_gaps(rows):
    """Carry quarterly and yearly values across the months between releases."""
    if len(rows) < 2:
        return [list(r) for r in rows]
    out, j, m = [], 0, rows[0][0]
    while m <= rows[-1][0]:
        while j + 1 < len(rows) and rows[j + 1][0] <= m:
            j += 1
        out.append([m, rows[j][1]])
        m = add_months(m, 1)
    return out


def year_change(rows, how):
    at = {r[0]: r[1] for r in rows}
    out = []
    for m, v in rows:
        prev, yc = at.get(add_months(m, -12)), None
        if is_num(prev) and is_num(v):
            if how == "pct":
                yc = (v / prev - 1) * 100 if prev > 0 and v >= 0 else None
            else:
                yc = v - prev
        out.append([m, yc])
    return out


def _sign(v):
    return 1 if v > 0 else -1 if v < 0 else 0


def turns(yc):
    """Zero crossings of the year change that held for the next three months (or have not yet been undone)."""
    marks, prev = [], 0
    for i, (m, v) in enumerate(yc):
        s = _sign(v) if is_num(v) else 0
        if not s:
            continue
        if not prev:
            prev = s
            continue
        if s == prev:
            continue
        after = [yc[k][1] for k in range(i + 1, min(i + 1 + HOLD, len(yc))) if is_num(yc[k][1])]
        if any(_sign(x) == -s for x in after):
            continue
        marks.append({"m": m, "dir": "up" if s > 0 else "down", "i": i, "held": len(after) >= HOLD})
        prev = s
    return marks


def reading(rows, yc, marks):
    out = {"level": rows[-1][1] if rows else None, "level_month": rows[-1][0] if rows else None}
    last = next((i for i in range(len(yc) - 1, -1, -1) if is_num(yc[i][1])), -1)
    if last < 0:
        return out
    out["month"], out["yc"] = yc[last][0], yc[last][1]
    back = last - 3
    if back >= 0 and is_num(yc[back][1]):
        move = out["yc"] - yc[back][1]
        d = "rising" if move > 0 else "falling" if move < 0 else "flat"
        out["move3"], out["dir"] = move, d
        run, i = 0, last
        while i - 3 >= 0 and is_num(yc[i][1]) and is_num(yc[i - 3][1]):
            dd = yc[i][1] - yc[i - 3][1]
            if ("rising" if dd > 0 else "falling" if dd < 0 else "flat") != d:
                break
            run += 1
            i -= 1
        out["run"] = run
    if marks:
        out["cross"], out["cross_dir"], out["cross_held"] = marks[-1]["m"], marks[-1]["dir"], marks[-1]["held"]
    return out


def prepare(spec, raw_rows):
    rows = fill_gaps(raw_rows)
    yc = year_change(rows, spec.get("how"))
    marks = turns(yc)
    return {"rows": rows, "yc": yc, "marks": marks, "read": reading(rows, yc, marks),
            "first": raw_rows[0][0] if raw_rows else None}


def good_sign(spec):
    """+1 when a rise is good news, -1 when a rise is bad news, 0 when a rise is neither (yields, currencies, oil)."""
    b = spec.get("bad") or ""
    return 0 if b == "none" else -1 if b == "up" else 1


def tone(spec, up):
    g = good_sign(spec)
    if g == 0:
        return "up" if up else "down"
    return "good" if (up if g > 0 else not up) else "bad"


def breadth(prepared, specs, start="1996-01", stale_after=None):
    """Month by month since start: of the measures where a rise is good or bad, the share whose year change points
    the good way, and the share whose year change improved over the last three months.

    prepared: {key: prepare(...)}, specs: {key: spec}. stale_after: {key: last month} to stop a measure that has
    stopped publishing from counting past its last month (it simply has no value after it).
    """
    per = {}
    for k, p in prepared.items():
        g = good_sign(specs[k])
        if not g:
            continue
        yc = {m: v for m, v in p["yc"] if is_num(v)}
        per[k] = (g, yc)
    if not per:
        return []
    last = max(max(yc) for _, yc in per.values() if yc)
    out, m = [], start
    while m <= last:
        above = n_above = better = n_better = 0
        for g, yc in per.values():
            v = yc.get(m)
            if v is None:
                continue
            if v != 0:
                n_above += 1
                above += 1 if (v > 0) == (g > 0) else 0
            v3 = yc.get(add_months(m, -3))
            if v3 is not None and v != v3:
                n_better += 1
                better += 1 if ((v - v3) > 0) == (g > 0) else 0
        out.append({"m": m, "above": round(100.0 * above / n_above, 1) if n_above >= 10 else None, "n_above": n_above,
                    "better": round(100.0 * better / n_better, 1) if n_better >= 10 else None, "n_better": n_better})
        m = add_months(m, 1)
    return out


def corr(xs, ys):
    pts = [(x, y) for x, y in zip(xs, ys) if is_num(x) and is_num(y)]
    if len(pts) < 24:
        return None
    n = len(pts)
    mx = sum(p[0] for p in pts) / n
    my = sum(p[1] for p in pts) / n
    sx = math.sqrt(sum((p[0] - mx) ** 2 for p in pts))
    sy = math.sqrt(sum((p[1] - my) ** 2 for p in pts))
    if not sx or not sy:
        return None
    return sum((p[0] - mx) * (p[1] - my) for p in pts) / (sx * sy)
