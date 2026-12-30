"""Pure building blocks of the GDP breakdown: what added to and took from US growth each quarter (BEA contributions to the percent change in
real GDP), core growth, GDP against GDI, the nowcast and every year since 1930. No network here."""
from __future__ import annotations

SPLIT = "1996-Q1"     # test looked at on 1948-1995, judged on 1996 onward
LONG_FROM = "1996-Q1"

# code -> (name, level); level 0 rows make the stack (fixed investment and inventories are drawn apart so the stack adds up to GDP)
PARTS = [
    ("DPCERY2Q224SBEA", "Consumer spending", 0),
    ("DGDSRY2Q224SBEA", "Goods", 1),
    ("DDURRY2Q224SBEA", "Durable goods", 2),
    ("DNDGRY2Q224SBEA", "Nondurable goods", 2),
    ("DSERRY2Q224SBEA", "Services", 1),
    ("A007RY2Q224SBEA", "Fixed investment", 0),
    ("A008RY2Q224SBEA", "Business investment", 1),
    ("A009RY2Q224SBEA", "Structures", 2),
    ("Y033RY2Q224SBEA", "Equipment", 2),
    ("Y001RY2Q224SBEA", "Intellectual property (software, research)", 2),
    ("A011RY2Q224SBEA", "Housing", 1),
    ("A014RY2Q224SBEA", "Inventories", 0),
    ("A019RY2Q224SBEA", "Net exports", 0),
    ("A020RY2Q224SBEA", "Exports", 1),
    ("A021RY2Q224SBEA", "Imports", 1),
    ("A822RY2Q224SBEA", "Government", 0),
    ("A823RY2Q224SBEA", "Federal", 1),
    ("A824RY2Q224SBEA", "Defense", 2),
    ("A825RY2Q224SBEA", "Nondefense", 2),
    ("A829RY2Q224SBEA", "State and local", 1),
]
GROWTH = [
    ("A191RL1Q225SBEA", "Real GDP"),
    ("PB0000031Q225SBEA", "Core: final sales to private domestic buyers"),
    ("A261RL1Q225SBEA", "Real gross domestic income (GDI)"),
    ("A190RL1Q225SBEA", "Final sales of domestic product"),
    ("A712RL1Q225SBEA", "Domestic purchases"),
]
YOY = "A191RO1Q156NBEA"
ANNUAL = "A191RL1A225NBEA"
NOW = "GDPNOW"


def q_of(date):
    """'2026-07-01' -> '2026-Q3'"""
    return "%s-Q%d" % (date[:4], (int(date[5:7]) - 1) // 3 + 1)


def q_add(q, n):
    y, k = int(q[:4]), int(q[6]) - 1 + n
    return "%04d-Q%d" % (y + k // 4, k % 4 + 1)


def quarterly(obs):
    out = {}
    for d, v in obs.items():
        try:
            out[q_of(d)] = float(v)
        except (TypeError, ValueError):
            continue
    return dict(sorted(out.items()))


def avg(xs):
    xs = [x for x in xs if x is not None]
    return round(sum(xs) / len(xs), 2) if xs else None


def part_row(code, name, level, s, gdp):
    if not s:
        return None
    last = max(s)
    ks = sorted(s)
    long = [s[k] for k in ks if k >= LONG_FROM]
    g = gdp.get(last)
    return {"c": code, "n": name, "lv": level, "q": last, "v": round(s[last], 2), "prev": s.get(q_add(last, -1)),
            "avg4": avg([s.get(q_add(last, -i)) for i in range(4)]), "avg4_y": avg([s.get(q_add(last, -4 - i)) for i in range(4)]),
            "long": avg(long), "share": round(100.0 * s[last] / g) if g and abs(g) >= 0.5 else None,
            "neg_q": sum(1 for k in ks[-8:] if s[k] < 0)}


def corr(a, b):
    n = len(a)
    if n < 8:
        return None
    ma, mb = sum(a) / n, sum(b) / n
    va = sum((x - ma) ** 2 for x in a)
    vb = sum((y - mb) ** 2 for y in b)
    if not va or not vb:
        return None
    return round(sum((x - ma) * (y - mb) for x, y in zip(a, b)) / (va * vb) ** 0.5, 3)


def core_test(gdp, core):
    """Did this quarter's core growth say more about next quarter's GDP growth than this quarter's GDP growth did? Correlations, split at SPLIT."""
    out = {}
    for name, lo, hi in (("early", "1948-Q1", SPLIT), ("late", SPLIT, "2100-Q1")):
        rows = [(gdp[q], core[q], gdp[q_add(q, 1)]) for q in sorted(gdp) if lo <= q < hi and q in core and q_add(q, 1) in gdp]
        out[name] = {"from": ([q for q in sorted(gdp) if lo <= q < hi] or [None])[0], "n": len(rows),
                     "gdp_then_gdp": corr([r[0] for r in rows], [r[2] for r in rows]), "core_then_gdp": corr([r[1] for r in rows], [r[2] for r in rows])}
    e, l = out["early"], out["late"]
    def better(x):
        return (x["core_then_gdp"] is not None and x["gdp_then_gdp"] is not None and x["core_then_gdp"] >= 0.15
                and x["core_then_gdp"] >= x["gdp_then_gdp"] + 0.05)
    out["verdict"] = "held up in both periods" if better(e) and better(l) else "no edge"
    return out


def read_line(gdp, core, gdi, yoy, now, rows):
    if not gdp:
        return ""
    q = max(gdp)
    s = "Real GDP %s at a %.1f%% annual rate in %s" % ("grew" if gdp[q] >= 0 else "shrank", abs(gdp[q]), q.replace("-", " "))
    s += (" (%.1f%% on a year)." % yoy[q]) if yoy.get(q) is not None else "."
    if core.get(q) is not None:
        s += " Core demand (final sales to private domestic buyers) %.1f%%." % core[q]
    top = [r for r in rows if r["lv"] == 0 and r["q"] == q]
    if top:
        hi = max(top, key=lambda r: r["v"])
        lo = min(top, key=lambda r: r["v"])
        s += " Most added: %s (%+.2f points); most taken away: %s (%+.2f)." % (hi["n"].lower(), hi["v"], lo["n"].lower(), lo["v"])
    if now:
        nq = max(now)
        if nq > q:
            s += " The Atlanta Fed's nowcast for %s: %.1f%%." % (nq.replace("-", " "), now[nq])
    return s


def build(series, today):
    gdp = quarterly(series.get("A191RL1Q225SBEA") or {})
    core = quarterly(series.get("PB0000031Q225SBEA") or {})
    gdi = quarterly(series.get("A261RL1Q225SBEA") or {})
    yoy = quarterly(series.get(YOY) or {})
    now = quarterly(series.get(NOW) or {})
    parts = {c: quarterly(series.get(c) or {}) for c, _n, _l in PARTS}
    rows = [r for r in (part_row(c, n, l, parts[c], gdp) for c, n, l in PARTS) if r]
    stack = {c: [[q, round(v, 2)] for q, v in parts[c].items()] for c, _n, lv in PARTS if lv == 0}
    growth = []
    for c, n in GROWTH:
        s = quarterly(series.get(c) or {})
        if not s:
            continue
        last = max(s)
        growth.append({"c": c, "n": n, "q": last, "v": s[last], "prev": s.get(q_add(last, -1)), "avg4": avg([s.get(q_add(last, -i)) for i in range(4)]),
                       "long": avg([v for k, v in s.items() if k >= LONG_FROM]), "line": [[k, v] for k, v in s.items()]})
    ann = series.get(ANNUAL) or {}
    years = [[int(d[:4]), round(float(v), 2)] for d, v in sorted(ann.items())]
    gap = [[q, round(gdp[q] - gdi[q], 2)] for q in gdp if q in gdi]
    last = max(gdp) if gdp else None
    return {"today": today.isoformat(), "newest": last, "gdp": {"q": last, "v": gdp.get(last), "yoy": yoy.get(last), "prev": gdp.get(q_add(last, -1)) if last else None,
            "long": avg([v for k, v in gdp.items() if k >= LONG_FROM]), "neg_last8": sum(1 for k in sorted(gdp)[-8:] if gdp[k] < 0)},
            "rows": rows, "stack": stack, "growth": growth, "yoy": [[q, v] for q, v in yoy.items()], "years": years, "gap": gap,
            "now": [[q, round(v, 2)] for q, v in now.items()], "test": core_test(gdp, core),
            "read": read_line(gdp, core, gdi, yoy, now, rows), "rules": {"split": SPLIT, "long_from": LONG_FROM}}
