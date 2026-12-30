"""Pure building blocks of the tariff tracker: Census imports and calculated duty by country and by product, Treasury daily customs
deposits and BEA customs duties and goods imports -> the US effective tariff rate overall, by country and by product, month by month.
No network here."""
from __future__ import annotations

from collections import defaultdict
from datetime import date, timedelta

TOTAL = "-"
SPLIT = "2018-01"


def madd(m, n):
    y, mo = int(m[:4]), int(m[5:7])
    k = y * 12 + mo - 1 + n
    return "%04d-%02d" % (k // 12, k % 12 + 1)


def is_group(code, name):
    """Census country codes 0001-0029 are trade groups (EU, USMCA, OECD ...); x000 codes and names like 'NORTH AMERICA' are regions"""
    c = (code or "").strip()
    if c == TOTAL:
        return False
    if c.startswith("00") or "X" in c.upper() or (c.isdigit() and int(c) % 1000 == 0):
        return True
    n = (name or "").upper()
    return n in ("NORTH AMERICA", "CENTRAL AMERICA", "SOUTH AMERICA", "EUROPE", "ASIA", "AFRICA", "AUSTRALIA AND OCEANIA", "MIDDLE EAST", "CARIBBEAN") or n.startswith("TOTAL")


def table_rows(resp):
    """Census API JSON ([[header], [row] ...]) -> list of dicts"""
    if not resp or len(resp) < 2:
        return []
    h = resp[0]
    return [dict(zip(h, r)) for r in resp[1:]]


def num(v):
    try:
        x = float(v)
        return x if x == x else None
    except (TypeError, ValueError):
        return None


def collect(rows, key, name_key):
    """{key: {"n": name, "m": {month: [imports $, duty $]}}}"""
    out = {}
    for r in rows:
        k = r.get(key)
        v, d, m = num(r.get("GEN_VAL_MO")), num(r.get("CAL_DUT_MO")), (r.get("time") or "")[:7]
        if k is None or v is None or d is None or len(m) != 7:
            continue
        e = out.setdefault(k, {"n": (r.get(name_key) or k).strip(), "m": {}})
        e["m"][m] = [v, d]
    return out


def rate(v, d):
    return round(100.0 * d / v, 2) if v and v > 0 else None


def window(ms, end, k):
    v = d = 0.0
    n = 0
    for i in range(k):
        x = ms.get(madd(end, -i))
        if x:
            v += x[0]
            d += x[1]
            n += 1
    return (v, d) if n == k else (None, None)


def summary(entries, newest, total_imports_12m):
    rows = []
    for k, e in entries.items():
        ms = e["m"]
        if newest not in ms:
            continue
        v1, d1 = ms[newest]
        v12, d12 = window(ms, newest, 12)
        vy, dy = window(ms, madd(newest, -12), 12)
        v3, d3 = window(ms, newest, 3)
        v3y, d3y = window(ms, madd(newest, -12), 3)
        r3, r3y = rate(v3, d3), rate(v3y, d3y)
        first = min(ms)
        v17, d17 = window(ms, "2017-12", 12) if first <= "2017-01" else (None, None)
        rows.append({"k": k, "n": e["n"], "month": newest, "rate": rate(v1, d1), "rate3": r3, "rate12": rate(v12, d12), "rate3_y": r3y,
                     "chg": round(r3 - r3y, 2) if r3 is not None and r3y is not None else None, "rate2017": rate(v17, d17),
                     "imports12": round(v12 / 1e9, 1) if v12 else None, "duty12": round(d12 / 1e9, 2) if d12 is not None and v12 else None,
                     "imports_chg": round((v12 / vy - 1) * 100, 1) if v12 and vy else None,
                     "share": round(100.0 * v12 / total_imports_12m, 2) if v12 and total_imports_12m else None})
    return rows


def series(ms, k=3):
    """monthly effective rate (k-month window) as [first month, [values]]"""
    if not ms:
        return None
    ks = sorted(ms)
    m, out = ks[0], []
    while m <= ks[-1]:
        v, d = window(ms, m, k)
        out.append(rate(v, d))
        m = madd(m, 1)
    return [ks[0], out]


def long_rate(customs_q, imports_q):
    """BEA quarterly customs duties and goods imports (both at annual rates) -> [[quarter date, %]] since 1947"""
    out = []
    for d in sorted(customs_q):
        if d in imports_q and imports_q[d]:
            out.append([d, round(100.0 * customs_q[d] / imports_q[d], 2)])
    return out


def dts_pace(daily, today):
    """Treasury daily customs deposits ($ millions) -> this month so far against the same days a year earlier, last 30 days, months"""
    if not daily:
        return None
    last = max(daily)
    lt = date.fromisoformat(last)
    m0 = last[:8] + "01"
    ly0 = (lt.replace(year=lt.year - 1)).isoformat()[:8] + "01"
    lyl = lt.replace(year=lt.year - 1).isoformat()
    mtd = sum(v for d, v in daily.items() if m0 <= d <= last)
    mtd_y = sum(v for d, v in daily.items() if ly0 <= d <= lyl)
    c30 = (lt - timedelta(days=30)).isoformat()
    s30 = sum(v for d, v in daily.items() if c30 < d <= last)
    s30y = sum(v for d, v in daily.items() if (lt - timedelta(days=395)).isoformat() < d <= (lt - timedelta(days=365)).isoformat())
    months = defaultdict(float)
    for d, v in daily.items():
        months[d[:7]] += v
    return {"last": last, "mtd": round(mtd / 1000, 2), "mtd_y": round(mtd_y / 1000, 2), "d30": round(s30 / 1000, 2), "d30_y": round(s30y / 1000, 2),
            "months": [[m, round(v / 1000, 2)] for m, v in sorted(months.items())]}


def read_line(total, dts):
    s = ""
    if total and total.get("rate3") is not None:
        s += "The US collected %.1f%% of the value of goods it imported in duties over the 3 months to %s" % (total["rate3"], total["month"])
        if total.get("rate3_y") is not None:
            s += ", against %.1f%% a year earlier" % total["rate3_y"]
        if total.get("rate2017") is not None:
            s += " and %.1f%% in 2017" % total["rate2017"]
        s += "."
    if dts and dts.get("d30_y"):
        s += " Customs deposits in the last 30 days: $%.1fB, against $%.1fB a year earlier (Treasury, to %s)." % (dts["d30"], dts["d30_y"], dts["last"])
    return s.strip()


def build(country_rows, product_rows, customs_q, imports_q, dts_daily, today):
    cs = collect(country_rows, "CTY_CODE", "CTY_NAME")
    ps = collect(product_rows, "I_COMMODITY", "I_COMMODITY_SDESC")
    tot = cs.get(TOTAL)
    if not tot:
        # the total is the sum of every country when the API gives no total row
        agg = defaultdict(lambda: [0.0, 0.0])
        for k, e in cs.items():
            if not is_group(k, e["n"]):
                for m, (v, d) in e["m"].items():
                    agg[m][0] += v
                    agg[m][1] += d
        tot = {"n": "All countries", "m": dict(agg)}
        cs[TOTAL] = tot
    tot["n"] = "All countries"
    newest = max(tot["m"])
    t12, _ = window(tot["m"], newest, 12)
    rows = summary({k: e for k, e in cs.items() if not is_group(k, e["n"])}, newest, t12)
    groups = summary({k: e for k, e in cs.items() if is_group(k, e["n"])}, newest, t12)
    products = summary(ps, max((m for e in ps.values() for m in e["m"]), default=newest), t12)
    total = next(r for r in rows if r["k"] == TOTAL)
    rest = sorted([r for r in rows if r["k"] != TOTAL], key=lambda r: -(r["imports12"] or 0))
    rows = [total] + rest
    groups.sort(key=lambda r: -(r["imports12"] or 0))
    products.sort(key=lambda r: -(r["imports12"] or 0))
    top = [r["k"] for r in rows[:41]]
    hist = {k: series(cs[k]["m"]) for k in top}
    phist = {r["k"]: series(ps[r["k"]]["m"]) for r in products[:25]}
    dts = dts_pace(dts_daily, today)
    return {"today": today.isoformat(), "newest": newest, "rows": rows, "groups": groups, "products": products, "hist": hist, "phist": phist,
            "long": long_rate(customs_q, imports_q), "dts": dts, "read": read_line(total, dts),
            "movers": {"up": sorted([r for r in rest if r.get("chg") is not None and (r["imports12"] or 0) >= 5], key=lambda r: -r["chg"])[:10],
                       "down": sorted([r for r in rest if r.get("chg") is not None and (r["imports12"] or 0) >= 5], key=lambda r: r["chg"])[:10]},
            "counts": {"countries": len(rows) - 1, "products": len(products), "groups": len(groups)}}
