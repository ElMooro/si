"""ic_model - strong vs weak industries: measures, scores, stages and the test against past booms and busts.

Every measure is computed from the industry's own public series, month by month. Each measure is turned into a
z-score against that industry's own past only (expanding window, at least MIN_HIST months, no look-ahead), so a
reading of +2 means "unusually strong for this industry". Measures roll up into groups (orders, inventories,
capacity, output, jobs, prices, trade) and the groups into one cycle score. The test scores every past month the
same way and checks the score against what each industry's output did over the following year, relative to all
manufacturing.
"""
import math

VERSION = "1.0.0"
MIN_HIST = 48          # months of an industry's own history before a measure counts
CLIP = 3.0             # z-scores are capped at +/-3 so one wild month cannot dominate
HORIZON = 12           # months ahead the test looks
SKIP = 1               # months skipped before the horizon starts (publication lag)


# ---------------------------------------------------------------- month helpers
def mi(m):
    return int(m[:4]) * 12 + int(m[5:7]) - 1


def ms(i):
    return "%04d-%02d" % (i // 12, i % 12 + 1)


def to_map(pts):
    """[(YYYY-MM, v), ...] -> {month index: v}"""
    out = {}
    for m, v in pts or []:
        if v is None:
            continue
        try:
            out[mi(m)] = float(v)
        except (TypeError, ValueError):
            pass
    return out


def avg(s, i, n):
    vals = [s.get(j) for j in range(i - n + 1, i + 1)]
    if any(v is None for v in vals):
        return None
    return sum(vals) / n


def summ(s, i, n):
    a = avg(s, i, n)
    return None if a is None else a * n


def lg(a, b):
    if a is None or b is None or a <= 0 or b <= 0:
        return None
    return math.log(a / b)


def add_maps(maps):
    """Month by month sum of several series; a month counts only when every series has it."""
    maps = [m for m in maps if m]
    if not maps:
        return {}
    keys = set(maps[0])
    for m in maps[1:]:
        keys &= set(m)
    return {k: sum(m[k] for m in maps) for k in keys}


# ---------------------------------------------------------------- measures
# name: (group, sign, label). sign -1 means a higher reading is weaker.
MEASURES = {
    "orders_3m": ("orders", 1, "New orders, last 3 months vs the 3 before (annual rate)"),
    "orders_yoy": ("orders", 1, "New orders vs a year ago"),
    "backlog_6m": ("orders", 1, "Order backlog (unfilled orders), 6-month change"),
    "book_to_bill": ("orders", 1, "New orders / shipments vs its 12-month average"),
    "inv_to_ship": ("inventories", -1, "Inventories / shipments, 6-month change (rising is weaker)"),
    "orders_vs_inv": ("inventories", 1, "New orders growth minus inventory growth, year on year"),
    "cu_6m": ("capacity", 1, "Capacity use, 6-month change (points)"),
    "cu_gap": ("capacity", 1, "Capacity use vs its 10-year average (points)"),
    "ip_3m": ("output", 1, "Output, last 3 months vs the 3 before (annual rate)"),
    "ip_yoy": ("output", 1, "Output vs a year ago"),
    "jobs_3m": ("jobs", 1, "Payrolls, last 3 months vs the 3 before (annual rate)"),
    "hours_6m": ("jobs", 1, "Weekly hours, 6-month change (hours are cut before people)"),
    "layoffs": ("jobs", -1, "Layoff rate vs a year ago (sector, BLS JOLTS)"),
    "openings": ("jobs", 1, "Job openings rate vs a year ago (sector, BLS JOLTS)"),
    "ppi_accel": ("prices", 1, "Producer price inflation now vs 6 months ago (pricing power)"),
    "exports_yoy": ("trade", 1, "Exports, last 3 months vs a year ago"),
    "imports_yoy": ("trade", -1, "Imports competing with the industry, last 3 months vs a year ago"),
    "activity_yoy": ("output", 1, "Activity (spending, tonnage or sales) vs a year ago"),
}
GROUP_LABELS = {"orders": "Orders and backlog", "inventories": "Inventories", "capacity": "Capacity use",
                "output": "Output", "jobs": "Jobs, hours and layoffs", "prices": "Pricing power",
                "trade": "Trade"}
# Group weights. Chosen before looking at the out-of-sample years; see the test in backtest().
GROUP_WEIGHTS = {"orders": 0.24, "inventories": 0.12, "capacity": 0.14, "output": 0.12, "jobs": 0.18,
                 "prices": 0.10, "trade": 0.10}


def measures(s):
    """s: dict of month-index maps for one industry with keys among
    no, uo, vs, ti (Census M3), ip, cu (G.17), emp, hrs (CES), ppi, exp, imp, ld, jo (JOLTS rates), act.
    Returns {measure: {month index: value}}."""
    out = {k: {} for k in MEASURES}
    no = s.get("no") or {}
    vs = s.get("vs") or {}
    orders = no if no else {}
    idx = set()
    for v in s.values():
        idx |= set(v)
    if not idx:
        return out
    lo, hi = min(idx), max(idx)
    for i in range(lo, hi + 1):
        if orders:
            a, b, y = avg(orders, i, 3), avg(orders, i - 3, 3), avg(orders, i - 12, 3)
            v = lg(a, b)
            if v is not None:
                out["orders_3m"][i] = v * 400
            v = lg(a, y)
            if v is not None:
                out["orders_yoy"][i] = v * 100
            if vs:
                n3, v3 = avg(orders, i, 3), avg(vs, i, 3)
                ratios = []
                for j in range(i - 11, i + 1):
                    nj, vj = orders.get(j), vs.get(j)
                    if nj is None or not vj:
                        ratios = None
                        break
                    ratios.append(nj / vj)
                if n3 is not None and v3 and ratios:
                    out["book_to_bill"][i] = (n3 / v3 - sum(ratios) / 12) * 100
        uo = s.get("uo") or {}
        if uo:
            v = lg(avg(uo, i, 1), avg(uo, i - 6, 1))
            if v is not None:
                out["backlog_6m"][i] = v * 200
        ti = s.get("ti") or {}
        if ti and vs:
            r0 = (avg(ti, i, 3) or 0) / (avg(vs, i, 3) or float("nan")) if avg(ti, i, 3) and avg(vs, i, 3) else None
            r6 = (avg(ti, i - 6, 3) / avg(vs, i - 6, 3)) if avg(ti, i - 6, 3) and avg(vs, i - 6, 3) else None
            if r0 and r6:
                out["inv_to_ship"][i] = (r0 / r6 - 1) * 100
            base = orders or vs
            g1 = lg(avg(base, i, 3), avg(base, i - 12, 3))
            g2 = lg(avg(ti, i, 1), avg(ti, i - 12, 1))
            if g1 is not None and g2 is not None:
                out["orders_vs_inv"][i] = (g1 - g2) * 100
        cu = s.get("cu") or {}
        if cu:
            c0, c6 = avg(cu, i, 3), avg(cu, i - 6, 3)
            if c0 is not None and c6 is not None:
                out["cu_6m"][i] = c0 - c6
            hist = [cu[j] for j in range(i - 119, i + 1) if j in cu]
            if c0 is not None and len(hist) >= 60:
                out["cu_gap"][i] = c0 - sum(hist) / len(hist)
        ip = s.get("ip") or {}
        if ip:
            v = lg(avg(ip, i, 3), avg(ip, i - 3, 3))
            if v is not None:
                out["ip_3m"][i] = v * 400
            v = lg(avg(ip, i, 3), avg(ip, i - 12, 3))
            if v is not None:
                out["ip_yoy"][i] = v * 100
        emp = s.get("emp") or {}
        if emp:
            v = lg(avg(emp, i, 3), avg(emp, i - 3, 3))
            if v is not None:
                out["jobs_3m"][i] = v * 400
        hrs = s.get("hrs") or {}
        if hrs:
            h0, h6 = avg(hrs, i, 3), avg(hrs, i - 6, 3)
            if h0 is not None and h6 is not None:
                out["hours_6m"][i] = h0 - h6
        for key, src in (("layoffs", "ld"), ("openings", "jo")):
            m = s.get(src) or {}
            if m:
                a, b = avg(m, i, 3), avg(m, i - 12, 3)
                if a is not None and b is not None:
                    out[key][i] = a - b
        ppi = s.get("ppi") or {}
        if ppi:
            y0 = lg(avg(ppi, i, 1), avg(ppi, i - 12, 1))
            y6 = lg(avg(ppi, i - 6, 1), avg(ppi, i - 18, 1))
            if y0 is not None and y6 is not None:
                out["ppi_accel"][i] = (y0 - y6) * 100
        for key, src in (("exports_yoy", "exp"), ("imports_yoy", "imp")):
            m = s.get(src) or {}
            if m:
                v = lg(summ(m, i, 3), summ(m, i - 12, 3))
                if v is not None:
                    out[key][i] = v * 100
        act = s.get("act") or {}
        if act:
            v = lg(avg(act, i, 3), avg(act, i - 12, 3))
            if v is not None:
                out["activity_yoy"][i] = v * 100
    return out


def zscores(series, min_hist=MIN_HIST, clip=CLIP):
    """Each month's reading against the industry's own readings up to and including that month."""
    out = {}
    n = 0
    mean = 0.0
    m2 = 0.0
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


def score_industry(meas, weights=None, min_weight=0.35):
    """-> (composite z by month, group z by month, measure z by month)"""
    weights = weights or GROUP_WEIGHTS
    mz = {k: zscores(v) for k, v in meas.items() if v}
    groups = {}
    for k, z in mz.items():
        g, sign, _ = MEASURES[k]
        for i, v in z.items():
            groups.setdefault(g, {}).setdefault(i, []).append(sign * v)
    gz = {g: {i: sum(v) / len(v) for i, v in d.items()} for g, d in groups.items()}
    comp = {}
    months = set()
    for d in gz.values():
        months |= set(d)
    for i in months:
        num = den = 0.0
        for g, d in gz.items():
            if i in d and weights.get(g):
                num += weights[g] * d[i]
                den += weights[g]
        if den >= min_weight:      # by default at least about a third of the weight must be present
            comp[i] = num / den
    return comp, gz, mz


def to_score(z):
    """composite z -> 0..100 (50 = normal for this industry; 85+ is about two standard deviations strong)."""
    return max(0.0, min(100.0, 50.0 + 50.0 * math.tanh(z / 1.6)))


def stage(score_now, score_3m):
    if score_now is None:
        return None
    rising = score_3m is not None and score_now - score_3m >= 3
    falling = score_3m is not None and score_now - score_3m <= -3
    if score_now >= 60:
        return "Peaking" if falling else "Booming"
    if score_now <= 40:
        return "Bottoming" if rising else "Busting"
    if rising:
        return "Turning up"
    if falling:
        return "Turning down"
    return "Steady"


# ---------------------------------------------------------------- the test
def _spearman(xs, ys):
    n = len(xs)
    if n < 5:
        return None

    def ranks(v):
        order = sorted(range(n), key=lambda k: v[k])
        r = [0.0] * n
        k = 0
        while k < n:
            j = k
            while j + 1 < n and v[order[j + 1]] == v[order[k]]:
                j += 1
            for t in range(k, j + 1):
                r[order[t]] = (k + j) / 2.0
            k = j + 1
        return r

    rx, ry = ranks(xs), ranks(ys)
    mx, my = sum(rx) / n, sum(ry) / n
    sxy = sum((a - mx) * (b - my) for a, b in zip(rx, ry))
    sxx = sum((a - mx) ** 2 for a in rx)
    syy = sum((b - my) ** 2 for b in ry)
    if not sxx or not syy:
        return None
    return sxy / math.sqrt(sxx * syy)


def forward(ip, bench_ip, i, horizon=HORIZON, skip=SKIP):
    a = lg(ip.get(i + skip + horizon), ip.get(i + skip))
    b = lg(bench_ip.get(i + skip + horizon), bench_ip.get(i + skip))
    if a is None or b is None:
        return None, None
    return a * 100, (a - b) * 100


def backtest(comps, ips, bench_ip, first=None, last=None, horizon=HORIZON):
    """comps: {industry: {month: composite z}}, ips: {industry: {month: output index}}.
    Each month: rank industries by score, compare with their output growth over the next year relative to all
    manufacturing. Returns a summary dict with per-month rows for the record."""
    months = set()
    for c in comps.values():
        months |= set(c)
    months = sorted(m for m in months if (first is None or m >= first) and (last is None or m <= last))
    rows = []
    for i in months:
        xs, ys, absy = [], [], []
        for k, c in comps.items():
            if i not in c or k not in ips:
                continue
            a, rel = forward(ips[k], bench_ip, i, horizon)
            if rel is None:
                continue
            xs.append(c[i])
            ys.append(rel)
            absy.append(a)
        if len(xs) < 8:
            continue
        ic = _spearman(xs, ys)
        order = sorted(range(len(xs)), key=lambda k: xs[k])
        q = max(1, len(xs) // 5)
        bottom = [ys[k] for k in order[:q]]
        top = [ys[k] for k in order[-q:]]
        rows.append({"month": ms(i), "n": len(xs), "ic": ic, "top": sum(top) / q, "bottom": sum(bottom) / q})
    return summarize(rows)


def summarize(rows):
    rows = [r for r in rows if r["ic"] is not None]
    if not rows:
        return {"months": 0}
    ics = [r["ic"] for r in rows]
    spreads = [r["top"] - r["bottom"] for r in rows]
    n = len(rows)
    mean_ic = sum(ics) / n
    sd_ic = math.sqrt(sum((x - mean_ic) ** 2 for x in ics) / max(1, n - 1))
    # overlapping 12-month windows: divide the naive t-stat by sqrt(12) for an honest, rougher figure
    t_ic = mean_ic / (sd_ic / math.sqrt(n)) / math.sqrt(HORIZON) if sd_ic else None
    return {"months": n, "first": rows[0]["month"], "last": rows[-1]["month"],
            "mean_ic": round(mean_ic, 3), "ic_positive_share": round(sum(1 for x in ics if x > 0) / n, 3),
            "t_stat_overlap_adjusted": round(t_ic, 2) if t_ic is not None else None,
            "top_minus_bottom_pts": round(sum(spreads) / n, 2),
            "top_beats_bottom_share": round(sum(1 for x in spreads if x > 0) / n, 3),
            "top_fifth_vs_mfg_pts": round(sum(r["top"] for r in rows) / n, 2),
            "bottom_fifth_vs_mfg_pts": round(sum(r["bottom"] for r in rows) / n, 2)}


def measure_ics(all_meas, ips, bench_ip, first=None, last=None):
    """How well each single measure (with its sign) ranked industries over the next year, for the record."""
    out = {}
    for name in MEASURES:
        comps = {}
        for k, meas in all_meas.items():
            v = meas.get(name)
            if v:
                z = zscores(v)
                comps[k] = {i: MEASURES[name][1] * x for i, x in z.items()}
        res = backtest(comps, ips, bench_ip, first, last)
        if res.get("months"):
            out[name] = {"mean_ic": res["mean_ic"], "months": res["months"],
                         "top_minus_bottom_pts": res["top_minus_bottom_pts"]}
    return out


# ---------------------------------------------------------------- panel
def build_panel(C, fred, ces, jolts, m3, trade):
    """Assemble each industry's series from the fetched sources. C is ic_catalog.
    Returns ({key: series dict}, {key: notes list})."""
    def get(sid):
        if not sid:
            return {}
        return to_map(ces.get(sid) if sid.startswith("CES") else fred.get(sid))

    def m3cat(cats, dt):
        return add_maps([to_map(m3.get("%s:%s" % (c, dt))) for c in cats])

    panel, notes = {}, {}
    rows = [("mfg",) + r for r in C.MANUFACTURING]
    for row in rows:
        _, key, name, cat, ip, cu, emp, hrs, ppi, naics, jl, etf, durable = row
        n = []
        cats = C.M3_EXTRA.get(key) or ([cat] if cat else [])
        if not cats and key == "semiconductors":
            cats = ["34S"]
            n.append("orders and inventories are those of computers and electronics (Census has no semiconductor line)")
        s = {"no": m3cat(cats, "NO"), "uo": m3cat(cats, "UO"), "vs": m3cat(cats, "VS"), "ti": m3cat(cats, "TI"),
             "ip": get(ip), "cu": get(cu), "emp": get(emp), "hrs": get(hrs), "ppi": get(ppi),
             "exp": to_map(trade.get("exports:%s" % naics)), "imp": to_map(trade.get("imports:%s" % naics)),
             "ld": to_map(jolts.get(C.jolts_id(jl, "LD"))), "jo": to_map(jolts.get(C.jolts_id(jl, "JO")))}
        if not s["no"] and s["vs"]:
            s["no"] = s["vs"]
            n.append("Census publishes no separate new orders here; shipments stand in for orders")
        panel[key] = s
        notes[key] = n
    b = C.BENCH
    panel[b[0]] = {"no": m3cat([b[2]], "NO"), "uo": m3cat([b[2]], "UO"), "vs": m3cat([b[2]], "VS"),
                   "ti": m3cat([b[2]], "TI"), "ip": get(b[3]), "cu": get(b[4]), "emp": get(b[5]), "hrs": get(b[6]),
                   "ppi": get(b[7]), "ld": to_map(jolts.get(C.jolts_id(b[9], "LD"))),
                   "jo": to_map(jolts.get(C.jolts_id(b[9], "JO")))}
    notes[b[0]] = []
    for row in C.OTHER:
        key, name, ip, cu, emp, hrs, ppi, jl, act, etf = row
        panel[key] = {"ip": get(ip), "cu": get(cu), "emp": get(emp), "hrs": get(hrs), "ppi": get(ppi),
                      "act": get(act), "ld": to_map(jolts.get(C.jolts_id(jl, "LD"))),
                      "jo": to_map(jolts.get(C.jolts_id(jl, "JO")))}
        notes[key] = []
    return panel, notes
