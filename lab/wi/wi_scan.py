"""wi_scan - the daily look across every market, and the honest record of ranking them. Pure: no network, no clock.

Monthly total-return levels in, one row a market. A rule scores every market at a month end with data up to that month only, holds the
best five for a month and pays for what it changes. The rule is chosen on 1996-2010 and judged from 2011 on."""
import math

SPLIT = "2011-01"
TOP = 5
COST = 0.0015          # each dollar bought or sold (spread and commission-free slippage)
MIN_MARKETS = 12


def panel(series):
    """{id: [(ym, level)]} -> (months, {id: {ym: level}})"""
    lv = {i: dict(s) for i, s in series.items() if len(s) > 14}
    months = sorted({m for s in lv.values() for m in s})
    return months, lv


def sd(r):
    m = sum(r) / len(r)
    return math.sqrt(sum((x - m) ** 2 for x in r) / (len(r) - 1)) if len(r) > 1 else None


def feats(s, months, i):
    """what was known at month i about one market, or None"""
    ks = months[max(0, i - 60):i + 1]
    v = [s.get(k) for k in ks]
    if v[-1] is None or len(v) < 13 or any(x is None for x in v[-13:]):
        return None
    n = v[-1]
    r = [math.log(v[j] / v[j - 1]) for j in range(len(v) - 12, len(v))]
    s12 = sd(r) or 1e-6
    f = {"m12": n / v[-13] - 1, "m12_1": v[-2] / v[-13] - 1, "m6": n / v[-7] - 1, "m3": n / v[-4] - 1, "avg": n / (sum(v[-10:]) / 10.0) - 1, "vol": s12 * math.sqrt(12)}
    hi = max(x for x in v if x is not None)
    f["drop"] = n / hi - 1
    if len(v) > 60 and v[0]:
        f["y5"] = (n / v[0]) ** 0.2 - 1
    return f


RULES = [
    ("strong", "Strongest over 12 months", lambda f: f["m12_1"]),
    ("steady", "Strongest for its swings", lambda f: f["m12_1"] / max(f["vol"], 0.05)),
    ("steadyup", "Strongest for its swings, and only while above its 10-month average", lambda f: f["m12_1"] / max(f["vol"], 0.05) if f["avg"] > 0 and f["m12"] > 0 else None),
    ("mix", "Average of 3, 6 and 12 months, for its swings, above its 10-month average", lambda f: (f["m3"] * 2 + f["m6"] + f["m12"]) / 3 / max(f["vol"], 0.05) if f["avg"] > 0 else None),
    ("beaten", "Worst over five years", lambda f: -f["y5"] if "y5" in f else None),
    ("turning", "Worst over five years, now above its 10-month average", lambda f: -f["y5"] if "y5" in f and f["avg"] > 0 else None),
    ("dip", "Up on the year, 5% to 20% off its high", lambda f: f["m12"] if f["m12"] > 0 and -0.20 <= f["drop"] <= -0.05 else None),
    ("trendall", "Everything above its 10-month average, in equal parts", None),
]


def run_rule(score, months, lv, ids, bills, start=None, top=TOP):
    """[(ym held, return after costs, weights)] month by month. An empty slot sits in Treasury bills."""
    out, w0 = [], {}
    for i in range(13, len(months) - 1):
        m, nx = months[i], months[i + 1]
        if start and m < start:
            continue
        fs = {a: feats(lv[a], months, i) for a in ids if a in lv and nx in lv[a]}
        fs = {a: f for a, f in fs.items() if f}
        if len(fs) < MIN_MARKETS:
            continue
        if score is None:
            pick = [a for a, f in fs.items() if f["avg"] > 0]
            w = {a: 1.0 / len(fs) for a in pick}
        else:
            sc = sorted(((score(f), a) for a, f in fs.items() if score(f) is not None), reverse=True)[:top]
            w = {a: 1.0 / top for _, a in sc}
        cash = 1.0 - sum(w.values())
        g = sum(x * (lv[a][nx] / lv[a][m] - 1) for a, x in w.items()) + cash * bills.get(nx, 0.0)
        turn = sum(abs(w.get(a, 0) - w0.get(a, 0)) for a in set(w) | set(w0))
        out.append((nx, g - COST * turn, w))
        w0 = w
    return out


def even(months, lv, ids):
    out = {}
    for i in range(13, len(months) - 1):
        m, nx = months[i], months[i + 1]
        r = [lv[a][nx] / lv[a][m] - 1 for a in ids if a in lv and nx in lv[a] and m in lv[a] and feats(lv[a], months, i)]
        if len(r) >= MIN_MARKETS:
            out[nx] = sum(r) / len(r)
    return out


def summary(r, cash):
    """yearly return, swings, worst fall and return per unit of swing over cash, from [(ym, monthly return)]"""
    if len(r) < 24:
        return None
    lvl, hi, dd = 1.0, 1.0, 0.0
    for _, x in r:
        lvl *= 1 + x
        hi = max(hi, lvl)
        dd = min(dd, lvl / hi - 1)
    ex = [x - cash.get(m, 0.0) for m, x in r]
    s = sd([x for _, x in r])
    return {"cagr": round((lvl ** (12.0 / len(r)) - 1) * 100, 1), "vol": round(s * math.sqrt(12) * 100, 1), "worst": round(dd * 100, 1),
            "sharpe": round(sum(ex) / len(ex) / (sd(ex) or 1e-9) * math.sqrt(12), 2), "months": len(r)}


def tstat(a, b):
    """how sure the gap between two monthly return lists is: average difference in standard errors"""
    d = [x - b[m] for m, x in a if m in b]
    if len(d) < 24:
        return None
    s = sd(d)
    return round(sum(d) / len(d) / (s / math.sqrt(len(d))), 1) if s else None


def record(series, ids, bench="sp500", cash_id="bills", start="1996-01"):
    """every rule over both halves of history beside the S&P 500 and an equal mix of all markets"""
    months, lv = panel(series)
    c = lv.get(cash_id, {})
    ks = sorted(c)
    bills = {ks[i]: c[ks[i]] / c[ks[i - 1]] - 1 for i in range(1, len(ks))}
    use = [i for i in ids if i in lv and i != cash_id]
    sp = lv[bench]
    spx = {months[i]: sp[months[i]] / sp[months[i - 1]] - 1 for i in range(1, len(months)) if months[i] in sp and months[i - 1] in sp}
    ew = even(months, lv, use)
    halves = (("early", lambda m: m < SPLIT), ("late", lambda m: m >= SPLIT))
    rows, runs = [], {}
    for rid, name, score in RULES:
        r = [(m, x) for m, x, _ in run_rule(score, months, lv, use, bills, start)]
        runs[rid] = r
        o = {"id": rid, "name": name}
        for h, ok in halves:
            q = [(m, x) for m, x in r if ok(m)]
            o[h] = summary(q, bills)
            if o[h]:
                o[h]["t_sp"], o[h]["t_even"] = tstat(q, spx), tstat(q, ew)
        rows.append(o)
    ref = []
    for rid, name, d in (("sp500", "Hold the S&P 500", spx), ("even", "Hold every market in equal parts", ew)):
        o = {"id": rid, "name": name}
        for h, ok in halves:
            o[h] = summary([(m, d[m]) for m in sorted(d) if ok(m) and m in ew and m > start], bills)
        ref.append(o)
    scored = [o for o in rows if o["early"]]
    best = max(scored, key=lambda o: o["early"]["sharpe"]) if scored else None
    v = None
    if best and best["late"]:
        L, S = best["late"], next(o for o in ref if o["id"] == "sp500")["late"]
        beats = L["cagr"] > S["cagr"] and (L["t_sp"] or 0) >= 2
        calmer = L["worst"] > S["worst"] * 0.75 and L["sharpe"] >= S["sharpe"]
        v = {"rule": best["id"], "name": best["name"], "beats": bool(beats), "calmer": bool(calmer), "late": L, "sp": S}
    curve = {}
    if best:
        for nm, d in (("rule", dict(runs[best["id"]])), ("sp500", spx), ("even", ew)):
            lvl, out = 100.0, []
            for m in sorted(x for x, _ in runs[best["id"]]):
                lvl *= 1 + d.get(m, 0.0)
                out.append([m, round(lvl, 1)])
            curve[nm] = out
    return {"rules": rows, "ref": ref, "chosen": v, "curve": curve, "markets": len(use), "from": min((m for m, _ in runs[best["id"]]), default=None) if best else None, "split": SPLIT}


LISTS = (("steadyup", "Rising steadily", "Up on the year and above its 10-month average, ranked by gain for its swings."),
         ("turning", "Cheap and turning up", "Among the worst over five years, now back above its 10-month average."),
         ("dip", "Pulled back inside a rise", "Up on the year but 5% to 20% off its high."))


def shortlists(rows, n=5):
    """today's five under each of three looks; the page puts each look's own record beside it"""
    out = []
    ok = [r for r in rows if r["id"] not in ("bills", "sp500")]
    for lid, name, how in LISTS:
        if lid == "steadyup":
            c = sorted((r for r in ok if r["up"] and r["m12"] > 0), key=lambda r: -(r["m12"] / max(r["vol"], 5.0)))
        elif lid == "turning":
            c = sorted((r for r in ok if r["up"] and r.get("y5") is not None and r["y5"] < 5), key=lambda r: r["y5"])
        else:
            c = sorted((r for r in ok if r["m12"] > 0 and -20 <= r["drop"] <= -5), key=lambda r: -r["m12"])
        out.append({"id": lid, "name": name, "how": how, "ids": [r["id"] for r in c[:n]]})
    return out


def board(series, ids, rule, info):
    """today's list: every market with where it stands and its score under the chosen rule; best first, the S&P 500 pinned by the page"""
    months, lv = panel(series)
    score = lambda f: f["m12_1"] / max(f["vol"], 0.05)                                                      # noqa: E731
    end = max(set(m for s in lv.values() for m in [max(s)]), key=lambda m: sum(1 for s in lv.values() if max(s) == m))
    i = months.index(end)
    rows = []
    for a in ids:
        if a not in lv:
            continue
        s = lv[a]
        f = feats(s, months, i)
        if not f:
            continue
        sc = score(f)
        hist = [x for x in (yr5(s, months, j) for j in range(60, i + 1)) if x is not None]
        cheap = round(100.0 * sum(1 for x in hist if x < hist[-1]) / len(hist)) if len(hist) >= 60 and "y5" in f else None
        rows.append(dict(info.get(a, {}), id=a, score=round(sc, 3) if sc is not None else None, m1=round((s[months[i]] / s[months[i - 1]] - 1) * 100, 1), m3=pc(f["m3"]), m12=pc(f["m12"]),
                         avg=pc(f["avg"]), drop=pc(f["drop"]), vol=pc(f["vol"]), y5=pc(f.get("y5")), y5rank=cheap, up=f["avg"] > 0))
    rows.sort(key=lambda r: (r["score"] is None, -(r["score"] or 0), -r["m12"]))
    for n, r in enumerate(rows):
        r["rank"] = n + 1 if r["score"] is not None else None
    return rows, end


def pc(v):
    return None if v is None else round(v * 100, 1)


def yr5(s, months, j):
    a, b = s.get(months[j - 60]), s.get(months[j])
    return (b / a) ** 0.2 - 1 if a and b else None
