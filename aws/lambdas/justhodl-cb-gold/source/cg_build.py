"""Pure building blocks of the central bank gold book: IMF gold held in reserves (fine troy ounces) by country, monthly.
No network here."""
from __future__ import annotations

OZ_PER_TONNE = 32150.7466
SPLIT = "2009-01"          # rules looked at on 1971-2008 (after the gold window closed), judged on 2009 onward
GROUP_NAMES = {"G001": "World", "G110": "Advanced economies", "G200": "Emerging and developing economies", "G163": "Euro area"}


def is_group(cid):
    return len(cid) == 4 and cid[0] == "G" and cid[1:].isdigit()


def monthly(obs):
    """[[YYYY-MM-DD, value], ...] -> {YYYY-MM: value}"""
    out = {}
    for d, v in obs or []:
        if v is None:
            continue
        try:
            out[str(d)[:7]] = float(v)
        except (TypeError, ValueError):
            continue
    return dict(sorted(out.items()))


def add_months(m, n):
    y, mo = int(m[:4]), int(m[5:7]) + n
    while mo > 12:
        y, mo = y + 1, mo - 12
    while mo < 1:
        y, mo = y - 1, mo + 12
    return "%04d-%02d" % (y, mo)


def at_or_before(series, m):
    ks = [k for k in series if k <= m]
    return series[ks[-1]] if ks else None


def tonnes(oz):
    return None if oz is None else round(oz / OZ_PER_TONNE, 1)


def pick_series(rows):
    """bank rows -> {country id: {name, freq, oz {YYYY-MM: ounces}}} for gold; monthly preferred over quarterly over yearly"""
    best = {}
    rank = {"M": 0, "Q": 1, "A": 2}
    for r in rows:
        rid = str(r.get("id") or "")
        if ".RGV_REVS_FTO." not in rid:
            continue
        cid, _, freq = rid.split(".")
        name = str(r.get("name") or cid).split(":")[0].strip()
        cur = best.get(cid)
        if cur and rank.get(cur["freq"], 9) <= rank.get(freq, 9):
            continue
        best[cid] = {"name": GROUP_NAMES.get(cid, name), "freq": freq, "oz": monthly(r.get("obs"))}
    return best


def usd_series(rows, code):
    out = {}
    for r in rows:
        rid = str(r.get("id") or "")
        if ".%s." % code in rid and rid.endswith(".M"):
            out[rid.split(".")[0]] = monthly(r.get("obs"))
    return out


def implied_price(gold, mv, ex):
    """US dollars an ounce each month: (reserves with gold at market value - reserves without gold) / ounces, the median over
    countries holding at least a million ounces whose two figures exist and give a sensible price"""
    by = {}
    for cid, g in gold.items():
        if is_group(cid):
            continue
        a, b = mv.get(cid) or {}, ex.get(cid) or {}
        for m, oz in g["oz"].items():
            if oz < 1e6 or m not in a or m not in b:
                continue
            p = (a[m] - b[m]) / oz
            if 20 < p < 20000:
                by.setdefault(m, []).append(p)
    out = {}
    for m, ps in sorted(by.items()):
        if len(ps) >= 5:
            ps.sort()
            out[m] = round(ps[len(ps) // 2], 2)
    return out


def country_row(cid, g, mv, ex, latest_world):
    oz = g["oz"]
    if not oz:
        return None
    last = max(oz)
    t = tonnes(oz[last])
    def chg(n):
        p = at_or_before(oz, add_months(last, -n))
        return None if p is None else round((oz[last] - p) / OZ_PER_TONNE, 1)
    p2000 = oz.get("2000-12") or at_or_before(oz, "2000-12")
    streak = 0
    ks = sorted(oz)
    for i in range(len(ks) - 1, 0, -1):
        if oz[ks[i]] > oz[ks[i - 1]] + 1:
            streak += 1
        else:
            break
    share = None
    a, b = (mv.get(cid) or {}).get(last), (ex.get(cid) or {}).get(last)
    if a and b is not None and a > 0:
        share = round(100.0 * (a - b) / a, 1)
    peak_m = max(oz, key=lambda k: oz[k])
    return {"c": cid, "n": g["name"], "freq": g["freq"], "month": last, "t": t, "c1": chg(1), "c12": chg(12), "c60": chg(60),
            "since2000": None if p2000 is None else round((oz[last] - p2000) / OZ_PER_TONNE, 1),
            "share_world": round(100.0 * oz[last] / latest_world, 2) if latest_world else None, "share_res": share,
            "streak": streak, "peak_t": tonnes(oz[peak_m]), "peak_m": peak_m, "first": ks[0], "group": is_group(cid)}


def yearly_net(oz):
    """change in holdings each calendar year (December to December), tonnes"""
    out = []
    years = sorted({k[:4] for k in oz})
    for y in years:
        end = oz.get(y + "-12") or at_or_before(oz, y + "-12")
        start = at_or_before(oz, str(int(y) - 1) + "-12")
        if end is None or start is None or not any(k.startswith(y) for k in oz):
            continue
        out.append([int(y), round((end - start) / OZ_PER_TONNE, 1)])
    return out


def buy_test(world_oz, price):
    """When central banks' net buying over the last 12 months was in the top fifth of all months so far (expanding, no look-ahead),
    what did gold do over the next 12 months, against every month? Split at SPLIT; from 1971."""
    ks = [k for k in sorted(world_oz) if k >= "1971-08"]
    hist, rows = [], []
    for m in ks:
        p12 = world_oz.get(add_months(m, -12))
        if p12 is None:
            continue
        net = world_oz[m] - p12
        hist.append(net)
        if len(hist) < 60:
            continue
        rank = sum(1 for x in hist if x < net) / len(hist)
        p0, p1 = price.get(m), price.get(add_months(m, 12))
        if p0 and p1:
            rows.append((m, rank >= 0.8, (p1 / p0 - 1) * 100))
    out = {}
    for name, lo, hi in (("early", "1971-01", SPLIT), ("late", SPLIT, "2100-01")):
        sel = [r for r in rows if lo <= r[0] < hi]
        sig = [r[2] for r in sel if r[1]]
        allr = [r[2] for r in sel]
        avg = lambda xs: round(sum(xs) / len(xs), 1) if xs else None  # noqa: E731
        out[name] = {"from": sel[0][0] if sel else None, "to": sel[-1][0] if sel else None, "n": len(sig), "avg12m": avg(sig),
                     "up": round(100.0 * sum(1 for x in sig if x > 0) / len(sig)) if sig else None,
                     "all_n": len(allr), "all_avg12m": avg(allr), "all_up": round(100.0 * sum(1 for x in allr if x > 0) / len(allr)) if allr else None}
    e, l = out["early"], out["late"]
    ok = all(x["n"] >= 12 and x["avg12m"] is not None and x["avg12m"] > (x["all_avg12m"] or 0) + 2 for x in (e, l))
    out["verdict"] = "held up in both periods" if ok else ("too few months to judge" if min(e["n"], l["n"]) < 12 else "no edge")
    return out


def reserve_rows(ex, names):
    """reserves without gold (US dollars) by country: size, changes, fall from the 12-month high; largest first, groups apart"""
    out = []
    for cid, ser in ex.items():
        if not ser:
            continue
        last = max(ser)
        v = ser[last]
        if v is None or v <= 0:
            continue
        def ch(n, pct=False):
            p = at_or_before(ser, add_months(last, -n))
            if p is None or p <= 0:
                return None
            return round((v / p - 1) * 100, 1) if pct else round((v - p) / 1e9, 1)
        hi12 = max([x for m, x in ser.items() if m > add_months(last, -12)] or [v])
        out.append({"c": cid, "n": names.get(cid) or GROUP_NAMES.get(cid) or cid, "month": last, "bn": round(v / 1e9, 1), "c1": ch(1), "c3": ch(3), "c12": ch(12),
                    "p6": ch(6, True), "p12": ch(12, True), "p60": ch(60, True), "dd": round((v / hi12 - 1) * 100, 1) if hi12 else None,
                    "falling": (ch(6, True) or 0) <= -10, "group": is_group(cid)})
    return out


def read_line(world, rows, buyers):
    if not world:
        return ""
    s = "Central banks hold %s tonnes of gold (%s), %s on a year." % ("{:,.0f}".format(world["t"]), world["month"],
                                                                   ("%+.0f tonnes" % world["c12"]) if world.get("c12") is not None else "change unknown")
    if buyers:
        s += " Biggest buyers over 12 months: " + ", ".join("%s %+.0f t" % (b["n"], b["c12"]) for b in buyers[:3]) + "."
    return s


def build(gold, mv, ex, today):
    world = gold.get("G001")
    w_oz = world["oz"] if world else {}
    latest_world = w_oz[max(w_oz)] if w_oz else None
    rows = [r for r in (country_row(c, g, mv, ex, latest_world) for c, g in gold.items()) if r]
    countries = [r for r in rows if not r["group"] and r["t"] is not None and r["t"] > 0]
    countries.sort(key=lambda r: -r["t"])
    groups = [r for r in rows if r["group"]]
    groups.sort(key=lambda r: (r["c"] != "G001", -(r["t"] or 0)))
    recent = [r for r in countries if r["month"] >= add_months(max(r2["month"] for r2 in countries), -6)] if countries else []
    buyers = sorted([r for r in recent if (r["c12"] or 0) > 0], key=lambda r: -r["c12"])[:15]
    sellers = sorted([r for r in recent if (r["c12"] or 0) < 0], key=lambda r: r["c12"])[:15]
    price = implied_price(gold, mv, ex)
    world_row = next((r for r in groups if r["c"] == "G001"), None)
    names = {c: g["name"] for c, g in gold.items()}
    res = reserve_rows(ex, names)
    newest_res = max((r["month"] for r in res if not r["group"]), default=None)
    res_c = sorted([r for r in res if not r["group"] and newest_res and r["month"] >= add_months(newest_res, -12)], key=lambda r: -r["bn"])
    res_g = sorted([r for r in res if r["group"]], key=lambda r: (r["c"] != "G001", -r["bn"]))
    res_fall = sorted([r for r in res_c if r["p6"] is not None and r["bn"] >= 5 and r["month"] >= add_months(newest_res, -3)], key=lambda r: r["p6"])[:12]
    res_line = [[m, round(v / 1e9, 1)] for m, v in (ex.get("G001") or {}).items()]
    lines = {r["c"]: [[m, tonnes(v)] for m, v in gold[r["c"]]["oz"].items()] for r in countries[:40]}
    return {"today": today.isoformat(), "world": world_row, "groups": groups, "countries": countries, "buyers": buyers, "sellers": sellers,
            "world_line": [[m, tonnes(v)] for m, v in w_oz.items()], "world_years": yearly_net(w_oz), "lines": lines,
            "price": [[m, v] for m, v in price.items()], "test": buy_test(w_oz, price) if price else None,
            "reserves": {"countries": res_c, "groups": res_g, "falling": res_fall, "world_line": res_line, "newest": newest_res},
            "read": read_line(world_row, countries, buyers), "rules": {"split": SPLIT, "oz_per_tonne": OZ_PER_TONNE}}
