"""The arithmetic of the Fed's Treasury purchases: the day, the running totals, the plan, what falls due, the programmes and the
honest tests.  Pure functions over the rows fb_read makes; amounts come in as dollars and leave as billions."""
import bisect
import math
from datetime import date, timedelta

import fb_read as R

BN = 1e9
B_ORDER = [b[0] for b in R.BUCKETS]
# every stretch in which the Desk bought or sold for one purpose, from its own statements: id, name, first day, last day, what it was
PROGRAMMES = (
    ("before", "Ordinary buying before the crisis", "2005-08-25", "2007-12-31", "Small, steady purchases so the Fed's holdings grew with the cash people use."),
    ("sales08", "Sold Treasuries in the crisis", "2008-03-07", "2008-05-21", "The Fed sold Treasuries to pay for its emergency lending, so the crisis began with less Treasury support, not more."),
    ("qe1", "First big purchases (QE1)", "2009-03-25", "2009-10-29", "$300 billion of Treasuries, beside much larger mortgage purchases."),
    ("qe2", "Second big purchases (QE2)", "2010-11-12", "2011-06-30", "$600 billion of new purchases, plus Treasuries bought with mortgage money that came back."),
    ("twist", "Long for short (Operation Twist)", "2011-10-03", "2012-12-31", "Bought long Treasuries and sold short ones: the total hardly moved, the maturities did."),
    ("qe3", "Third big purchases (QE3)", "2013-01-01", "2014-10-29", "$45 billion a month at first, cut step by step through 2014."),
    ("rmp1", "Refilling bank reserves, 2019", "2019-10-15", "2020-03-12", "$60 billion of bills a month after the overnight cash squeeze of September 2019, plus $20 billion replacing mortgage money."),
    ("covid", "Pandemic purchases (QE4)", "2020-03-13", "2022-03-11", "The largest ever: $75 billion a day at the worst, then $80 billion a month."),
    ("rmp2", "Refilling bank reserves, since December 2025", "2025-12-12", None, "Bills bought to keep bank reserves ample, plus bills replacing mortgage money. The Fed says it is not a change in policy."),
)
RUNOFFS = (("2017-10-01", "2019-07-31"), ("2022-06-01", "2025-11-30"))         # the Fed let part of its Treasuries run off


def bn(v, n=2):
    return None if v is None else round(v / BN, n) + 0.0


def add_days(d, n):
    return (date.fromisoformat(d) + timedelta(days=n)).isoformat()


def year_back(d, n=1):
    return "%04d%s" % (int(d[:4]) - n, "-02-28" if d[4:] == "-02-29" else d[4:])


def at(rows, d, field=1):
    """the last reading on or before a day"""
    i = bisect.bisect_right([r[0] for r in rows], d) - 1
    return rows[i][field] if i >= 0 else None


def small(o):
    """a small-value test of the Desk's systems: at most $250 million, outside the big programmes"""
    return o["a"] <= 2.5e8 and not any(a <= o["d"] <= (z or "9999") for i, _n, a, z, _t in PROGRAMMES if i != "rmp2")


def total(ops, a=None, z=None, side=None, f=None):
    return sum(o["a"] * (o["side"] if side is None else 1) for o in ops
               if (a is None or o["d"] >= a) and (z is None or o["d"] <= z) and (side is None or o["side"] == side) and (f is None or f(o)))


# ------------------------------------------------------------------------------------------------ the day
def name_of(kind, coupon, due):
    d = date.fromisoformat(due)
    when = "%s %d, %d" % (d.strftime("%b"), d.day, d.year)
    return {"B": "Bill due " + when, "TII": "TIPS %s%% due %s" % (("%.3f" % (coupon or 0)).rstrip("0").rstrip("."), when), "TF": "Floating rate note due " + when}.get(
        kind, "Treasury %s%% due %s" % (("%.3f" % (coupon or 0)).rstrip("0").rstrip("."), when))


def last_day(ops, answers, owned):
    """the newest day with an operation, each with the securities bought and how much of each the Fed owns"""
    if not ops:
        return None
    d = ops[-1]["d"]
    det = {o.get("operationId"): R.items(o) for o in answers or []}
    share = {h["c"]: h for h in owned}
    out = []
    for o in [x for x in ops if x["d"] == d]:
        rows = [{"c": c, "n": name_of(k, cpn, due), "due": due, "bn": bn(amt, 3), "years": round(R.years_left(d, due), 2),
                 "own": None if c not in share or share[c]["share"] is None else round(share[c]["share"], 1)} for c, k, cpn, due, amt in det.get(o["id"], [])]
        out.append({"id": o["id"], "k": o["k"], "side": o["side"], "bn": bn(o["a"], 3), "offered": bn(o["b"], 2), "settle": o["s"], "closed": o["t"],
                    "cover": round(o["b"] / o["a"], 1) if o["b"] and o["a"] else None, "lo": o["lo"], "hi": o["hi"], "items": rows, "test": small(o)})
    return {"d": d, "bought": bn(total(ops, d, d, 1), 3), "sold": bn(total(ops, d, d, -1), 3), "ops": out}


# ------------------------------------------------------------------------------------------------ the plan
def plan(rows, table, ops, today):
    """the schedule the Desk has published, each line done or still ahead, and what was planned for the whole period"""
    if not rows and not table:
        return None
    cur = next((p for p in table if rows and p["from"] == rows[0]["from"]), None) or (table[0] if table else None)
    a, z = (rows[0]["from"], rows[0]["to"]) if rows else (cur["from"], cur["to"])
    txt = rows[0]["text"] if rows else cur["text"]
    amounts, pool, out = R.planned(txt), [o for o in ops if a <= o["d"] <= z], []
    for r in rows:
        same = [o for o in pool if o["d"] == r["d"] and o["a"] <= r["max"] * 1.02 and (("sale" in r["type"].lower()) == (o["side"] < 0))]
        o = min(same, key=lambda q: abs(q["a"] - r["max"])) if same else None
        if o:
            pool.remove(o)
        st = "done" if o else "ahead" if r["d"] >= today else "no result"
        out.append({"d": r["d"], "time": r["t"].replace(" -", " to").replace("- ", "to "), "settle": r["s"], "type": r["type"], "sector": r["sector"],
                    "lo": r["lo"], "hi": r["hi"], "max": bn(r["max"], 3), "st": st, "done": bn(o["a"], 3) if o else None, "id": o["id"] if o else None})
    ahead = [r for r in out if r["st"] == "ahead"]
    if ahead:
        ahead[0]["st"] = "next"
    whole = sum(v for v in amounts.values() if isinstance(v, float))
    return {"from": a, "to": z, "text": txt, "amounts": amounts, "total": round(whole, 2) if whole else None, "rows": out,
            "scheduled": round(sum(r["max"] for r in out), 2), "done": bn(total(ops, a, min(z, today)), 3), "left": round(sum(r["max"] for r in ahead), 3),
            "next": ahead[0] if ahead else None, "last": out[-1]["d"] if out else None, "over": z < today,
            "release": {"d": R.next_release(max(today, a) if z >= today else z), "said": (cur or {}).get("next") or None}}


def periods(table, ops, today):
    """planned against bought for every published period since August 2019, oldest first; halves of one month are joined"""
    rows, seen = [], set()
    asc = sorted(table, key=lambda p: (p["from"], p["to"]))
    for i, p in enumerate(asc):
        key = tuple(p["whole"]) if p["whole"] else (p["from"], p["to"])
        if key in seen:
            continue
        seen.add(key)
        a, z = key
        later = next((q["from"] for q in asc[i + 1:] if q["from"] > a and not (q["whole"] and tuple(q["whole"]) == key)), None)
        cut = later is not None and later <= z
        if cut:                                                    # overtaken by a new announcement (March 13, 2020)
            z = add_days(later, -1)
        pl, inside = p["plan"], [o for o in ops if a <= o["d"] <= z]
        row = {"from": a, "to": z, "bought": bn(total(ops, a, z, 1), 3), "sold": bn(total(ops, a, z, -1), 3), "n": len(inside)}
        if cut:
            row["overtaken"] = True
        for k in ("reinvest", "reserve", "small"):
            if pl.get(k):
                row[k] = pl[k]
        if pl.get("buy"):                                          # one amount, no purpose named: mortgage money until October 2019, then the pandemic programme
            row["reinvest" if a < "2019-10-15" else "asset"] = pl["buy"]
        if a <= today <= z:
            row["open"] = True
        rows.append(row)
    return rows


# ------------------------------------------------------------------------------------------------ totals
def windows(ops, per, today):
    """the running totals of purchases, each with the days it covers"""
    out, cur = [], next((p for p in per if p.get("open")), None)

    def row(key, name, a, keep=True):
        if keep:
            out.append({"id": key, "n": name, "from": a, "to": today, "bought": bn(total(ops, a, today, 1), 2), "sold": bn(total(ops, a, today, -1), 2),
                        "net": bn(total(ops, a, today), 2), "ops": sum(1 for o in ops if o["d"] >= a)})
    row("period", "This monthly plan so far", cur["from"] if cur else today, bool(cur))
    row("month", "This month", today[:8] + "01")
    row("ytd", "This year", today[:5] + "01-01")
    row("y1", "Last 12 months", add_days(year_back(today), 1))
    row("rmp2", "Since reserve purchases began again", "2025-12-12")
    row("all", "Every operation on record", ops[0]["d"])
    by = {r["id"]: r for r in out}
    by["ytd"]["year_ago"] = bn(total(ops, "%d-01-01" % (int(today[:4]) - 1), year_back(today), 1), 2)
    by["y1"]["year_ago"] = bn(total(ops, add_days(year_back(today, 2), 1), year_back(today), 1), 2)
    return out


def purposes(per):
    """what the Desk said its purchases since December 2025 were for, finished periods only"""
    q = [p for p in per if p["from"] >= "2025-12-12" and not p.get("open")]
    return {"from": q[0]["from"], "to": q[-1]["to"], "periods": len(q), "reserve": round(sum(p.get("reserve", 0) for p in q), 1), "reinvest": round(sum(p.get("reinvest", 0) for p in q), 1),
            "bought": round(sum(p["bought"] for p in q), 1)} if q else None


def owns(weeks, long, debt):
    """what the Fed owns now, by kind, with the change over a week, four, thirteen and fifty-two weeks, its peak and its share of
    the debt.  long = [[wednesday, dollars]] since 1990"""
    w, n = weeks[-1], len(weeks)

    def back(k, f):
        return bn(w[f] - weeks[n - 1 - k][f], 2) if n > k else None
    kinds = [("total", "All Treasuries"), ("bills", "Bills (a year or less)"), ("coupons", "Notes and bonds"), ("tips", "TIPS"), ("infl", "TIPS inflation top-up"), ("frn", "Floating rate notes")]
    peak = max(long, key=lambda r: r[1])
    out = {"d": w["d"], "kinds": [{"id": k, "n": nm, "bn": bn(w[k], 1), "w1": back(1, k), "w4": back(4, k), "w13": back(13, k), "w52": back(52, k),
                                   "yoy": round(100 * (w[k] / weeks[n - 53][k] - 1), 1) if n > 52 and weeks[n - 53][k] else None} for k, nm in kinds],
           "peak": [bn(peak[1], 1), peak[0]]}
    if debt:
        q = debt[-1]
        out["share"] = {"pct": round(100 * at(long, q[0]) / q[1], 1), "d": q[0], "debt": bn(q[1], 0)}
    return out


def flows(ops, weeks, addons, today):
    """each year's change in the Fed's Treasuries, taken apart: bought, sold, rolled into new issues at auction, inflation top-up, and
    what fell due (worked out from the other parts).  addons = {month: dollars}, since 2008"""
    out, ends = [], {}
    for w in weeks:
        ends[w["d"][:4]] = w
    for y in sorted(ends):
        a = ends.get(str(int(y) - 1))
        if not a or y < "2009":
            continue
        z, first, last = ends[y], a["d"], ends[y]["d"]
        o = [x for x in ops if first < x["s"] <= last]
        buy, sell = sum(x["a"] for x in o if x["side"] > 0), sum(x["a"] for x in o if x["side"] < 0)
        roll = sum(v for m, v in addons.items() if m[:4] == y)
        chg, infl = z["total"] - a["total"], z["infl"] - a["infl"]
        out.append({"y": y, "from": first, "to": last, "end": bn(z["total"], 1), "chg": bn(chg, 1), "bought": bn(buy, 1), "sold": bn(sell, 1), "rolled": bn(roll, 1),
                    "infl": bn(infl, 1), "due": bn(buy - sell + roll + infl - chg, 1), "part": y == today[:4]})
    return out


# ------------------------------------------------------------------------------------------------ what falls due
def due(owned, as_of, today):
    """the Fed's own Treasuries by the date they fall due: under its standing order all of it is rolled into new issues at auction"""
    days, weeks, left = {}, {}, {b: 0.0 for b in B_ORDER}
    for h in owned:
        v = h["par"] + h["infl"]
        if h["due"] <= today:
            continue
        left[next(n for n, top in R.BUCKETS if R.years_left(today, h["due"]) <= top)] += v
        d = date.fromisoformat(h["due"])
        if h["due"] <= add_days(today, 366):
            days.setdefault(h["due"], {"bill": 0.0, "other": 0.0})["bill" if h["k"] == "bill" else "other"] += v
            mon = (d - timedelta(days=d.weekday())).isoformat()
            weeks.setdefault(mon, {"bill": 0.0, "other": 0.0})["bill" if h["k"] == "bill" else "other"] += v

    def tot(n):
        return bn(sum(q["bill"] + q["other"] for d, q in days.items() if d <= add_days(today, n)), 1)
    return {"as_of": as_of, "next": [{"d": d, "bill": bn(q["bill"], 1), "other": bn(q["other"], 1)} for d, q in sorted(days.items())[:14]],
            "weeks": [[d, bn(q["bill"], 1), bn(q["other"], 1)] for d, q in sorted(weeks.items())], "d30": tot(30), "d90": tot(91), "d365": tot(365),
            "left": [[b, bn(left[b], 1)] for b in B_ORDER]}


def issues(owned, top=20):
    """how much of each Treasury issue the Fed owns; its own limit is 70%"""
    q = [h for h in owned if h["share"] is not None]
    if not q:
        return None
    bands, out = {}, []
    for h in q:
        k = min(6, int(h["share"] // 10))
        r = bands.setdefault(k, [0, 0.0])
        r[0] += 1
        r[1] += h["par"]
    for h in sorted(q, key=lambda h: (-round(h["share"], 1), h["due"]))[:top]:
        out.append({"c": h["c"], "n": name_of({"bill": "B", "tips": "TII", "frn": "TF"}.get(h["k"], "T"), h["cpn"], h["due"]), "own": round(h["share"], 1), "bn": bn(h["par"], 1)})
    kinds = {}
    for h in q:
        r = kinds.setdefault(h["k"], [0.0, 0.0])
        r[0] += h["par"]
        r[1] += h["par"] / (h["share"] / 100) if h["share"] else 0.0
    return {"limit": 70, "count": len(q), "near": sum(1 for h in q if h["share"] >= 69), "bands": [[k * 10, bands.get(k, [0, 0])[0], bn(bands.get(k, [0, 0.0])[1], 1)] for k in range(7)], "top": out,
            "kinds": [[R.KINDS[k], round(100 * v[0] / v[1], 1), bn(v[0], 1)] for k, v in sorted(kinds.items(), key=lambda x: -x[1][0]) if v[1]],
            "changed": sorted([{"c": h["c"], "n": name_of({"bill": "B", "tips": "TII", "frn": "TF"}.get(h["k"], "T"), h["cpn"], h["due"]), "wk": bn(h["wk"], 2), "own": round(h["share"], 1)} for h in q if abs(h["wk"]) >= 5e7],
                              key=lambda r: -abs(r["wk"]))[:12]}


# ------------------------------------------------------------------------------------------------ programmes and markets
def programmes(ops, long, spx, y10, today):
    out = []
    for i, n, a, z, t in PROGRAMMES:
        e = min(z or today, today)
        s0, s1, r0, r1 = at(spx, a), at(spx, e), at(y10, a), at(y10, e)
        q = [o for o in ops if a <= o["d"] <= e]
        day = {}
        for o in q:
            if o["side"] > 0:
                day[o["d"]] = day.get(o["d"], 0.0) + o["a"]
        big = max(day.items(), key=lambda x: x[1]) if day else None
        low = min((v for d, v in spx if a <= d <= e), default=None)
        after = at(spx, add_days(e, 182)) if z and add_days(e, 182) <= spx[-1][0] else None
        out.append({"id": i, "n": n, "from": a, "to": z, "t": t, "bought": bn(total(q, side=1), 1), "sold": bn(total(q, side=-1), 1), "days": len(day),
                    "big": [big[0], bn(big[1], 1)] if big else None, "own0": bn(at(long, a), 0), "own1": bn(at(long, e), 0),
                    "spx": round(100 * (s1 / s0 - 1), 1) if s0 and s1 else None, "spx_low": round(100 * (low / s0 - 1), 1) if s0 and low else None,
                    "spx_after": round(100 * (after / s1 - 1), 1) if after else None, "y10": round(r1 - r0, 2) if r0 is not None and r1 is not None else None})
    return out


def newey(x, y, lag=2):
    """slope and t of y on x with overlap taken into account"""
    n = len(x)
    mx, my = sum(x) / n, sum(y) / n
    sxx = sum((q - mx) ** 2 for q in x)
    if not sxx or n < 24:
        return None, None
    b = sum((q - mx) * (w - my) for q, w in zip(x, y)) / sxx
    u = [(q - mx) * (w - my - b * (q - mx)) for q, w in zip(x, y)]
    s = sum(z * z for z in u) + sum(2 * (1 - k / (lag + 1)) * sum(u[i] * u[i - k] for i in range(k, n)) for k in range(1, lag + 1))
    return b, b / math.sqrt(s) * sxx if s > 0 else None


def tests(long, spx, y10, ops):
    """does Fed buying say anything about what comes next?  The rule was fixed before looking: at each month's end, are the Fed's
    Treasuries larger than thirteen weeks before (as published by then)?  1996-2010 and 2011 on, side by side"""
    ends = {}
    for d, _v in spx:
        ends[d[:7]] = d
    mons, days, rows = sorted(m for m in ends if m >= "1995-12"), [r[0] for r in long], []
    for k in range(len(mons) - 4):                                 # the running month is not an end
        e, e3 = ends[mons[k]], ends[mons[k + 3]]
        j = bisect.bisect_left(days, e) - 1                        # Wednesday's level is published on Thursday
        rows.append((mons[k], 1.0 if long[j][1] > long[j - 13][1] else 0.0, 100 * (at(spx, e3) / at(spx, e) - 1), at(y10, e3) - at(y10, e)))
    out = []
    for i, nm, unit in ((2, "S&P 500 over the next three months", "%"), (3, "10-year yield over the next three months", "points")):
        r = {"n": nm, "unit": unit, "halves": []}
        for a, z, lab in (("1996-01", "2010-12", "1996 to 2010"), ("2011-01", "9999", "2011 to now")):
            q = [x for x in rows if a <= x[0] <= z]
            up, dn = [x[i] for x in q if x[1]], [x[i] for x in q if not x[1]]
            _b, t = newey([x[1] for x in q], [x[i] for x in q])
            r["halves"].append({"n": lab, "up": round(sum(up) / len(up), 2) if up else None, "n_up": len(up), "dn": round(sum(dn) / len(dn), 2) if dn else None, "n_dn": len(dn), "t": None if t is None else round(t, 1)})
        g = [h["up"] - h["dn"] for h in r["halves"] if h["up"] is not None and h["dn"] is not None]
        r["holds"] = len(g) == 2 and g[0] * g[1] > 0 and all(abs(h["t"] or 0) >= 2 for h in r["halves"])
        out.append(r)
    net = {}
    for o in ops:
        net[o["d"]] = net.get(o["d"], 0.0) + o["side"] * o["a"]
    r = {"n": "S&P 500 on the day itself, days with $1 billion or more bought against all other days", "unit": "%", "halves": []}
    for a, z, lab in (("2005-09", "2014-12", "September 2005 to 2014"), ("2015-01", "9999", "2015 to now")):
        on, off = [], []
        for k in range(1, len(spx)):
            if a <= spx[k][0][:7] <= z:
                (on if net.get(spx[k][0], 0) >= 1e9 else off).append(100 * (spx[k][1] / spx[k - 1][1] - 1))
        if len(on) < 20 or len(off) < 20:
            continue
        m1, m0 = sum(on) / len(on), sum(off) / len(off)
        se = math.sqrt(sum((x - m1) ** 2 for x in on) / (len(on) - 1) / len(on) + sum((x - m0) ** 2 for x in off) / (len(off) - 1) / len(off))
        r["halves"].append({"n": lab, "up": round(m1, 3), "n_up": len(on), "dn": round(m0, 3), "n_dn": len(off), "t": round((m1 - m0) / se, 1)})
    r["holds"] = len(r["halves"]) == 2 and all(h["t"] >= 2 for h in r["halves"])
    return out + [r]


# ------------------------------------------------------------------------------------------------ history for the charts
def history(ops, weeks, long, mature, spx, y10, debt, reserves):
    """weekly levels since 1990, purchases month by month since 2005 by years left, every operating day"""
    d = [r[0] for r in long]
    old = {w["d"]: w for w in weeks}

    def lay(rows, n=2, k=1.0):
        return [None if v is None else round(v / k, n) for v in ((at(rows, x) if rows and x >= rows[0][0] else None) for x in d)]
    out = {"d": d, "own": [bn(r[1], 1) for r in long], "bills": [bn(old[x]["bills"], 1) if x in old else None for x in d], "spx": lay(spx, 1), "y10": lay(y10),
           "res": [None if x < reserves[0][0] else bn(at(reserves, x), 0) for x in d] if reserves else None,
           "share": [None if not debt or x < debt[0][0] else round(100 * v / at(debt, x), 1) for x, v in long] if debt else None}
    out["left"] = {k: [None if x < rows[0][0] else bn(at(rows, x), 1) for x in d] for k, rows in mature.items() if rows}
    m, day = {}, {}
    for o in ops:
        q = m.setdefault(o["d"][:7], {"buy": {}, "sell": 0.0})
        r = day.setdefault(o["d"], [0.0, 0.0])
        if o["side"] > 0:
            r[0] += o["a"]
            for b, v in (o.get("m") or {}).items():
                q["buy"][b] = q["buy"].get(b, 0.0) + v
        else:
            r[1] += o["a"]
            q["sell"] += o["a"]
    first, last, names = min(m), max(m), []
    y, k = int(first[:4]), int(first[5:])
    while "%04d-%02d" % (y, k) <= last:
        names.append("%04d-%02d" % (y, k))
        y, k = (y + 1, 1) if k == 12 else (y, k + 1)
    out["months"] = {"m": names, "buy": {b: [bn((m.get(x) or {"buy": {}})["buy"].get(b, 0.0), 2) for x in names] for b in B_ORDER}, "sell": [bn((m.get(x) or {"sell": 0.0})["sell"], 2) for x in names]}
    out["days"] = [[x, bn(v[0], 3), bn(v[1], 3)] for x, v in sorted(day.items())]
    return out
