"""Dollar bonds of emerging and frontier governments, bond by bond.  Pure: no network, no bucket, no clock.

The bonds are the government bonds in BlackRock's own dated holdings of its two dollar emerging-market bond funds (EMB, and
EMHY for the high-yield ones): each one's price, coupon, yield, duration and value on that day.

RETURN  A country's return between two dates is the value-weighted return of the bonds held on BOTH dates: price change plus
        the coupon earned in between, on the price then.  A bond priced under 50 earns no coupon here: at that price it is in
        default or about to be.  A basket weights its countries equally and sets them back to equal at each month end.
YIELD   A country's yield is that of its bonds priced 50 and up, weighted by value.  Its spread is each bond's yield minus the
        US Treasury yield of the same maturity on the same day.  A country whose bonds all trade under 50 has no yield that
        means anything; it is counted as in distress and left out of the yield and the spread, never out of the return."""
from bisect import bisect_right
from datetime import date

import eb_core as C

LOW_PRICE = 50.0
TENORS = (("1M", 1 / 12), ("3M", 0.25), ("6M", 0.5), ("1Y", 1.0), ("2Y", 2.0), ("3Y", 3.0), ("5Y", 5.0), ("7Y", 7.0), ("10Y", 10.0), ("20Y", 20.0), ("30Y", 30.0))
MIN_COUNTRIES = 5          # a basket of fewer countries is not shown
LONGEST_HOLE = 7           # months


def by_country(rows, seen=None):
    """{country: {bond: row}} of the government bonds in one day's rows; `seen` = bonds already counted from another fund"""
    out = {}
    for x in rows or []:
        if x[2] != "S" or (seen is not None and x[0] in seen):
            continue
        if seen is not None:
            seen.add(x[0])
        out.setdefault(x[1], {})[x[0]] = x
    return out


def merged(banks, day):
    """one day's government bonds over every fund that has that day, each bond once"""
    seen, out = set(), {}
    for b in banks:
        for iso, bonds in by_country(b.get(day), seen).items():
            out.setdefault(iso, {}).update(bonds)
    return out


def country_return(old, new, days):
    """(ratio, bonds) of one country between two days `days` apart; old, new = {bond: row}"""
    top = bot = 0.0
    n = 0
    for k, a in old.items():
        b = new.get(k)
        if not b:
            continue
        p0, w = a[5], a[8]
        earn = (a[3] if C.fin(a[3]) else 0.0) * days / 365.0 if p0 >= LOW_PRICE else 0.0
        r = (b[5] + earn) / p0
        if not 0.2 < r < 5:                         # another unit, not a move
            continue
        top += w * r
        bot += w
        n += 1
    return (top / bot, n) if bot > 0 else (None, 0)


def treasury(curve_rows, days, day, years):
    """US Treasury par yield of that maturity on that day (or the last session before it), read between the two nearest tenors"""
    i = bisect_right(days, day) - 1
    if i < 0 or (date.fromisoformat(day) - date.fromisoformat(days[i])).days > 10:
        return None
    pts = [(y, curve_rows[days[i]].get(t)) for t, y in TENORS]
    pts = [(y, v) for y, v in pts if C.fin(v)]
    if not pts:
        return None
    if years <= pts[0][0]:
        return pts[0][1]
    for (a, va), (b, vb) in zip(pts, pts[1:]):
        if years <= b:
            return va + (vb - va) * (years - a) / (b - a)
    return pts[-1][1]


def country_yield(bonds, day, ust):
    """{y, s, dur, n, low, px, mv}: yield percent, spread in percentage points; low = bonds priced under 50"""
    ty = ts = tw = sw = td = dw = tp = pw = 0.0
    n = low = 0
    for x in bonds.values():
        w = x[8]
        tp += w * x[5]
        pw += w
        if x[5] < LOW_PRICE:
            low += 1
            continue
        n += 1
        if not C.fin(x[6]) or x[6] <= 0 or not x[4]:
            continue
        yrs = (date.fromisoformat(x[4]) - date.fromisoformat(day)).days / 365.25
        if yrs <= 0.25:                               # weeks from its last payment a yield says nothing
            continue
        ty += w * x[6]
        tw += w
        t = ust(day, yrs)
        if t is not None:
            ts += w * (x[6] - t)
            sw += w
        if C.fin(x[7]):
            td += w * x[7]
            dw += w
    return {"y": ty / tw if tw else None, "s": ts / sw if sw else None, "dur": td / dw if dw else None, "n": n + low, "low": low,
            "px": tp / pw if pw else None, "mv": pw}


def build(banks, curve_rows):
    """Everything per country and day.  -> {days, idx {country: (days, level)}, y {country: {day: reading}}}.
    A country's level runs on across the days it is held; where it leaves the funds and comes back it starts again from the
    level it had, and the month it came back in is not counted (nothing was held at the start of it)."""
    days = sorted(banks[0])                           # the big fund decides which days exist
    cd = sorted(curve_rows)

    def ust(day, yrs):
        return treasury(curve_rows, cd, day, yrs)
    idx, ys, prev, last = {}, {}, None, None
    for d in days:
        now = merged(banks, d)
        for iso, bonds in now.items():
            s = idx.setdefault(iso, ([], []))
            r = country_return(prev[iso], bonds, (date.fromisoformat(d) - date.fromisoformat(last)).days)[0] if prev and iso in prev else None
            level = s[1][-1] if s[1] else 100.0
            s[0].append(d)
            s[1].append(level * r if r else level)
            ys.setdefault(iso, {})[d] = country_yield(bonds, d, ust)
        prev, last = now, d
    return {"days": days, "idx": idx, "y": ys}


def steps(days, daily_from):
    """[(from day, to day)] a basket is worked out over: month end to month end (the last day held in each month), then day by
    day.  BlackRock has no holdings for some months.  Over a hole of up to seven months the bonds held on both sides give one
    real return, with nothing in between; a longer hole ends the older history, and the line begins after the last one."""
    last = {}
    for d in days:
        last[d[:7]] = d
    ms = sorted(last)
    cut = 0
    for i in range(1, len(ms)):
        if len(C.months_between(ms[i - 1], ms[i])) - 1 > LONGEST_HOLE:
            cut = i
    out, prev = [], last[ms[cut]] if ms else None
    for m in ms[cut + 1:]:
        q = [d for d in days if d[:7] == m] if m >= daily_from else [last[m]]
        out.append((prev, q))
        prev = last[m]
    return out


def bond_basket(table, member, daily_from):
    """The index of one group.  member(country, month) -> is it in the group.  Starts when 5 countries can be read; equal
    weights at the start of every step."""
    lv = {c: dict(zip(*x)) for c, x in table["idx"].items()}
    out = None
    for start, days in steps(table["days"], daily_from):
        m = days[-1][:7]
        want = [c for c in lv if member(c, m) and days[-1] in lv[c]]
        live = [c for c in want if start in lv[c]]
        if out is None:
            if len(live) < MIN_COUNTRIES:
                continue
            out = {"d": [start], "v": [100.0], "n": [len(live)], "missing": [0]}
        level = out["v"][-1]
        for d in days:
            r = [(lv[c][d] if d in lv[c] else C.at(sorted(lv[c]), [lv[c][x] for x in sorted(lv[c])], d, 10)) / lv[c][start] for c in live]
            out["d"].append(d)
            out["v"].append(level * sum(r) / len(r))
            out["n"].append(len(live))
            out["missing"].append(len(want) - len(live))
    return out


def group_yields(table, member, need=MIN_COUNTRIES):
    """[(day, {y, s, ymed, smed, n, low})]: the average and the middle country, and how many are in distress"""
    out = []
    first = steps(table["days"], "9999-12")
    first = first[0][0] if first else "9999"
    for d in table["days"]:
        if d < first:
            continue
        q = [table["y"][c][d] for c in table["y"] if d in table["y"][c] and member(c, d[:7])]
        y = sorted(x["y"] for x in q if x["y"] is not None)
        s = sorted(x["s"] for x in q if x["s"] is not None)
        if len(y) < need or len(s) < need:
            continue
        out.append((d, {"y": sum(y) / len(y), "s": sum(s) / len(s), "ymed": mid(y), "smed": mid(s), "n": len(q), "read": len(y), "low": len(q) - len(y)}))
    return out


def mid(v):
    n = len(v)
    return None if not n else v[n // 2] if n % 2 else (v[n // 2 - 1] + v[n // 2]) / 2
