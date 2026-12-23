"""World yield curves, the arithmetic (no input or output here, so every rule can be tested).

A yield is a list of rows [day, percent, kind].  kind says what the number is:
  D  a close of that day                       W  one close a week
  M  the average of the month (dated the 15th) E  the last close of the month (dated the month's last day)
A line is only ever made of numbers of the same kind: two daily closes of the same day, two monthly averages of the same
month, two month-end closes of the same month.  A daily close is turned into a monthly average (or month-end) when the other
side of the gap is only published that way.  Nothing is filled in: a day or month one side lacks is left out."""
import math
from calendar import monthrange
from datetime import date, timedelta

FEW = 10                                   # fewest daily closes that make a month's average


def fin(v):
    return isinstance(v, (int, float)) and not isinstance(v, bool) and math.isfinite(v)


def add_days(d, n):
    return (date.fromisoformat(d) + timedelta(days=n)).isoformat()


def mid(month):
    return month + "-15"


def month_end(month):
    y, m = int(month[:4]), int(month[5:7])
    return "%s-%02d" % (month, monthrange(y, m)[1])


def gap_days(a, b):
    return (date.fromisoformat(b) - date.fromisoformat(a)).days


def rows(points, kind):
    """clean rows of one kind from [(day or month, value)]"""
    out = {}
    for d, v in points or []:
        if not fin(v) or not -5 < v < 200 or not d:
            continue
        d = str(d)
        if kind == "M":
            d = mid(d[:7])
        elif kind == "E":
            d = month_end(d[:7])
        out[d[:10]] = round(float(v), 4)
    return [[d, out[d], kind] for d in sorted(out)]


def monthly(rs, kind, today=None):
    """{month: value} of rows as monthly averages (M) or month-end closes (E).  The month that is still running has no value."""
    by = {}
    for d, v, k in rs:
        by.setdefault(d[:7], []).append((d, v, k))
    out = {}
    for m, q in by.items():
        own = [x for x in q if x[2] == kind]
        if own:
            out[m] = own[-1][1]
            continue
        day = [x for x in q if x[2] in ("D", "W")]
        if not day or (today and m >= today[:7]):
            continue
        few = FEW if day[0][2] == "D" else 3
        if kind == "M" and len(day) >= few:
            out[m] = sum(x[1] for x in day) / len(day)
        elif kind == "E" and int(day[-1][0][8:10]) >= 24:
            out[m] = day[-1][1]
    return out


LIMIT = 0.25                               # points two publishers may differ on average and still be one line
HOLE = 125                                 # days that may be missing where two publishers meet without a shared month


def room(level, limit=LIMIT):
    """how far apart two publishers may be: 0.25 points for yields up to 6%, the same share of the yield above that"""
    return limit * max(1.0, abs(level) / 6.0)


def pace(rs):
    """a year of "daily" closes that holds only one a week is marked weekly"""
    by = {}
    for x in rs:
        if x[2] == "D":
            by.setdefault(x[0][:4], []).append(x[0])
    slow = {y for y, q in by.items() if len(q) >= 5 and len(q) / (gap_days(q[0], q[-1]) + 1) < 0.35}
    return [[d, v, "W" if k == "D" and d[:4] in slow else k] for d, v, k in rs] if slow else rs


def misprints(rs):
    """Days a publisher clearly mistyped: a yield that leaps away and is back where it was within three days (one day: by
    more than 0.6 point and 15% of the yield; two or three days: by more than 1 point and a quarter of it), or a monthly average that more than doubles for one month and returns.  -> (clean, dropped)"""
    out, bad, i, n = [], [], 0, len(rs)
    while i < n:
        hit = 0
        for run in (1, 2, 3):
            j = i + run
            if not i or j >= n or (run > 1 and rs[i][2] not in ("D", "W")):
                break
            a, b = rs[i - 1][1], rs[j][1]
            mid_ = (a + b) / 2
            d = [x[1] - mid_ for x in rs[i:j]]
            day = rs[i][2] in ("D", "W")
            floor = (max(0.6, 0.15 * abs(mid_)) if run == 1 else max(1.0, 0.25 * abs(mid_))) if day else max(5.0, abs(mid_))
            if (min(d) > 0 or max(d) < 0) and min(abs(x) for x in d) > floor and abs(a - b) < 0.15 * min(abs(x) for x in d) and gap_days(rs[i - 1][0], rs[j][0]) <= (14 if day else 70):
                hit = run
                break
        if hit:
            bad += rs[i:i + hit]
            i += hit
        else:
            out.append(rs[i])
            i += 1
    return out, bad


def tail(rs, name, tv, today=None):
    """Daily closes put after an official yield.  A monthly official line hands over to them from their first day on; a daily
    one only where it has stopped.  Refused where the closes and the official numbers do not agree.
    -> (rows, used row or None, refused row or None)"""
    if not rs or not tv:
        return rs, None, None
    if rs[-1][2] in ("D", "W"):
        add, keep = [x for x in tv if x[0] > rs[-1][0]], rs
    else:
        add, first = tv, tv[0][0]
        keep = [x for x in rs if x[0][:7] < first[:7] or (x[0][:7] == first[:7] and x[0] < first)]
    if not add or not keep:
        return rs, None, None
    kind = "E" if rs[-1][2] == "E" else "M"
    a, b = monthly(rs, kind, today), monthly(tv, kind, today)
    both = sorted(set(a) & set(b))[-24:]
    if both:
        d = [b[m] - a[m] for m in both]
        chk = {"months": len(both), "gap": round(sum(d) / len(d), 3), "abs": round(sum(abs(x) for x in d) / len(d), 3)}
        good = chk["abs"] <= room(a[both[-1]])
    else:
        far = gap_days(rs[-1][0], add[0][0])
        chk = {"months": 0, "gap": round(add[0][1] - rs[-1][1], 3), "days": far}
        good = far <= HOLE and abs(chk["gap"]) <= 3 * room(rs[-1][1])
    row = {"src": name, "from": add[0][0], "to": add[-1][0], "kind": "D", "check": chk}
    return (keep + add, row, None) if good else (rs, None, dict(row, side="after"))


def join(parts, today=None):
    """One yield from several sources, best first: [(name, rows)].  The best source keeps all its days; the next one only adds
    the time before its first day and after its last.  It may join only when the two agree where they overlap: over the 24
    shared months nearest the join, the average gap is within `room`.
    -> (rows, [{"src", "from", "to", "kind", "check"}], [what was refused and why])"""
    out, used, refused = [], [], []
    for name, rs in parts:
        if not rs:
            continue
        if not out:
            out = list(rs)
            used.append({"src": name, "from": rs[0][0], "to": rs[-1][0], "kind": rs[-1][2], "check": None})
            continue
        for side in ("before", "after"):
            edge = out[0] if side == "before" else out[-1]
            if side == "before":
                add = [x for x in rs if (x[0][:7] < edge[0][:7] if "M" in (x[2], edge[2]) or "E" in (x[2], edge[2]) else x[0] < edge[0])]
            else:
                add = [x for x in rs if (x[0][:7] > edge[0][:7] if "M" in (x[2], edge[2]) or "E" in (x[2], edge[2]) else x[0] > edge[0])]
            if not add:
                continue
            kind = "E" if "E" in (edge[2], add[0][2]) else "M"
            a, b = monthly(out, kind, today), monthly(rs, kind, today)
            both = sorted(set(a) & set(b))
            both = both[:24] if side == "before" else both[-24:]
            if len(both) >= 3:
                d = [b[m] - a[m] for m in both]
                chk = {"months": len(both), "gap": round(sum(d) / len(d), 3), "abs": round(sum(abs(x) for x in d) / len(d), 3)}
                good = chk["abs"] <= room(edge[1])
            else:                                                  # no months to compare yet: the two ends must at least meet
                near = add[-1] if side == "before" else add[0]
                far = abs(gap_days(near[0], edge[0]))
                chk = {"months": len(both), "gap": round(near[1] - edge[1], 3), "days": far}
                good = far <= HOLE and abs(near[1] - edge[1]) <= 3 * room(edge[1])
            row = {"src": name, "from": add[0][0], "to": add[-1][0], "kind": add[0][2], "check": chk}
            if not good:
                refused.append(dict(row, side=side))
                continue
            out = add + out if side == "before" else out + add
            used.insert(0, row) if side == "before" else used.append(row)
    return out, used, refused


def combine(legs, weights, today=None):
    """A line from yields: sum of weight x yield, in percentage points, each point from numbers of one kind."""
    if any(not x for x in legs):
        return []
    n, out = len(legs), {}
    day = [{d: v for d, v, k in x if k in ("D", "W")} for x in legs]
    week = [{d for d, v, k in x if k == "W"} for x in legs]
    common = set(day[0])
    for q in day[1:]:
        common &= set(q)
    for d in common:
        out[d] = (sum(w * q[d] for w, q in zip(weights, day)), "W" if any(d in w for w in week) else "D")
    got = {}
    for d in common:
        got[d[:7]] = got.get(d[:7], 0) + 1
    ms = [{m: k for m, k in ((d[:7], k) for d, v, k in x)} for x in legs]
    months = set(ms[0])
    for q in ms[1:]:
        months &= set(q)
    avg, end = [monthly(x, "M", today) for x in legs], [monthly(x, "E", today) for x in legs]
    for m in months:
        if got.get(m):
            continue
        kinds = {q[m] for q in ms}
        use = "E" if "E" in kinds and "M" not in kinds else "M" if "M" in kinds and "E" not in kinds else None
        if use is None:                                            # an average and a month-end never meet
            continue
        side = end if use == "E" else avg
        if all(m in q for q in side):
            out[month_end(m) if use == "E" else mid(m)] = (sum(w * q[m] for w, q in zip(weights, side)), use)
    return [[d, round(out[d][0], 4), out[d][1]] for d in sorted(out)]


def spans(rs):
    """[[from, to, kind]]: how often the line is published, stretch by stretch"""
    out = []
    for d, _v, k in rs:
        if out and out[-1][2] == k and gap_days(out[-1][1], d) <= (400 if k in ("M", "E") else 60):
            out[-1][1] = d
        else:
            out.append([d, d, k])
    keep = [x for x in out if gap_days(x[0], x[1]) > 45 or x is out[-1]]
    merged = []
    for x in keep:
        if merged and merged[-1][2] == x[2] and gap_days(merged[-1][1], x[0]) <= 400:
            merged[-1][1] = x[1]
        else:
            merged.append(list(x))
    return merged


def at(rs, day, slack=45):
    """the last value on or before `day`, when it is not older than `slack` days"""
    lo, hi = 0, len(rs)
    while lo < hi:
        m = (lo + hi) // 2
        if rs[m][0] <= day:
            lo = m + 1
        else:
            hi = m
    if not lo or gap_days(rs[lo - 1][0], day) > slack:
        return None
    return rs[lo - 1][1]


WINDOWS = {"1W": 7, "1M": 30, "3M": 91, "6M": 182, "1Y": 365, "5Y": 1826}


def moves(rs):
    """change in percentage points over each window, from the line's own last day"""
    if not rs:
        return {}
    d, v, k = rs[-1]
    out = {}
    day = [x for x in rs if x[2] in ("D", "W")]
    for w, n in WINDOWS.items():
        if w == "1W" and (k in ("M", "E") or len(day) < 2 or gap_days(day[0][0], d) < 7):
            out[w] = None                                          # a monthly line has no week
            continue
        old = at(rs, add_days(d, -n), 12 if w == "1W" else 45)
        out[w] = None if old is None else round(v - old, 4)
    if k in ("D", "W") and len(rs) > 1 and rs[-2][2] == k and gap_days(rs[-2][0], d) <= (5 if k == "D" else 10):
        out["1D"] = round(v - rs[-2][1], 4) if k == "D" else None
    else:
        out["1D"] = None
    return out


def month_line(rs, today=None):
    """one value a month for the small charts: the month's average, the month-end where only that is published, and the newest
    reading for the month that is still running"""
    avg, end = monthly(rs, "M", today), monthly(rs, "E", today)
    out = {m: avg.get(m, end.get(m)) for m in set(avg) | set(end)}
    if rs:
        out[rs[-1][0][:7]] = out.get(rs[-1][0][:7]) if out.get(rs[-1][0][:7]) is not None else rs[-1][1]
    return [[m, round(v, 3)] for m, v in sorted(out.items()) if v is not None]


def rank(rs, today=None):
    """where the newest reading stands in the line's own monthly history: 0 = the lowest ever, 100 = the highest"""
    q = [v for _m, v in month_line(rs, today)]
    if len(q) < 36:
        return None
    v = rs[-1][1]
    return round(100.0 * (sum(1 for x in q if x < v) + 0.5 * sum(1 for x in q if x == v)) / len(q))


def below_zero(rs):
    """since when the line has been under zero (or above it): (True or False, day it crossed)"""
    if not rs:
        return None, None
    neg, start = rs[-1][1] < 0, rs[-1][0]
    for d, v, _k in reversed(rs):
        if (v < 0) != neg:
            break
        start = d
    return neg, start


def forward_3m(y_near, t_near, y_far, t_far):
    """the 3-month rate the curve prices between t_near and t_far years ahead (percent)"""
    a, b = (1 + y_near / 100.0) ** t_near, (1 + y_far / 100.0) ** t_far
    return ((b / a) ** (1.0 / (t_far - t_near)) - 1) * 100
