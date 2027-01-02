"""One rule for every kind of move: how often has this measure moved this much, this way, in its own past?

Pure arithmetic, no reading and no clock. A measure is a list of (day, value) with days as "YYYY-MM-DD", oldest first.
"""
from bisect import bisect_left, bisect_right
from math import log, sqrt

MONTH = 21                                    # trading days


def changes(vals, h, kind):
    """Change over h readings: 'pct' per cent, 'diff' plain difference, 'level' the reading itself."""
    if kind == "level":
        return [(i, v) for i, v in enumerate(vals) if v is not None]
    out = []
    for i in range(h, len(vals)):
        a, b = vals[i - h], vals[i]
        if a is None or b is None or (kind == "pct" and a <= 0):
            continue
        out.append((i, (b / a - 1) * 100 if kind == "pct" else b - a))
    return out


def rarity(ch, i_at, mid=0.0):
    """The change at reading i_at against all others on the same side: (one in how many, others as large, last one before it).

    Counts every other reading of the record, before and after, so an old move is judged by the same record as a new one."""
    x = next((c for i, c in ch if i == i_at), None)
    if x is None or x == mid:
        return None
    up = x > mid
    big = [i for i, c in ch if i != i_at and (c >= x if up else c <= x)]
    before = [i for i in big if i < i_at]
    return {"x": x, "up": up, "n": len(ch), "as_big": len(big), "one_in": len(ch) / (len(big) + 1), "last": max(before) if before else None}


def apart(idx, gap):
    """Events that stand at least `gap` readings apart: a stretch of wild days is one event."""
    out = []
    for i in sorted(idx):
        if not out or i - out[-1] >= gap:
            out.append(i)
    return out


def median(v):
    s = sorted(v)
    n = len(s)
    return (s[n // 2] if n % 2 else (s[n // 2 - 1] + s[n // 2]) / 2) if n else None


class After:
    """What the S&P 500 did over the month after given days, beside any month of the same years."""

    def __init__(self, spx, ahead=MONTH):
        self.d, self.ahead = [r[0] for r in spx], ahead
        v = [r[1] for r in spx]
        self.f = [(v[i + ahead] / v[i] - 1) * 100 if i + ahead < len(v) else None for i in range(len(v))]

    def of(self, days):
        """days: event dates. None when there are fewer than 8 to go by."""
        at, got = [], []
        for d in days:
            i = bisect_right(self.d, d) - 1                 # the last close on or before that day
            if i >= 0 and self.f[i] is not None and (not at or i - at[-1] >= self.ahead):
                at.append(i)
                got.append(self.f[i])
        if len(got) < 8:
            return {"n": len(got)}
        base = [x for x in self.f[at[0]:] if x is not None]
        m, b = sum(got) / len(got), sum(base) / len(base)
        sd = sqrt(sum((x - b) ** 2 for x in base) / len(base)) or 1
        t = (m - b) / (sd / sqrt(len(got)))
        half = len(got) // 2
        one, two = sum(got[:half]) / half - b, sum(got[half:]) / (len(got) - half) - b
        # Called a pattern only when it is large, and the same way round in the early and in the late half.
        holds = len(got) >= 20 and abs(t) >= 2.6 and one * two > 0
        return {"n": len(got), "med": round(median(got), 1), "up": round(100 * sum(x > 0 for x in got) / len(got)), "any_med": round(median(base), 1), "any_up": round(100 * sum(x > 0 for x in base) / len(base)), "holds": holds, "since": self.d[at[0]][:4]}


def like_it(ch, r, want=20, gap=MONTH):
    """Readings at least as extreme as this one, or the most extreme ones until about `want` separate events are there."""
    side = sorted(((c, i) for i, c in ch if (c > 0) == r["up"]), reverse=r["up"])
    take = [i for c, i in side if (c >= r["x"] if r["up"] else c <= r["x"])]
    k = len(take)
    top = max(1, int(len(ch) * 0.02))                       # never softer than the wildest fiftieth of its days
    while len(apart(take, gap)) < want and k < min(len(side), top):
        take.append(side[k][1])
        k += 1
    return apart(take, gap)


def find(spec, rows, last_days, after, spark=60):
    """Every rare move of one measure that ended on one of the last days. spec: id, kind, horizons [(h, words)], bar."""
    days, vals = [r[0] for r in rows], [r[1] for r in rows]
    if len(vals) < spec.get("least", 250):
        return []
    lo = bisect_left(days, last_days[0])
    hs = [(h, w, changes(vals, h, spec["kind"])) for h, w in spec["horizons"]]
    order = [sorted(c for _, c in ch) for _, _, ch in hs]
    at = [dict(ch) for _, _, ch in hs]

    def quick(j, i):
        """Is it worth the long look? The count from the sorted record."""
        x = at[j].get(i)
        if x is None:
            return False
        big = len(order[j]) - bisect_left(order[j], x) if x > spec.get("mid", 0.0) else bisect_right(order[j], x)
        return len(order[j]) / max(big, 1) / len(hs) >= spec["bar"]
    got = []
    for i in range(lo, len(vals)):
        best = None
        for j, (h, w, ch) in enumerate(hs):
            r = rarity(ch, i, spec.get("mid", 0.0)) if quick(j, i) else None
            # Looking at several spans at once finds more by luck alone: the rarity is cut by their number.
            if r and r["n"] >= spec.get("least", 250) and (best is None or r["one_in"] > best[0]["one_in"]):
                best = (r, h, w, ch)
        if not best or best[0]["one_in"] / len(hs) < spec["bar"] or abs(best[0]["x"]) < spec.get("floor", 0):
            continue
        r, h, w, ch = best
        ev = like_it(ch, r)
        got.append({"id": spec["id"], "day": days[i], "h": h, "span": w, "x": r["x"], "v": vals[i], "up": r["up"], "n": r["n"], "one_in": r["one_in"] / len(hs), "as_big": r["as_big"],
                    "last": days[r["last"]] if r["last"] is not None else None, "from": days[0], "spark": [round(x, 6) if x is not None else None for x in vals[max(0, i - spark + 1):i + 1]],
                    "after": after.of([days[j] for j in ev if days[j] < days[i]]) if after else None})
    return got


def records(spec, rows, last_day, after, per_year, years=3, quiet=0.25, spark=120):
    """The first time in a quarter that a measure stands higher, or lower, than in at least the three years before."""
    days, vals = [r[0] for r in rows], [r[1] for r in rows]
    need, still, out = int(years * per_year), max(1, int(quiet * per_year)), []
    if len(vals) < need + still:
        return []
    for up in (True, False):
        hit, st = [], []                                    # st: readings no later one has beaten yet, so the last higher one is on top
        for i, v in enumerate(vals):
            while st and (vals[st[-1]] < v if up else vals[st[-1]] > v):
                st.pop()
            back = st[-1] if st else None                   # the last reading at least as far out
            st.append(i)
            if i >= need and (back is None or i - back >= need):
                hit.append((i, back))
        first = [h for k, h in enumerate(hit) if not k or h[0] - hit[k - 1][0] >= still]
        for i, back in first:
            if days[i] >= last_day:
                n = i - back if back is not None else i + 1
                out.append({"id": spec["id"], "day": days[i], "h": 0, "span": "record", "x": vals[i], "v": vals[i], "up": up, "n": len(vals), "one_in": n, "as_big": 0, "last": days[back] if back is not None else None, "from": days[0],
                            "spark": [round(x, 6) for x in vals[max(0, i - spark + 1):i + 1]], "after": after.of([days[j] for j, _ in first if j < i]) if after else None})
    return out


def thin(moves, each):
    """One card per measure: its rarest move of a run of days, dated by the last day it was still that rare. Then a cap per kind and
    day, rarest first: few cards that mean something beat many."""
    one = {}
    for m in sorted(moves, key=lambda m: m["day"]):
        o = one.get(m["id"])
        if o and "record" in (o["span"], m["span"]) and o["span"] != m["span"] and o["up"] == m["up"]:
            m = m if m["span"] == "record" else o            # a new high says more than the day that made it
        if o and o["up"] == m["up"]:
            m = dict(m if m["one_in"] >= o["one_in"] else o, day=m["day"] if m["one_in"] >= o["one_in"] else o["day"])
        one[m["id"]] = m
    out, cnt = [], {}
    for m in sorted(one.values(), key=lambda m: -m["one_in"]):
        k = (m["day"], m["grp"])
        cnt[k] = cnt.get(k, 0) + 1
        if cnt[k] <= each.get(m["grp"], 4):
            out.append(m)
    return out


def score(m):
    """Order within a day. A long record says more than a short one with the same count."""
    return log(m["one_in"]) + 0.15 * log(max(m["n"], 1) / 250)
