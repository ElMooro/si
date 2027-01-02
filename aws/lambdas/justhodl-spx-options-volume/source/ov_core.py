"""What huge options volume on the S&P 500 says, worked out the same way on every day since 2003. Pure: no network.

A day's volume is held against its own recent normal (the middle of the 60 sessions before it), and that against what such a day usually brings:
monthly expiry Fridays, the last session of a month or quarter, half days and the day after a holiday trade more or less by the calendar alone.
"Huge" = among the top 4 in 100 of the two years before it and at least a quarter above normal. Only earlier days are ever used."""
import bisect
import datetime as dt
import math

NORMAL, LOOK, TOP, LEAST = 60, 504, 0.96, 1.25
KINDS = [("down_puts", "S&P 500 down, puts heavy"), ("down_calls", "S&P 500 down, calls heavy"), ("up_puts", "S&P 500 up, puts heavy"), ("up_calls", "S&P 500 up, calls heavy")]


def mid(v):
    s = sorted(v)
    n = len(s)
    return None if not n else s[n // 2] if n % 2 else (s[n // 2 - 1] + s[n // 2]) / 2


def third_friday(y, m):
    d = dt.date(y, m, 15)
    return d + dt.timedelta((4 - d.weekday()) % 7)


def calendar_kind(days, i, last=None):
    """what the calendar alone makes of a session: 'expiry', 'quarter', 'month', 'eve' (day before a holiday), 'plain'. For the newest day the next
    session isn't known from the list: last = the next trading day if it is given"""
    d = dt.date.fromisoformat(days[i])
    nxt = dt.date.fromisoformat(days[i + 1]) if i + 1 < len(days) else last
    if nxt and nxt <= d:                                       # the older series ends here
        nxt = None
    f = third_friday(d.year, d.month)
    if d == f or (d == f - dt.timedelta(1) and nxt and nxt > f):
        return "expiry"
    if nxt is None:
        nxt = d + dt.timedelta(3 if d.weekday() == 4 else 1)
    if nxt.month != d.month:
        return "quarter" if d.month % 3 == 0 else "month"
    if (nxt - d).days > (3 if d.weekday() == 4 else 1):
        return "eve"
    return "plain"


def measure(rows, closes, seam=None):
    """rows = [[day, calls, puts, series id]] in order; closes = {day: S&P 500 close} -> one dict a day, from the day a normal exists.
    The normal never crosses from one source's series into another. seam = the day the second series takes over: its earlier days only serve as its past"""
    days = [r[0] for r in rows]
    out, past = [], {}
    hist, order = [], []                                       # the two years of adjusted ratios before today, sorted, and in day order
    px = sorted(closes)
    at = {d: i for i, d in enumerate(px)}
    for i, (d, c, p, src) in enumerate(rows):
        back = [r for r in rows[max(0, i - NORMAL):i] if r[3] == src]
        v = c + p
        if len(back) < NORMAL or not v or d not in at or at[d] == 0 or (seam and src == 's' and d < seam):
            continue
        x = v / mid([r[1] + r[2] for r in back])
        k = calendar_kind(days, i)
        usual = past.get(k, [])[-24 if k != "plain" else -250:]
        m = mid(usual) if len(usual) >= 6 and k != "plain" else 1.0
        adj = x / m
        share, norm = p / v, mid([r[2] / (r[1] + r[2]) for r in back])
        place = bisect.bisect_right(hist, adj) / len(hist) if len(hist) >= 250 else None
        move = (closes[d] / closes[px[at[d] - 1]] - 1) * 100
        huge = place is not None and place >= TOP and adj >= LEAST
        out.append({"d": d, "v": v, "c": c, "p": p, "x": round(x, 3), "k": k, "adj": round(adj, 3), "place": None if place is None else round(place * 100, 1), "share": round(share, 4), "norm": round(norm, 4),
                    "move": round(move, 2), "huge": huge, "kind": ("down" if move < 0 else "up") + "_" + ("puts" if share > norm else "calls")})
        past.setdefault(k, []).append(x)
        bisect.insort(hist, adj)
        order.append(adj)
        if len(order) > LOOK:
            hist.pop(bisect.bisect_left(hist, order.pop(0)))
    return out


def after(closes, d, h, px=None, at=None):
    i = at[d]
    return None if i + h >= len(px) else (closes[px[i + h]] / closes[d] - 1) * 100


def deepest(closes, d, h, px, at):
    i = at[d]
    return None if i + h >= len(px) else (min(closes[q] for q in px[i + 1:i + h + 1]) / closes[d] - 1) * 100


def mean(v):
    return sum(v) / len(v) if v else None


def study(M, closes, a="0000", b="9999", copp=None, want=None):
    """every kind of huge day against any other day: days close together (ten sessions) count as one event, the first of them"""
    px = sorted(closes)
    at = {d: i for i, d in enumerate(px)}
    S = [m for m in M if a <= m["d"] <= b and m["place"] is not None and (copp is None or want is None or copp(m["d"]) == want)]
    base = {h: [x for x in (after(closes, m["d"], h, px, at) for m in S) if x is not None] for h in (5, 21, 63, 126)}
    low = [x for x in (deepest(closes, m["d"], 63, px, at) for m in S) if x is not None]
    out = {"any": {"n": len(S), **{"r%d" % h: round(mean(v), 2) if v else None for h, v in base.items()}, "up63": share(base[63]), "fall": round(mean(low), 1) if low else None, "fell10": under(low)}}
    for k in ["all"] + [k for k, _ in KINDS]:
        ev, last = [], -99
        for m in S:
            if m["huge"] and (k == "all" or m["kind"] == k):
                if at[m["d"]] - last > 10:
                    ev.append(m["d"])
                last = at[m["d"]]
        row = {"n": len(ev)}
        for h, v in base.items():
            x = [q for q in (after(closes, d, h, px, at) for d in ev) if q is not None]
            row["r%d" % h] = round(mean(x), 2) if x else None
            if len(x) >= 8:
                mu, sd = mean(v), math.sqrt(mean([(q - mean(x)) ** 2 for q in x]) * len(x) / (len(x) - 1))
                row["t%d" % h] = round((mean(x) - mu) / (sd / math.sqrt(len(x))), 1) if sd else None
        x = [q for q in (after(closes, d, 63, px, at) for d in ev) if q is not None]
        y = [q for q in (deepest(closes, d, 63, px, at) for d in ev) if q is not None]
        row.update(up63=share(x), fall=round(mean(y), 1) if y else None, fell10=under(y), last=ev[-1] if ev else None)
        out[k] = row
    return out


def share(v):
    return round(100 * sum(x > 0 for x in v) / len(v)) if v else None


def under(v):
    return round(100 * sum(x <= -10 for x in v) / len(v)) if v else None


def verdict(early, late, h=63):
    """does this kind of spike mean anything? Only when both halves lean the same way and both by more than chance (t of 2)"""
    a, b = early.get("t%d" % h), late.get("t%d" % h)
    if a is None or b is None:
        return "few"
    return "up" if a >= 2 and b >= 2 else "down" if a <= -2 and b <= -2 else "no"


def matched(M, closes, kind="down_puts", near=20):
    """A huge day with the S&P 500 down comes in rough markets anyway. Each such event against the 20 days with ordinary volume that had the most alike
    move and the most alike swings in the month before: how many of 100 fell another 10% within three months. Returns (events, after them, after their twins)"""
    px = sorted(closes)
    at = {d: i for i, d in enumerate(px)}
    day = [None] + [closes[b] / closes[a] - 1 for a, b in zip(px, px[1:])]

    def swings(d):
        r = day[max(1, at[d] - 20):at[d] + 1]
        m = mean(r)
        return math.sqrt(mean([(x - m) ** 2 for x in r]) * 252) * 100
    low = {m["d"]: deepest(closes, m["d"], 63, px, at) for m in M if m["place"] is not None}
    sign = -1 if kind.startswith("down") else 1
    calm = [(m["move"], swings(m["d"]), low[m["d"]] <= -10) for m in M if low.get(m["d"]) is not None and not m["huge"] and m["move"] * sign > 0]
    ev, last = [], -99
    for m in M:
        if m["huge"] and m["kind"] == kind:
            if at[m["d"]] - last > 10 and low.get(m["d"]) is not None:
                ev.append(m)
            last = at[m["d"]]
    if len(ev) < 15 or len(calm) < 200:
        return None
    twin = []
    for m in ev:
        v = swings(m["d"])
        twin += [q[2] for q in sorted(calm, key=lambda q: abs(q[0] - m["move"]) + abs(q[1] - v) / 8)[:near]]
    return {"n": len(ev), "after": round(100 * sum(low[m["d"]] <= -10 for m in ev) / len(ev)), "twins": round(100 * sum(twin) / len(twin))}
