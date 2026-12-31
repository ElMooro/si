"""Does a stored price history count every payout once?  (pure, no I/O)

The outside provider's ready-made dividend-adjusted closes go wrong in a few known ways: payouts before a later split are not scaled to today's
shares, a spin-off or a special payout is counted twice or not at all, another company's payouts are credited, or one day is doubled.  Each of
them is a STEP in the ratio between the stored line and a second source's line; everything else (another closing print, a rounding) comes and
goes.  So the steps are found, and each is judged before anything is changed: on a payout or spin-off day a holder's true return is an ordinary
day's return, so the line whose own move that day stands far from the market's is the wrong one.  Small payouts are judged together, a kind at a
time.  Only steps on which the stored line is the wrong one are taken out; the stored line's own move is kept on every other day."""
import math
from datetime import date
from statistics import median

SMALL, BIG, SURE = .0005, .03, 3.0        # a step worth taking out, one judged alone, how much likelier (natural log) one reading must be
NEAR, FAR = 5, 20                         # sessions looked at on either side of a step: on a day with an event, on any other
JUMPY = 6                                 # so many large jumps, up and down, with no event behind them
MIX = 1 / 3                               # small steps that go both ways more evenly than this are judged as one group


def ratio(rows, other):
    """[(day, own close, other close, ln other/own)] on the days both have"""
    return [(d, v, other[d], math.log(other[d] / v)) for d, v in rows if v and v > 0 and other.get(d)]


def steps(z, events):
    """[(index in z, size)] of lasting steps: on days with an event of the second source, and wherever the ratio jumps and stays"""
    n, L, out, last = len(z), [x[3] for x in z], [], -99
    cand = []
    for i in range(1, n):
        e = abs(L[i] - L[i - 1])
        if z[i][0] in events or e > .003:
            cand.append((0 if z[i][0] in events else 1, i))
    took = set()
    for _, i in sorted(cand):
        if any(abs(i - k) <= NEAR for k in took):
            continue
        far = NEAR if z[i][0] in events else FAR      # with no event behind it a step has to last a month: a bad print does not
        a, b = L[max(0, i - far):i], L[i:i + far]
        if len(a) < 2 or not b:
            continue
        s = median(b) - median(a)
        if abs(s) < SMALL:
            continue
        # where exactly: the day whose own jump comes nearest to the step
        k = min(range(max(1, i - 3), min(n, i + 4)), key=lambda j: abs(L[j] - L[j - 1] - s))
        if abs(L[k] - L[k - 1] - s) > max(.5 * abs(s), .002):
            continue
        took.add(i)
        out.append((k, s))
    return sorted(out)


def usual(z, market):
    """an ordinary day's distance from the market, in natural logs (robust)"""
    x = sorted(abs(math.log(b[2] / a[2]) - market.get(b[0], 0.0)) for a, b in zip(z, z[1:]))
    return max(.002, 1.4826 * x[len(x) // 2]) if x else .02


def tail(x, w):
    """how unlikely a day this far from the market is; heavy tails: a day can be ten times the usual one"""
    return 2.5 * math.log(1 + (x / w) ** 2 / 4)


def judge(z, st, events, market):
    """each step with its verdict: 'own' = the stored line is wrong there, 'other' = the second source is, 'open' = neither can be shown"""
    if not st:
        return []
    sd, out, kinds = usual(z, market), [], {}
    for k, s in st:
        d = z[k][0]
        m = market.get(d, 0.0)
        own, oth = math.log(z[k][1] / z[k - 1][1]) - m, math.log(z[k][2] / z[k - 1][2]) - m
        w = max(sd, .5 * abs(m))
        r = {"d": d, "s": s, "k": k, "own": own, "oth": oth, "lead": tail(own, w) - tail(oth, w), "ev": sorted(events.get(d, ()))}
        out.append(r)
        if abs(s) < BIG:
            kinds.setdefault(bool(r["ev"]), []).append(r)
    for g in kinds.values():
        settle(g, sd)
    for r in out:
        r["say"] = say(r)
    return second_look(out)


def second_look(out):
    """what a single step can't show: large steps of one kind and one direction are weighed together; one payout credited on two different days is no
    fault in the level; and a line that jumps about with no event behind it is not the same print, so it is left alone"""
    kinds = {}
    for r in out:
        if abs(r["s"]) >= BIG and r["say"] == "open":
            kinds.setdefault((bool(r["ev"]), r["s"] > 0), []).append(r)
    for g in kinds.values():
        t = sum(r["lead"] for r in g)
        if len(g) >= 3 and abs(t) > SURE:
            for r in g:
                r["say"], r["lead"] = "own" if t > 0 else "other", t
    for r in out:
        if r["say"] == "own" and abs(r["s"]) >= .02:
            for q in out:
                if q["say"] != "own" and q["s"] * r["s"] < 0 and abs(abs(q["s"] / r["s"]) - 1) < .25 and abs((date.fromisoformat(q["d"]) - date.fromisoformat(r["d"])).days) < 400:
                    r["say"], r["why"] = "open", "same payout, another day"
                    break
    if sum(abs(r["s"]) >= BIG and not r["ev"] for r in out) >= JUMPY and len({r["s"] > 0 for r in out if abs(r["s"]) >= BIG and not r["ev"]}) == 2:
        for r in out:
            if r["say"] == "own":
                r["say"], r["why"] = "open", "jumps about"
    return out


def say(r):
    return "own" if r["lead"] > SURE else "other" if r["lead"] < -SURE else "open"


def settle(g, sd):
    """small steps of one kind are judged together; when they go both ways they are noise on the same line and are judged (and taken out) as one,
    so that picking the ups or the downs alone can never move a line"""
    up, dn = sum(r["s"] for r in g if r["s"] > 0), -sum(r["s"] for r in g if r["s"] < 0)
    one = min(up, dn) > MIX * max(up, dn)
    for part in ([g] if one else [[r for r in g if r["s"] > 0], [r for r in g if r["s"] <= 0]]):
        lead = sum(r["own"] ** 2 - r["oth"] ** 2 for r in part if abs(r["own"]) < 8 * sd) / (2 * sd * sd)
        for r in part:
            r["lead"], r["of"], r["mix"] = lead, len(part), one


def monthly(m, line, events, market, sure=None, end=None):
    """the same for a store that keeps month ends only: m = [(last day of the month, close)], line = {day: second source}.  sure = {month: (verdict, size)}
    of a store that holds the same line day by day and was judged there; end = the day the newest stored close is from (its month may still have been
    running), without it the newest month is left out"""
    days = sorted(line)
    if len(m) < 6 or len(days) < 60:
        return []
    mv = {b: math.log(line[b] / line[a]) - market.get(b, 0.0) for a, b in zip(days, days[1:])}
    x = sorted(abs(v) for v in mv.values())
    sd = max(.002, 1.4826 * x[len(x) // 2])
    pos, out, kinds = {}, [], {}
    last = {}
    for d in days:
        if not end or d <= end:
            last[d[:7]] = d
    if not end or end > days[-1]:
        m = m[:-1]
    pts = [(a[:7], last[a[:7]], v) for a, v in m if a[:7] in last and v and v > 0]
    for i, d in enumerate(days):
        pos[d] = i
    e = [abs(math.log(line[b[1]] / b[2]) - math.log(line[a[1]] / a[2])) for a, b in zip(pts, pts[1:])]
    if sum(x < .006 for x in e) < .6 * len(e):
        return "other company"
    for (_, d0, v0), (ym, d1, v1) in zip(pts, pts[1:]):
        s = math.log(line[d1] / v1) - math.log(line[d0] / v0)
        if abs(s) < SMALL or pos[d1] - pos[d0] > 24:
            continue
        inside = days[pos[d0] + 1:pos[d1] + 1]
        ev = [d for d in inside if events.get(d)]
        r = {"d": inside[-1], "ym": ym, "s": s, "ev": sorted({e for d in ev for e in events[d]})}
        if sure and ym in sure and abs(sure[ym][1] - s) < max(.003, .2 * abs(s)):
            r["lead"], r["say"] = 0.0, sure[ym][0]
            r["d"] = max(ev, key=lambda d: abs(mv[d])) if ev else inside[-1]
            out.append(r)
            continue
        if ev:                      # the step sits on the event's day
            d = max(ev, key=lambda d: ("spinoffdividend" in events[d] or "split" in events[d], abs(mv[d])))
        else:                       # no event: the day on which the second source made that very move, if it did
            d = min(inside, key=lambda d: abs(mv[d] - s))
        w = max(sd, .5 * abs(market.get(d, 0.0)))
        r.update(d=d, own=mv[d] - s, oth=mv[d], lead=tail(mv[d] - s, w) - tail(mv[d], w))
        if not ev and abs(s) >= BIG and abs(mv[d] - s) > max(.25 * abs(s), 2 * sd):
            # no such move in the second source: only the stored line made it (or, half way, neither can be shown)
            r["lead"] = tail(s, sd) if abs(mv[d] - s) > .7 * abs(s) else 0.0
            r["d"] = inside[len(inside) // 2]
        out.append(r)
        if abs(s) < BIG and ev:
            kinds.setdefault(True, []).append(r)
        elif abs(s) < BIG:
            r["lead"] = 0.0
    for g in kinds.values():
        settle(g, sd)
    for r in out:
        r.setdefault("say", say(r))
    return second_look(out)


def worth(js, floor=.01):
    """the steps to take out of the stored line: [(day, size)], or [] when together they would move it by less than one part in a hundred"""
    st = [(r["d"], r["s"]) for r in js if r["say"] == "own"]
    gross, net = sum(abs(s) for _, s in st), abs(sum(s for _, s in st))
    big = any(abs(s) >= BIG for _, s in st)
    return sorted(st) if big or (net >= floor and net >= MIX * gross) else []


def put_right(rows, st):
    """rows with the steps taken out: before a step's day everything is scaled by exp(-size), so its own move stays on every other day and the newest
    close is untouched.  rows = [[day, close, ...]]"""
    out, k, f = [], len(st) - 1, 0.0
    for r in reversed(rows):
        while k >= 0 and r[0] < st[k][0]:
            f -= st[k][1]
            k -= 1
        out.append([r[0], r[1] * math.exp(f), *r[2:]] if f else list(r))
    return out[::-1]


def same_company(z):
    """the two lines are one security: most days move alike"""
    e = [abs(b[3] - a[3]) for a, b in zip(z, z[1:])]
    return len(e) > 60 and sum(x < .004 for x in e) >= .6 * len(e)
