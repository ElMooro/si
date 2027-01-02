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

import numpy as np

SMALL, BIG, SURE = .0005, .03, 3.0        # a step worth taking out, one judged alone, how much likelier (natural log) one reading must be
NEAR = 20                                 # sessions looked at on either side of a large jump
LEAST, CLEAR, LEAP = 10, 9.0, .002        # a change of level with no event behind it: sessions on each side, times its noise, size
MANY = 12                                 # so many payouts off in one direction are no chance
JUMPY = 6                                 # so many large jumps, up and down, with no event behind them
MIX = 1 / 3                               # small steps that go both ways more evenly than this are judged as one group


def ratio(rows, other):
    """[(day, own close, other close, ln other/own)] on the days both have"""
    return [(d, v, other[d], math.log(other[d] / v)) for d, v in rows if v and v > 0 and other.get(d)]


def _split(L, a, b, cuts):
    """further breaks inside L[a:b]: where the mean level changes for good, by more than its noise can explain"""
    n = b - a
    if n < 2 * LEAST:
        return
    x = np.asarray(L[a:b])
    c = np.concatenate([[0.0], np.cumsum(x)])
    k = np.arange(LEAST, n - LEAST + 1)
    d = (c[n] - c[k]) / (n - k) - c[k] / k
    q = np.abs(np.diff(x))
    sd = max(1e-5, 1.0484 * float(np.median(q)), .7 * float(np.sqrt(np.mean(np.minimum(q, 6 * np.median(q) + 1e-5) ** 2))))
    t = np.abs(d) / (sd * np.sqrt(1 / k + 1 / (n - k)))
    i = int(np.argmax(t))
    if t[i] > CLEAR and abs(d[i]) > LEAP:
        m = a + int(k[i])
        # the change sits on the day whose own jump comes nearest to it
        m = min(range(max(a + 1, m - 3), min(b, m + 4)), key=lambda j: abs(L[j] - L[j - 1] - d[i]))
        cuts.add(m)
        _split(L, a, m, cuts)
        _split(L, m, b, cuts)


def steps(z, events):
    """[(index in z, size)]: the ratio is taken as flat between breaks (days with an event of the second source, large jumps that last, and any other
    lasting change of level), so a step is the difference of two mean levels, rounding of single closes averages out, and all steps add up to the
    whole gap"""
    n, L = len(z), [x[3] for x in z]
    jump = [0.0] + [L[i] - L[i - 1] for i in range(1, n)]
    noise = median(abs(x) for x in jump)
    cuts = set()
    big = [i for i in range(1, n) if abs(jump[i]) > BIG]
    for j, i in enumerate(big):                       # a print that is gone within two sessions is no change of level
        lo, hi = max(big[j - 1] if j else 0, i - NEAR), min(big[j + 1] if j + 1 < len(big) else n, i + NEAR)
        if i - lo >= 3 and hi - i >= 3 or (i - lo >= 3 or i < 3) and i + 2 < n and abs(L[i + 2] - L[i - 1]) > .7 * abs(jump[i]):
            cuts.add(i)
        elif abs(jump[i]) > 2 * BIG:                  # gone again soon, but too large to be a print: both ways are judged, so a false fall of a few days goes too
            cuts.add(i)
    for i in range(1, n):
        if z[i][0] in events and not any(j in cuts for j in range(i - 3, i + 4)):
            k = max(range(max(1, i - 2), min(n, i + 3)), key=lambda j: abs(jump[j]) + (1e-9 if j == i else 0))
            cuts.add(k if abs(jump[k]) > 4 * noise + .001 and abs(jump[i]) < .3 * abs(jump[k]) else i)
    for a, b in zip([0, *sorted(cuts)], [*sorted(cuts), n]):
        _split(L, a, b, cuts)
    cuts = sorted(cuts)
    edge = [0, *cuts, n]
    level = [median(L[a:b]) if b - a < 5 else sum(sorted(L[a:b])[(b - a) // 10:(b - a) - (b - a) // 10]) / ((b - a) - 2 * ((b - a) // 10)) for a, b in zip(edge, edge[1:])]
    return [(k, level[j + 1] - level[j]) for j, k in enumerate(cuts)]


def usual(z, market):
    """an ordinary day's distance from the market, in natural logs (robust)"""
    x = sorted(abs(math.log(b[2] / a[2]) - market.get(b[0], 0.0)) for a, b in zip(z, z[1:]))
    return max(.002, 1.4826 * x[len(x) // 2]) if x else .02


def tail(x, w):
    """how unlikely a day this far from the market is; heavy tails: a day can be ten times the usual one"""
    return 2.5 * math.log(1 + (x / w) ** 2 / 4)


def judge(z, st, events, market, pay=None):
    """each step with its verdict: 'own' = the stored line is wrong there, 'other' = the second source is, 'open' = neither can be shown"""
    if not st:
        return []
    sd, out, kinds = usual(z, market), [], {}
    for k, s in st:
        d = z[k][0]
        m = market.get(d, 0.0)
        own, oth = math.log(z[k][1] / z[k - 1][1]) - m, math.log(z[k][2] / z[k - 1][2]) - m
        w = max(sd, .5 * abs(m))
        r = {"d": d, "s": s, "k": k, "own": own, "oth": oth, "lead": tail(own, w) - tail(oth, w), "ev": near(z, k, events)}
        out.append(r)
        if abs(s) < BIG:
            kinds.setdefault(bool(r["ev"]), []).append(r)
    for g in kinds.values():
        settle(g, sd)
    missing(out, pay)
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
    loose = [r["s"] > 0 for r in out if abs(r["s"]) >= BIG and not r["ev"] and r["say"] != "own"]
    if len(loose) >= JUMPY and len(set(loose)) == 2:
        for r in out:
            if r["say"] == "own":
                r["say"], r["why"] = "open", "jumps about"
    return out


def missing(out, pay):
    """the stored line leaves listed payouts out altogether: each step is the whole payout of its day.  Not a question of which size is right, so the
    market's moves only have to not speak against it"""
    g = [r for r in out if r["ev"] and r["s"] > 0 and pay and pay.get(r["d"], 0) > .0005]
    whole = [r for r in g if .85 < r["s"] / pay[r["d"]] < 1.15]
    if len(whole) >= 4 and len(whole) >= .7 * len(g) and sum(r["lead"] for r in {r.get("of", id(r)): r for r in whole}.values()) > -SURE:
        for r in whole:
            r["lead"] = max(r["lead"], SURE + .001)


def near(z, k, events):
    """the events of the second source on the step's day, or within two sessions of it"""
    return sorted(events.get(z[k][0], ())) or sorted({e for j in range(max(0, k - 2), min(len(z), k + 3)) for e in events.get(z[j][0], ())})


def say(r):
    return "own" if r["lead"] > SURE else "other" if r["lead"] < -SURE else "open"


def settle(g, sd):
    """small steps of one kind are judged together; when they go both ways they are noise on the same line and are judged (and taken out) as one,
    so that picking the ups or the downs alone can never move a line"""
    up, dn = sum(r["s"] for r in g if r["s"] > 0), -sum(r["s"] for r in g if r["s"] < 0)
    one = min(up, dn) > MIX * max(up, dn)
    if one and abs(up - dn) < MIX * (up + dn):
        for r in g:
            r["lead"], r["of"], r["mix"] = 0.0, len(g), True
        return
    for part in ([g] if one else [[r for r in g if r["s"] > 0], [r for r in g if r["s"] <= 0]]):
        lead = sum(r["own"] ** 2 - r["oth"] ** 2 for r in part if abs(r["own"]) < 8 * sd) / (2 * sd * sd)
        if not one and len(part) >= MANY and 0 < lead <= SURE and part[0]["ev"]:
            lead = SURE + .001      # a dozen listed payouts, all off in one direction, and the market's moves side with the payout list as well
        for r in part:
            r["lead"], r["of"], r["mix"] = lead, len(part), one


def monthly(m, line, events, market, sure=None, end=None, pay=None):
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
    missing([r for r in out if "say" not in r], pay)
    for r in out:
        r.setdefault("say", say(r))
    return second_look(out)


def worth(js, floor=.01):
    """the steps to take out of the stored line: [(day, size)], or [] when together they would move it by less than one part in a hundred"""
    st = [(r["d"], r["s"]) for r in js if r["say"] == "own"]
    gross, net = sum(abs(s) for _, s in st), abs(sum(s for _, s in st))
    big = any(abs(s) >= BIG for _, s in st)
    return sorted(st) if big or net >= floor or gross >= 3 * floor else []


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
