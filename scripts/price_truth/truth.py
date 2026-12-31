"""Does a stored price history count every payout once?  (pure, no I/O)

The outside provider's ready-made dividend-adjusted closes go wrong in a few known ways: payouts before a later split are not scaled to today's
shares, a spin-off or a special payout is counted twice or not at all, another company's payouts are credited, or one day is doubled.  Each of
them is a STEP in the ratio between the stored line and a second source's line; everything else (another closing print, a rounding) comes and
goes.  So the steps are found, and each is judged before anything is changed: on a payout or spin-off day a holder's true return is an ordinary
day's return, so the line whose own move that day stands far from the market's is the wrong one.  Small payouts are judged together, a kind at a
time.  Only steps on which the stored line is the wrong one are taken out; the stored line's own move is kept on every other day."""
import math
from statistics import median

SMALL, BIG, SURE = .0005, .03, 3.0        # a step worth taking out, one judged alone, how much likelier (natural log) one reading must be
NEAR = 5                                  # sessions on either side of a step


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
        a, b = L[max(0, i - NEAR):i], L[i:i + NEAR]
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


def judge(z, st, events, market):
    """each step with its verdict: 'own' = the stored line is wrong there, 'other' = the second source is, 'open' = neither can be shown"""
    if not st:
        return []
    sd, out, groups = usual(z, market), [], {}
    for k, s in st:
        d = z[k][0]
        m = market.get(d, 0.0)
        own, oth = math.log(z[k][1] / z[k - 1][1]) - m, math.log(z[k][2] / z[k - 1][2]) - m
        w = max(sd, .5 * abs(m))
        # heavy tails: a day can be ten times the usual one
        f = lambda x: 2.5 * math.log(1 + (x / w) ** 2 / 4)  # noqa: E731
        lead = f(own) - f(oth)
        r = {"d": d, "s": s, "k": k, "own": own, "oth": oth, "lead": lead, "ev": sorted(events.get(d, ()))}
        out.append(r)
        if abs(s) < BIG:
            groups.setdefault((bool(r["ev"]), s > 0), []).append(r)
    for g in groups.values():
        lead = sum(((r["own"]) ** 2 - (r["oth"]) ** 2) for r in g if abs(r["own"]) < 8 * sd) / (2 * sd * sd)
        for r in g:
            r["lead"], r["of"] = lead, len(g)
    for r in out:
        r["say"] = "own" if r["lead"] > SURE else "other" if r["lead"] < -SURE else "open"
    return out


def same_company(z):
    """the two lines are one security: most days move alike"""
    e = [abs(b[3] - a[3]) for a, b in zip(z, z[1:])]
    return len(e) > 60 and sum(x < .004 for x in e) >= .6 * len(e)
