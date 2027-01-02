"""ar_pay - a fund's line with every payout counted once (pure, no I/O).

FMP's ready-made dividend-adjusted closes leave the payouts before some splits unscaled (XLU, split in two in December 2025, looked
3.3 points a year better than it was; XLB, XLE and QUAL 0.5 to 1.5).  So the line is worked out here: split-adjusted closes, and the
payouts of Sharadar's list, which carry each payout in today's shares.  FMP's own list fills the years before Sharadar begins, and
SETTLED holds the few single payouts on which that list is wrong: the lists of FMP and Sharadar differ there, and the fund's own fall
against its index on the day fits the other amount (ops 19626, 19627).
"""
from bisect import bisect_left
from datetime import date, timedelta

FIRST = "1998-01-01"      # Sharadar's list begins
SETTLED = {                 # fund -> {day: as paid on the day, 0 = no payout that day}
    "VGK": {"2005-12-27": 1.38},                                     # listed twice over
    "DIA": {"2001-01-19": .119, "2004-09-17": .1099, "2004-11-15": 0, "2005-08-19": .3092, "2006-08-18": .2463},
}


def _later(day, splits):
    f = 1.0
    for d, ratio in splits:
        if d > day:
            f *= ratio
    return f


def from_sharadar(rows, splits, loaded):
    """{day: payout in today's shares} from [(day, value)].  The list is loaded whole once a month and only added to in between, so a
    split after that load is not in its older payouts yet, and a payout can stand there twice, before and after the split"""
    late = [(d, r) for d, r in splits if d > loaded]
    by = {}
    for d, v in rows:
        if v and v > 0:
            by.setdefault(d, []).append(float(v))
    out = {}
    for d, vs in by.items():
        f = _later(d, late)
        if f != 1 and len(vs) > 1:
            vs = sorted(vs, reverse=f > 1)
            keep = []
            for v in vs:                                             # the scaled copy of a payout already kept is not another payout
                if not any(abs(k / f / v - 1) < .02 for k in keep):
                    keep.append(v)
            vs = keep
        out[d] = sum(vs) / f
    return out


def from_fmp(rows, splits):
    """{day: payout in today's shares} from [(day, as paid)]"""
    out = {}
    for d, v in rows:
        if v and v > 0:
            out[d] = out.get(d, 0.0) + float(v) / _later(d, splits)
    return out


def payouts(sym, sharadar, fmp, splits, loaded):
    """one list: Sharadar's from 1998, FMP's before it and where Sharadar has none at all; then the settled ones"""
    a, b = from_sharadar(sharadar, splits, loaded), from_fmp(fmp, splits)
    out = dict(b) if not a else {**{d: v for d, v in b.items() if d < FIRST}, **a}
    for d, v in (SETTLED.get(sym) or {}).items():
        out.pop(d, None)
        if v:
            out[d] = v / _later(d, splits)                           # as paid on the day
    return out


def line(px, pay):
    """[(day, close with payouts put back in)] ending at the last close, from sorted [(day, split-adjusted close)]"""
    if not px:
        return []
    days, f, out, due = [d for d, _ in px], 1.0, [], {}
    for d, v in pay.items():
        k = bisect_left(days, d)
        if 0 < k < len(days):
            due[k] = due.get(k, 0.0) + v
    for k in range(len(px) - 1, -1, -1):
        out.append((days[k], px[k][1] * f))
        if k in due and px[k - 1][1] > 0:
            f *= px[k][1] / (px[k][1] + due[k])
    return out[::-1]


def same(a, b, tol=2e-4):
    """no close of the recent window `b` parts from the held closes `a`"""
    have = dict(a)
    return all(abs(v / have[d] - 1) <= tol for d, v in b if have.get(d))


def recent(day, n=14):
    return (date.fromisoformat(day) - timedelta(days=n)).isoformat()
