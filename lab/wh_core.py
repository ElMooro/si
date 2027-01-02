"""wh_core - the arithmetic of Where to hide (pure: no input, no output).

A crisis is never picked by hand: it is every fall of 10% or more of the S&P 500 from its highest close of the past year to the lowest
close before the next such high.  (data/market-events.json asks for an all-time record first, which hides 2010, 2011 and 2023.)  For a name and a crisis two figures are kept:
  fall   what it returned from the day of the S&P 500's high to the day of its low (dividends counted)
  dip    the deepest it stood below its own best close inside that stretch, so a name that crashed and came back early still shows it
A name that was not trading on the first day has no figure: it was not tested.  One that stopped trading inside the stretch keeps its
figures up to its last close and is marked."""
from bisect import bisect_left, bisect_right
import math

BIG = 18.0                                              # a fall of the S&P 500 this deep counts as a big crisis; the others are smaller falls
YEAR = 252


def r(x, n=1):
    return None if x is None or not math.isfinite(x) else round(float(x), n) + 0.0


def mean(v):
    v = [x for x in v if x is not None]
    return sum(v) / len(v) if v else None


def median(v):
    v = sorted(x for x in v if x is not None)
    n = len(v)
    return None if not n else v[n // 2] if n % 2 else (v[n // 2 - 1] + v[n // 2]) / 2


NAMES = {"1987-08": "Black Monday, 1987", "1989-10": "Late 1989", "1990-07": "Gulf War, 1990", "1997-10": "Asian crisis, 1997", "1998-07": "Russia and LTCM, 1998", "1999-07": "Summer 1999", "2000-03": "Dot-com bust, 2000-02",
         "2007-10": "Financial crisis, 2007-09", "2010-04": "Greek debt scare, 2010", "2011-04": "US downgrade and euro crisis, 2011", "2015-05": "China scare, 2015-16", "2018-01": "Volatility blow-up, early 2018",
         "2018-09": "Rate scare, late 2018", "2020-02": "Covid, 2020", "2022-01": "Inflation, 2022", "2023-07": "Bond yield scare, 2023", "2025-02": "Tariff shock, 2025"}
MONTHS = ("January", "February", "March", "April", "May", "June", "July", "August", "September", "October", "November", "December")


def crises(rows, since, fall=10.0):
    """[{id, name, d, low, fall, big, back, open}] oldest first from the S&P 500's daily closes [(day, close)]:
    every fall of `fall` percent or more from the highest close of the past year, ended by the next close that is a year's best"""
    days, px = [d for d, _ in rows], [p for _, p in rows]
    out, top, low = [], None, None

    def add(back):
        f = 100 * (px[low] / px[top] - 1)
        if f <= -fall and days[top] >= since:
            d = days[top]
            out.append({"id": d, "name": NAMES.get(d[:7], "%s %s" % (MONTHS[int(d[5:7]) - 1], d[:4])), "d": d, "low": days[low], "fall": r(f), "big": f <= -BIG, "back": back, "open": back is None})
    for k in range(YEAR, len(px)):
        if px[k] >= max(px[k - YEAR:k]):
            if low is not None:
                add(days[k])
            top, low = k, None
        elif top is not None and (low is None or px[k] < px[low]):
            low = k
    if top is not None and low is not None:
        add(None)
    return out


def span(days, c):
    """first and last place of a crisis on a calendar, or None when the calendar starts after it"""
    i, j = bisect_right(days, c["d"]) - 1, bisect_right(days, c["low"]) - 1
    return (i, j) if i >= 0 and j > i else None


def inside(px, i, j):
    """(fall, dip, places used) of closes px[i..j] in percent; None where the name did not trade is stepped over"""
    a = px[i]
    if not a:
        return None
    hi, dip, last, n = a, 0.0, a, 0
    for k in range(i, j + 1):
        p = px[k]
        if p:
            last, n = p, k
            if p > hi:
                hi = p
            elif p / hi - 1 < dip:
                dip = p / hi - 1
    return 100 * (last / a - 1), 100 * dip, n


def table(days, px, cs, near=5):
    """[[fall, dip] or None] for every crisis; a third item 1 when the name's last close came more than `near` days before the low"""
    first = next((k for k, p in enumerate(px) if p), None)
    out = []
    for c in cs:
        s = span(days, c)
        if first is None or not s or first > s[0]:
            out.append(None)
            continue
        i = s[0]
        while i > first and not px[i] and s[0] - i < near:
            i -= 1
        got = inside(px, i, s[1])
        if not got:
            out.append(None)
            continue
        out.append([r(got[0]), r(got[1])] + ([1] if got[2] < s[1] - near else []))
    return out


def moves(px):
    """daily changes in percent of a run of closes, unknown days stepped over"""
    v, a = [], None
    for p in px:
        if p:
            if a:
                v.append(100 * (p / a - 1))
            a = p
    return v


def swing(px, n=YEAR, need=0.8):
    """yearly volatility of the last n daily changes, in percent"""
    v = moves(px[-(n + 1):])
    if len(v) < need * n:
        return None
    m = sum(v) / len(v)
    return math.sqrt(sum((x - m) ** 2 for x in v) / (len(v) - 1) * YEAR)


def change(px, n):
    """percent change over the last n places, from the newest close known then"""
    v = [p for p in px if p]
    if len(px) <= n or not v:
        return None
    k = len(px) - 1 - n
    while k > max(0, len(px) - 11 - n) and not px[k]:
        k -= 1
    return 100 * (v[-1] / px[k] - 1) if px[k] else None


def under(px, n=YEAR):
    """percent below the best close of the last n places"""
    v = [p for p in px[-n:] if p]
    return 100 * (v[-1] / max(v) - 1) if v else None


def deepest(days, px):
    """(percent, top day, low day) of the deepest fall from a running best"""
    hi, hd, worst, at = 0.0, None, 0.0, (None, None)
    for d, p in zip(days, px):
        if not p:
            continue
        if p >= hi:
            hi, hd = p, d
        elif p / hi - 1 < worst:
            worst, at = p / hi - 1, (hd, d)
    return 100 * worst, at[0], at[1]


def yearly(days, px, since=None):
    """yearly growth in percent between the first and last close (from `since` on)"""
    v = [(d, p) for d, p in zip(days, px) if p and (since is None or d >= since)]
    if len(v) < 2:
        return None
    y = (int(v[-1][0][:4]) - int(v[0][0][:4])) + (int(v[-1][0][5:7]) - int(v[0][0][5:7])) / 12 + (int(v[-1][0][8:10]) - int(v[0][0][8:10])) / 365.25
    return 100 * ((v[-1][1] / v[0][1]) ** (1 / y) - 1) if y >= 0.9 else None


def score(cr, spx, swing_now, spx_swing):
    """How much of the S&P 500's pain a name took, 100 = the same as the S&P 500, lower hides better.
    pain   the mean over the crises it lived through of its dip over the S&P 500's dip
    worst  the highest of those
    calm   its volatility of the last year over the S&P 500's
    The figure shown is the plain mean of the three; (score, pain, worst, calm, lived, big ones lived)"""
    q = [100 * x[1] / s[1] for x, s in zip(cr, spx) if x and s and s[1]]
    if not q or not swing_now or not spx_swing:
        return None
    pain, worst, calm = sum(q) / len(q), max(q), 100 * swing_now / spx_swing
    return (pain + worst + calm) / 3, pain, worst, calm


def ranks(v):
    """share of the others below each value, 0..1 (ties share); None stays None"""
    have = sorted(x for x in v if x is not None)
    n = len(have)
    return [None if x is None or n < 2 else (bisect_left(have, x) + bisect_right(have, x) - 1) / 2 / (n - 1) for x in v]


def spearman(a, b):
    p = [(x, y) for x, y in zip(a, b) if x is not None and y is not None]
    if len(p) < 8:
        return None
    x, y = ranks([i for i, _ in p]), ranks([j for _, j in p])
    mx, my = sum(x) / len(x), sum(y) / len(y)
    sx, sy = sum((i - mx) ** 2 for i in x), sum((j - my) ** 2 for j in y)
    return sum((i - mx) * (j - my) for i, j in zip(x, y)) / math.sqrt(sx * sy) if sx and sy else None


# ---------------------------------------------------------------- Treasuries before their funds existed
def par_bond(y0, y1, years, dt=1 / YEAR):
    """one day's return of a bond bought at par with yield y0 (percent) and `years` to run, priced the next day at yield y1"""
    c, y, n = y0 / 200, y1 / 200, 2 * years - 2 * dt
    ann = n if abs(y) < 1e-9 else (1 - (1 + y) ** -n) / y
    return c * ann + (1 + y) ** -n - 1 + y0 / 100 * dt


def from_yields(rows, years):
    """[(day, index)] of always holding a bond of that length, from [(day, yield)]"""
    out, v, a = [], 100.0, None
    for d, y in rows:
        if a is not None:
            v *= 1 + par_bond(a, y, years)
        out.append((d, v))
        a = y
    return out


def from_bills(rows):
    """[(day, index)] of rolling three-month bills, from [(day, discount rate)]"""
    from datetime import date
    out, v, a, ad = [], 100.0, None, None
    for d, y in rows:
        if a is not None:
            n = (date.fromisoformat(d) - date.fromisoformat(ad)).days
            bey = 365 * a / 100 / (360 - 91 * a / 100)
            v *= 1 + bey * n / 365
        out.append((d, v))
        a, ad = y, d
    return out


def join(old, new):
    """[(day, value)] of `new` carried back with the moves of `old`; (rows, first day of new or None when nothing was carried)"""
    if not new:
        return list(old), None
    if not old or old[0][0] >= new[0][0]:
        return list(new), None
    od = [d for d, _ in old]
    k = bisect_right(od, new[0][0]) - 1
    f = new[0][1] / old[k][1]
    return [(d, v * f) for d, v in old[:k + (0 if od[k] == new[0][0] else 1)]] + list(new), new[0][0]


def on(days, rows):
    """values of [(day, value)] on a calendar, the last one known within a week"""
    ds = [d for d, _ in rows]
    out = []
    from datetime import date
    for d in days:
        k = bisect_right(ds, d) - 1
        out.append(rows[k][1] if k >= 0 and (date.fromisoformat(d) - date.fromisoformat(ds[k])).days <= 7 else None)
    return out


# ---------------------------------------------------------------- payouts and splits since the bank's monthly reload
PAID = ("dividend", "spinoffdividend")
SPLIT = ("split", "adrratiosplit")


def mends(rows, after):
    """{ticker: [(day, kind, value)]} of the splits and payouts dated later than `after`: the older day files were written before them"""
    out = {}
    for x in rows:
        if x[0] > after and x[1] in PAID + SPLIT and isinstance(x[4], (int, float)) and x[4] > 0:
            out.setdefault(x[2], []).append((x[0], x[1], float(x[4])))
    return out


def fixes(days, px, items):
    """[(place, factor)]: every close before `place` is to be multiplied by `factor`. A split counts only when the closes really jump by it"""
    out = []
    for d, kind, v in sorted(items):
        k = bisect_left(days, d)
        a = next((px[n] for n in range(k - 1, max(-1, k - 8), -1) if px[n]), None)
        b = next((px[n] for n in range(k, min(len(px), k + 6)) if px[n]), None)
        if not a or not b:
            continue
        for n, f in out:                                                  # an earlier repair moved this close too
            if k - 1 < n:
                a *= f
        if kind in SPLIT:
            if abs(math.log(b * v / a)) < abs(math.log(b / a)):
                out.append((k, 1 / v))
        elif 0 < v < 0.6 * a:
            out.append((k, 1 - v / a))
    return out
