"""How a pump and a dump are found, measured and ranked. Pure Python, no reading: the monthly record (scripts/explosive/record.py) and the
daily engine (lambda_function.py) share every rule here, so what was tested is what is shown.

Khalid, 2026-12-30: "tracks the stocks the most explosive stocks and etfs the ones that once they pump or dump. They pump or dump big".

A PUMP starts when the close stands 15% or more above the lowest close of the five sessions before it (8% for ordinary funds). It is counted
from that low to its highest close, and is over when half of the gain has been given back or ten sessions pass without a higher close.
A DUMP is the mirror image. Closes include dividends and splits, so a payout is never read as a dump."""
import math

VERSION = "1.0.0"
LOOK, QUIET, GIVE = 5, 10, 0.5
TRIG = {"stock": 0.15, "etf": 0.08, "geared": 0.15}
WINDOW, YEAR = 756, 252          # three years of moves, one year of daily swings
MIN_SESSIONS = 252               # a name needs a year of trading before it is ranked
MOVE_DOLLARS = 1e6               # a move counts only where the 20 sessions before it traded a million dollars a day or more
RANK_DOLLARS = 2e6               # and a name is ranked only where it trades two million a day now
STEP, STEP_DOLLARS = 3.0, 3.0    # a one-day step beyond 3-to-1 is real only when the day's dollars are three times the usual


def walk(c, lo, hi, trig, sign, st=None, floor=0):
    """Closes c[lo:hi] one session at a time. sign 1 = pumps, -1 = dumps. st = the move under way [start, start price, trigger, trigger
    price, best, best price] or None; floor = no start before this index (where the last move ended). Indices may run below zero: a move
    that began before c[0] keeps its own. Returns (finished [start, trigger, best, end, size, size at the trigger], st, floor)."""
    out = []
    for i in range(lo, hi):
        x = c[i]
        if st is None:
            a = max(floor, i - LOOK, 0)
            if a >= i:
                continue
            w = c[a:i]
            m = min(w) if sign > 0 else max(w)
            if (x / m - 1) * sign >= trig:
                j = i - 1
                while c[j] != m:
                    j -= 1
                st = [j, m, i, x, i, x]
        elif (x - st[5]) * sign > 0:
            st[4], st[5] = i, x
        elif i - st[4] >= QUIET or (st[5] - x) * sign >= GIVE * (st[5] - st[1]) * sign:
            out.append([st[0], st[2], st[4], i, st[5] / st[1] - 1, st[3] / st[1] - 1])
            st, floor = None, (st[4] if i - st[4] >= QUIET else i)
    return out, st, floor


def under_way(st):
    """the open move in the shape of a finished one, end None"""
    return None if st is None else [st[0], st[2], st[4], None, st[5] / st[1] - 1, st[3] / st[1] - 1]


def usual_dollars(d, k=20):
    """dollars a day over the 20 sessions before each one"""
    out, run = [0.0] * len(d), 0.0
    for i, v in enumerate(d):
        out[i] = run / min(i, k) if i else v
        run += v
        if i >= k:
            run -= d[i - k]
    return out


def clean(c, d, fund, market):
    """Wrong prices repaired and unrecorded share counts found. c = closes, d = dollars traded, fund = it is a fund, market = the S&P 500's
    change of each day without its sign. Returns (closes, 1 where one was repaired, the steps that are no move at all).
    Any name: one close out by a factor of 1.8 or more, on ordinary trading, between two that agree. A fund: a jump of 8% or more, eight times its
    usual day, on ordinary trading and an ordinary market day, undone by another jump within five sessions back to within 2.5% of where it was.
    A step beyond 3-to-1 without three times the usual dollars is a share count nobody recorded: moves across it are dropped."""
    c, n, i, fixed, steps = list(c), len(c), 1, [0] * len(c), []
    while i < n:
        r = c[i] / c[i - 1]
        if (r >= 1.08 or r <= 0.92) and i < n - 1:
            was = d[max(0, i - 60):i]
            quiet = d[i] < 5 * max(1.0, median(was))
            end = None
            if quiet and (r > 1.8 or r < 1 / 1.8) and 0.7 < c[i + 1] / c[i - 1] < 1.43:
                end = i + 1
            elif quiet and fund and i > 40 and market[i] < 0.025:
                w = c[max(0, i - 251):i]
                usual = median([abs(w[k] / w[k - 1] - 1) for k in range(1, len(w))])
                if abs(r - 1) >= 8 * max(usual, 0.002):
                    for k in range(i + 1, min(i + 6, n)):
                        if abs(c[k] / c[i - 1] - 1) <= 0.025 and abs(c[k] / c[k - 1] - 1) >= 0.075 and market[k] < 0.025:
                            end = k
                            break
            if end:
                for k in range(i, end):
                    c[k], fixed[k] = c[i - 1], 1
                i = end + 1
                continue
        if r > STEP or r < 1 / STEP:
            if d[i] < STEP_DOLLARS * median(d[max(0, i - 21):i]):
                steps.append(i)
        i += 1
    return c, fixed, steps


def moves(c, dollars, steps, trig):
    """every pump and dump of a series, the ones still under way last in their turn: [sign, start, trigger, best, end or None, size, size at
    the trigger], by trigger day; only where a million dollars a day had been traded, and none across an unrecorded share count"""
    out = []
    for sign in (1, -1):
        done, st, _ = walk(c, 1, len(c), trig, sign)
        for x in done + ([under_way(st)] if st else []):
            if dollars[x[1]] >= MOVE_DOLLARS and not any(x[0] < q <= x[2] for q in steps):
                out.append([sign] + x)
    return sorted(out, key=lambda x: (x[2], x[0]))


def as_of(x, c, p):
    """a move as it was known at session p; None before it began to count"""
    if x[2] > p:
        return None
    if x[4] is not None and x[4] <= p:
        return x
    w = c[x[2]:p + 1]
    b = max(w) if x[0] > 0 else min(w)
    return [x[0], x[1], x[2], x[2] + w.index(b), None, b / c[x[1]] - 1, x[6]]


def median(x):
    x = sorted(x)
    n = len(x)
    return None if not n else x[n // 2] if n % 2 else (x[n // 2 - 1] + x[n // 2]) / 2


def swing(lr):
    """a year of daily log changes -> how much the name swings, a yearly rate"""
    n = len(lr)
    if n < 60:
        return None
    m = sum(lr) / n
    return math.sqrt(sum((x - m) ** 2 for x in lr) / n * 252)


def parts(moves, lr):
    """moves of the last three years [(sign, size)] and a year of daily changes -> the five readings the score is made of"""
    up = [math.log(1 + s) for g, s in moves if g > 0]
    dn = [-math.log(1 + s) for g, s in moves if g < 0]
    return (sum(up) / len(up) if up else 0.0, sum(dn) / len(dn) if dn else 0.0, max(up) if up else 0.0, max(dn) if dn else 0.0, swing(lr) or 0.0)


WEIGHTS = (1, 1, 1, 1, 4)


def scores(P):
    """{name: parts} -> {name: 0..100}: the place of each reading among all the names, half of the weight on the year's daily swings, half on
    the typical and the biggest pump and dump. The mix was chosen on 1999-2009 and then checked on the years after."""
    names = list(P)
    n = len(names)
    tot = dict.fromkeys(names, 0.0)
    for j, w in enumerate(WEIGHTS):
        o = sorted(names, key=lambda t: P[t][j])
        i = 0
        while i < n:                                   # equal readings share a place
            k = i
            while k + 1 < n and P[o[k + 1]][j] == P[o[i]][j]:
                k += 1
            for q in range(i, k + 1):
                tot[o[q]] += w * (i + k) / 2
            i = k + 1
    return {t: 100 * v / (sum(WEIGHTS) * max(1, n - 1)) for t, v in tot.items()}
