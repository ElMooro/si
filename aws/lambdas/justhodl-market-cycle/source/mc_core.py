"""mc_core - dating bull and bear markets, the chance that a turn is already in, the range of time left, and the test of both.

The rule. A bear market is a fall of `fall` or more from the highest close; it began on the day of that high. A bull market is the rise
that undoes such a fall (25% after 20%); it began on the day of the low. A turn is therefore known only after the fact, on the day the
line is crossed ("confirmed"). Nothing before a confirmation is ever counted as known: every test below stands on a past month-end
and sees only what was confirmed by then.

Time left. Over about 14,000 past month-ends age told nothing: an old bull market was not nearer its end than a young one. What did
help is how far the market already stands from its extreme. So the range has two parts: the chance p0 that the turn is already in (how
often past pullbacks of this size ended the phase), and, if it is not, a life that does not depend on age, with the mean length of this
market's own past phases, pulled a little toward markets of its kind."""
import math
from bisect import bisect_left, bisect_right, insort
from datetime import date

BULL, BEAR = "bull", "bear"
OTHER = {BULL: BEAR, BEAR: BULL}
Q = (.1, .25, .5, .75, .9)
SHRINK, PULL, NEED = 4, 20, 3       # four phases' worth of its kind; twenty pullbacks' worth of "size = chance"; own phases a range needs
SURE = .95                          # until the line is crossed a turn is never certain, however near it is
STEP, FIRST = 30, 15                # a look every thirty days, the first fifteen days after the confirmation
MONTH = 30.4375


def num(d):
    return date.fromisoformat(d).toordinal()


def iso(n):
    return date.fromordinal(int(n)).isoformat()


def par_index(series, years=10):
    """total return of a Treasury always `years` from maturity, from daily yields. `series`: lists of (day, yield), the first preferred;
    each day's step uses one and the same series on both days, so changing over never makes a jump."""
    maps = [dict(s) for s in series]
    days, lev, out, n = sorted(set().union(*maps)), 100.0, [], 2 * years
    for i, d in enumerate(days):
        if i:
            a = days[i - 1]
            m = next((m for m in maps if a in m and d in m), None)
            y0, y1 = (m[a] / 100, m[d] / 100) if m else (0, 0)
            if m and y0 > 0:
                v = (1 + y0 / 2) ** -n
                dur = (1 - v) / y0
                conv = 2 / y0 ** 2 * (1 - v) - 2 * years / (y0 * (1 + y0 / 2) ** (n + 1))
                x = y1 - y0
                lev *= 1 + y0 * (num(d) - num(a)) / 365 - dur * x + .5 * conv * x * x
        out.append((d, lev))
    return out


class Market:
    """one market with its turns. days: ISO dates; o: the same as day numbers; p: log closes"""

    def __init__(self, mid, name, group, pool, fall, rows, about=""):
        rows = [(d, float(v)) for d, v in rows if v and v > 0]
        self.id, self.name, self.group, self.pool, self.fall, self.about = mid, name, group, pool, fall, about
        self.days, self.v = [d for d, _ in rows], [v for _, v in rows]
        self.o, self.p = [num(d) for d in self.days], [math.log(v) for v in self.v]
        self.th = -math.log(1 - fall)
        self.turns = []                                        # (kind that begins, index of the extreme, index of the confirming close)
        self.ext = self._date()
        self.phases = []
        for i, (k, a, c) in enumerate(self.turns):
            n = self.turns[i + 1] if i + 1 < len(self.turns) else None
            self.phases.append({"k": k, "a": a, "c": c, "b": n[1] if n else None, "e": n[2] if n else None})
        self.pull = self._pullbacks()

    def _date(self):
        p, th, hi, lo, st = self.p, self.th - 1e-12, 0, 0, None
        for i in range(1, len(p)):
            x = p[i]
            if st != BEAR and x > p[hi]:
                hi = i
            if st != BULL and x < p[lo]:
                lo = i
            if st != BEAR and p[hi] - x >= th:
                self.turns.append((BEAR, hi, i))
                st, lo = BEAR, i
            elif st != BULL and x - p[lo] >= th:
                self.turns.append((BULL, lo, i))
                st, hi = BULL, i
        return hi if st == BULL else lo                         # the running extreme of the phase we are in

    def _pullbacks(self):
        """every move against a confirmed phase: (kind, day it was over, deepest share of the line, ended the phase?, index of its extreme, index of its deepest)"""
        out = []
        for ph in self.phases:
            s = 1 if ph["k"] == BULL else -1
            j, stop = ph["c"], ph["e"] if ph["e"] is not None else len(self.p)
            top = max(range(ph["a"], j + 1), key=lambda i: s * self.p[i])
            deep = (s * self.p[top] - s * self.p[j]) / self.th
            at = j
            for i in range(j + 1, min(stop + 1, len(self.p))):
                v = s * self.p[i]
                if v >= s * self.p[top]:
                    if deep > 0:
                        out.append((ph["k"], self.o[i], deep, 0, top, at))
                    top, deep, at = i, 0, i
                else:
                    x = (s * self.p[top] - v) / self.th
                    if x > deep:
                        deep, at = x, i
                    if i == ph["e"]:
                        out.append((ph["k"], self.o[i], 1.0, 1, top, i))
        return out

    def at(self, t):
        """index of the last close on or before day number t"""
        return bisect_right(self.o, t) - 1

    def state(self, i):
        """the phase known at index i (None before the first confirmation), its running extreme, and how much of the line is used up"""
        ph = next((x for x in reversed(self.phases) if x["c"] <= i), None)
        if ph is None:
            return None, None, None
        s = 1 if ph["k"] == BULL else -1
        top = max(range(ph["a"], i + 1), key=lambda j: s * self.p[j])
        return ph, top, (s * self.p[top] - s * self.p[i]) / self.th

    def lives(self, kind, t=None):
        """(completed lengths, days lived by a phase still running) as known on day number t, for phases of one kind"""
        t = self.o[-1] if t is None else t
        done, open_ = [], 0
        for ph in self.phases:
            if self.o[ph["c"]] > t:
                break
            if ph["k"] != kind:
                continue
            if ph["e"] is not None and self.o[ph["e"]] <= t:
                done.append(self.o[ph["b"]] - self.o[ph["a"]])
            else:
                i = self.at(t)
                s = 1 if kind == BULL else -1
                top = max(range(ph["a"], i + 1), key=lambda j: s * self.p[j])
                open_ = max(1, self.o[top] - self.o[ph["a"]])
        return done, open_


class Odds:
    """how often a pullback that went this far ended the phase, over every market, from pullbacks already over"""

    def __init__(self):
        self.deep, self.ended = {BULL: [], BEAR: []}, {BULL: 0, BEAR: 0}

    def add(self, e):
        insort(self.deep[e[0]], e[2])
        self.ended[e[0]] += e[3]

    def count(self, kind, u):
        v = self.deep[kind]
        n = len(v) - bisect_left(v, u)
        return self.ended[kind], n

    def p0(self, kind, u):
        if u <= .01:
            return 0.0
        k, n = self.count(kind, min(u, 1.0))
        return min(SURE, (k + PULL * min(u, 1.0)) / (n + PULL))


def mean_life(done, others, own_only=False):
    """mean days of a phase: own completed ones, pulled toward its kind. others: [(done, open)] of the other markets of its kind"""
    n = len(done)
    k = sum(len(d) for d, _ in others)
    own = sum(done) / n if n else None
    kind = sum(sum(d) + o for d, o in others) / k if k else own
    if own is None or own_only:
        return own if own is not None else kind
    return (n * own + SHRINK * kind) / (n + SHRINK)


def quantiles(p0, m, zs=Q):
    return [0.0 if z <= p0 else -m * math.log(max(1e-9, 1 - (z - p0) / (1 - p0))) for z in zs]


def within(p0, m, days):
    return p0 + (1 - p0) * (1 - math.exp(-days / m))


def pinball(pred, y):
    """how far a range was off, on a scale where being out by half counts the same for short and long waits; lower is better"""
    f = lambda v: math.log1p(max(0.0, v) / 90)  # noqa: E731
    y = f(y)
    return sum(max(z * (y - f(p)), (z - 1) * (y - f(p))) for z, p in zip(Q, pred)) / len(Q)


def walk(markets):
    """stand on every thirtieth day of every phase and make the call with that day's knowledge only (None = the phase still runs today).
    row: (market, kind, phase start index, day number, distance share, p0, mean, quantiles, days really left, had the turn been in, plain quantiles)"""
    looks = []
    for m in markets:
        for ph in m.phases:
            t = m.o[ph["c"]] + FIRST
            while t < (m.o[ph["e"]] if ph["e"] is not None else m.o[-1] + 1):
                looks.append((t, m, ph))
                t += STEP
    looks.sort(key=lambda x: (x[0], x[1].id))
    ends = sorted((e for m in markets for e in m.pull), key=lambda e: e[1])
    odds, j, rows, memo = Odds(), 0, [], {}
    # running extreme by index, so a look costs nothing
    run = {}
    for m in markets:
        for ph in m.phases:
            s, best, r = 1 if ph["k"] == BULL else -1, ph["a"], []
            stop = ph["e"] if ph["e"] is not None else len(m.p) - 1
            for i in range(ph["a"], stop + 1):
                if s * m.p[i] > s * m.p[best]:
                    best = i
                r.append(best)
            run[(m.id, ph["a"])] = r

    def lives(m, kind, t):
        """as Market.lives, from the ready-made extremes"""
        key = (m.id, kind)
        L = memo.setdefault(key, [(ph, m.o[ph["c"]], m.o[ph["e"]] if ph["e"] is not None else 1 << 40) for ph in m.phases if ph["k"] == kind])
        done, open_ = [], 0
        for ph, c, e in L:
            if c > t:
                break
            if e <= t:
                done.append(m.o[ph["b"]] - m.o[ph["a"]])
            else:
                open_ = max(1, m.o[run[(m.id, ph["a"])][m.at(t) - ph["a"]]] - m.o[ph["a"]])
        return done, open_

    for t, m, ph in looks:
        while j < len(ends) and ends[j][1] <= t:
            odds.add(ends[j])
            j += 1
        k = ph["k"]
        done, _ = lives(m, k, t)
        if len(done) < NEED:
            continue
        i = m.at(t)
        s = 1 if k == BULL else -1
        top = run[(m.id, ph["a"])][i - ph["a"]]
        u = (s * m.p[top] - s * m.p[i]) / m.th
        p0 = odds.p0(k, u)
        ml = mean_life(done, [lives(x, k, t) for x in markets if x.pool == m.pool and x is not m])
        y = max(0, m.o[ph["b"]] - t) if ph["e"] is not None else None
        rows.append((m, k, ph["a"], t, u, p0, ml, quantiles(p0, ml), y, None if y is None else int(m.o[ph["b"]] <= t), quantiles(0.0, ml)))
    return rows


def grade(rows):
    """the record of a set of calls whose end is known"""
    rows = [r for r in rows if r[8] is not None]
    if not rows:
        return None
    n = len(rows)
    inside = lambda r, a, b: r[7][a] - .5 <= r[8] <= r[7][b] + .5  # noqa: E731
    s, s0 = sum(pinball(r[7], r[8]) for r in rows) / n, sum(pinball(r[10], r[8]) for r in rows) / n
    return {"n": n, "phases": len({(r[0].id, r[2]) for r in rows}), "half": 100 * sum(inside(r, 1, 3) for r in rows) / n,
            "wide": 100 * sum(inside(r, 0, 4) for r in rows) / n, "longer": 100 * sum(r[8] > r[7][4] + .5 for r in rows) / n,
            "shorter": 100 * sum(r[8] < r[7][0] - .5 for r in rows) / n, "score": s, "score_plain": s0, "better": 100 * (1 - s / s0)}


def calibration(rows, said, was, edges):
    out, rows = [], [r for r in rows if r[8] is not None]
    for a, b in zip(edges, edges[1:]):
        r = [x for x in rows if a <= said(x) < b]
        if len(r) >= 30:
            out.append([100 * sum(map(said, r)) / len(r), 100 * sum(map(was, r)) / len(r), len(r)])
    return out


AGES = (0, 1, 2, 3, 5, 8, 30)


def by_age(markets, kind):
    """chance that a phase ends within the next twelve months, by how old it already is: ends over years lived at that age"""
    out = []
    for a, b in zip(AGES, AGES[1:]):
        ends, lived = 0, 0.0
        for m in markets:
            for ph in m.phases:
                if ph["k"] != kind:
                    continue
                fin = ph["b"] is not None
                life = (m.o[ph["b"] if fin else -1] - m.o[ph["a"]]) / 365.25
                lived += max(0.0, min(life, b) - a)
                ends += fin and a <= life < b
        out.append({"from": a, "to": b if b < 30 else None, "ends": ends, "years": lived, "chance": 100 * (1 - math.exp(-ends / lived)) if lived >= 3 else None})
    return out


def follow(m, since, until, cost=.0005):
    """hold the market only while a bull market is confirmed (bought and sold at the close after the confirmation), cash earning nothing; against holding it all along"""
    a = max(bisect_left(m.days, since), (m.turns[0][2] + 1) if m.turns else len(m.days))
    b = bisect_left(m.days, until)
    if b - a < 500 or m.o[a] > num(since) + 900:
        return None
    ev = [(c, k) for k, _, c in m.turns]
    pos, j, last = 0, 0, None
    f = h = fm = hm = fd = hd = 0.0
    for i in range(a, b):
        while j < len(ev) and ev[j][0] < i - 1:                 # known at close c, traded at close c + 1, earns from c + 2 on
            pos = 1 if ev[j][1] == BULL else 0
            j += 1
        x = m.p[i] - m.p[i - 1]
        h += x
        f += x * pos - (cost if last is not None and pos != last else 0)
        last = pos
        fm, hm = max(fm, f), max(hm, h)
        fd, hd = min(fd, f - fm), min(hd, h - hm)
    y = (m.o[b - 1] - m.o[a]) / 365.25
    e = lambda z: 100 * (math.exp(z) - 1)  # noqa: E731
    return {"follow": e(f / y), "follow_fall": e(fd), "hold": e(h / y), "hold_fall": e(hd)}


def median(v):
    v = sorted(v)
    n = len(v)
    return None if not n else v[n // 2] if n % 2 else (v[n // 2 - 1] + v[n // 2]) / 2
