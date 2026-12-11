"""Dated series, point-in-time reads and the plain statistics the crisis event study uses.  Pure; no AWS, no network.

A series is a pair of parallel lists: day ordinals (date.toordinal()) ascending, and float values.  A value counts on
day t only from its own date plus the series' publication lag, so a week's reading never uses a number that was not
yet public that day.  The lag is a rule of thumb per rhythm (daily 1 day, weekly 7 days, monthly 45 days, quarterly
120 days from the period's first day), the same rhythm lags the canary record uses; the values are today's vintage.
"""
from bisect import bisect_left, bisect_right, insort
from datetime import date, timedelta
import math

LAG = {"d": 1, "w": 7, "m": 45, "q": 120}


def ordinal(text):
    return date.fromisoformat(str(text)[:10]).toordinal()


def iso(o):
    return date.fromordinal(int(o)).isoformat()


class Series:
    __slots__ = ("sid", "o", "v", "lag", "freq")

    def __init__(self, sid, points, freq="d", lag=None):
        rows = {}
        for d, v in points or []:
            try:
                x = float(v)
            except (TypeError, ValueError):
                continue
            if math.isfinite(x):
                rows[ordinal(d)] = x
        self.sid = sid
        self.o = sorted(rows)
        self.v = [rows[k] for k in self.o]
        self.freq = freq
        self.lag = LAG[freq] if lag is None else lag

    def __len__(self):
        return len(self.o)

    @property
    def first(self):
        return self.o[0] if self.o else None

    def index(self, t):
        """Index of the newest value public on day t, or -1."""
        return bisect_right(self.o, t - self.lag) - 1

    def at(self, t, max_age=None):
        i = self.index(t)
        if i < 0:
            return None
        if max_age is not None and t - self.lag - self.o[i] > max_age:
            return None
        return self.v[i]

    def window(self, t, days=None, count=None, include_current=True):
        """Values public on day t: the last `count` of them, or those dated within `days` of the newest."""
        i = self.index(t)
        if i < 0:
            return []
        hi = i + 1 if include_current else i
        if count is not None:
            return self.v[max(0, hi - count):hi]
        if days is not None:
            lo = bisect_left(self.o, self.o[i] - days)
            return self.v[lo:hi]
        return self.v[:hi]


def fridays(start_o, end_o):
    d = date.fromordinal(start_o)
    d += timedelta(days=(4 - d.weekday()) % 7)
    out = []
    while d.toordinal() <= end_o:
        out.append(d.toordinal())
        d += timedelta(days=7)
    return out


def clamp(x, lo=0.0, hi=100.0):
    return max(lo, min(hi, x))


def mean(xs):
    xs = [x for x in xs if x is not None]
    return sum(xs) / len(xs) if xs else None


def sd(xs, sample=True):
    xs = [x for x in xs if x is not None]
    n = len(xs)
    if n < 2:
        return None
    m = sum(xs) / n
    return (sum((x - m) ** 2 for x in xs) / (n - 1 if sample else n)) ** 0.5


def pct_le(value, sample):
    """Share of the sample at or below value, percent."""
    if value is None or not sample:
        return None
    return 100.0 * sum(1 for x in sample if x <= value) / len(sample)


def pct_mid(value, sample):
    """Midrank percentile: below plus half the ties, percent."""
    if value is None or not sample:
        return None
    below = eq = 0
    for x in sample:
        if x < value:
            below += 1
        elif x == value:
            eq += 1
    return 100.0 * (below + 0.5 * eq) / len(sample)


def auc(scores, labels):
    """Area under the ROC curve (Mann-Whitney, ties shared); None without both classes."""
    pairs = [(s, y) for s, y in zip(scores, labels) if s is not None and y is not None]
    pos = sum(1 for _, y in pairs if y)
    neg = len(pairs) - pos
    if pos == 0 or neg == 0:
        return None
    pairs.sort(key=lambda p: p[0])
    rank_sum, i, n = 0.0, 0, len(pairs)
    while i < n:
        j = i
        while j + 1 < n and pairs[j + 1][0] == pairs[i][0]:
            j += 1
        r = (i + j) / 2.0 + 1.0
        rank_sum += r * sum(1 for k in range(i, j + 1) if pairs[k][1])
        i = j + 1
    return (rank_sum - pos * (pos + 1) / 2.0) / (pos * neg)


def rolling_pct(values, window=520, min_n=104):
    """Each value's percentile (at or below) among its own last `window` readings, itself included (about ten years
    of Fridays), so a reading is judged against the decade it lives in rather than against 2008 for ever after.
    None until min_n readings exist."""
    out, seen, order = [], [], []
    for v in values:
        if v is None:
            out.append(None)
            continue
        insort(seen, v)
        order.append(v)
        if len(order) > window:
            old = order[len(order) - window - 1]
            del seen[bisect_left(seen, old)]
        k = bisect_right(seen, v)
        out.append(100.0 * k / len(seen) if len(seen) >= min_n else None)
    return out


def expanding_pct(values, min_n=104):
    """Each value's percentile (at or below) within its own history to date; None until min_n values exist."""
    out, seen = [], []
    for v in values:
        if v is None:
            out.append(None)
            continue
        # insert keeping sorted for an O(log n) rank
        k = bisect_right(seen, v)
        seen.insert(k, v)
        out.append(100.0 * (k + 1) / len(seen) if len(seen) >= min_n else None)
    return out
