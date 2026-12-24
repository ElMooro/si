"""is_series - one instrument's daily bars and what the investor styles read from them. Pure functions, no I/O.

A Series holds the closes on the market's own day numbers (day i of the calendar is place i - i0), so every style asks the same
question the same way for a stock, a fund or a currency.  Everything is worked out from days up to and including the day asked about.

Where an investor named his numbers in points on a $30 stock (Livermore) or in average ranges (the Turtles), the measure here is
the average daily range of the last 20 sessions, `atr`, as a share of the price.  For lines that come as closes only (long histories
of funds, gold, currencies) the range is taken as 1.5 times the average daily change, which is about what it is on instruments that
have both."""
from array import array
from collections import deque

NAN = float("nan")


class Series:
    __slots__ = ("t", "i0", "n", "h", "l", "c", "v", "a", "atr", "m50", "m200", "hi", "lo", "v50", "only_close")

    def __init__(self, t, i0, h, l, c, v, a, only_close=False):
        self.t, self.i0, self.n, self.h, self.l, self.c, self.v, self.a, self.only_close = t, i0, len(c), h, l, c, v, a, only_close
        self.atr = self.m50 = None

    @property
    def last(self):
        return self.i0 + self.n - 1

    def at(self, i):
        """the place of day i, or None when the instrument was not trading"""
        k = i - self.i0
        return k if 0 <= k < self.n else None

    def prepare(self):
        """the running averages, the range and the 252-day extremes of closes, in one pass"""
        if self.atr is not None:
            return self
        c, h, l, v, n = self.c, self.h, self.l, self.v, self.n
        atr, m50, m200, hi, lo, v50 = (array("f", bytes(4 * n)) for _ in range(6))
        s50 = s200 = sv = 0.0
        tr = 0.0
        up, dn = deque(), deque()
        oc = self.only_close
        for k in range(n):
            x = c[k]
            s50 += x
            s200 += x
            sv += v[k]
            if k >= 50:
                s50 -= c[k - 50]
                sv -= v[k - 50]
            if k >= 200:
                s200 -= c[k - 200]
            p = c[k - 1] if k else x
            if oc:
                r = 1.5 * abs(x - p) / p if p else 0.0
            else:
                r = (max(h[k], p) - min(l[k], p)) / p if p else 0.0
            if r > 0.5:
                r = 0.5                                   # one broken print must not decide twenty days
            tr = r if k == 0 else (19 * tr + r) / 20 if k >= 20 else (k * tr + r) / (k + 1)
            atr[k] = tr
            m50[k] = s50 / 50 if k >= 49 else NAN
            m200[k] = s200 / 200 if k >= 199 else NAN
            v50[k] = sv / 50 if k >= 49 else NAN
            while up and c[up[-1]] <= x:
                up.pop()
            up.append(k)
            while dn and c[dn[-1]] >= x:
                dn.pop()
            dn.append(k)
            if up[0] <= k - 252:
                up.popleft()
            if dn[0] <= k - 252:
                dn.popleft()
            hi[k], lo[k] = c[up[0]], c[dn[0]]
        self.atr, self.m50, self.m200, self.hi, self.lo, self.v50 = atr, m50, m200, hi, lo, v50
        return self

    def ret(self, k, days):
        """price change over `days` sessions to place k, with dividends, or None"""
        j = k - days
        return self.a[k] / self.a[j] - 1 if j >= 0 and self.a[j] > 0 else None

    def hi_day(self, k, look=252):
        """the place of the highest close of the last `look` sessions"""
        a = max(0, k - look + 1)
        seg = self.c[a:k + 1]
        return a + seg.index(max(seg))

    def lo_day(self, k, look=252):
        a = max(0, k - look + 1)
        seg = self.c[a:k + 1]
        return a + seg.index(min(seg))

    def vol(self, k, look=60):
        """yearly volatility from the last `look` daily changes"""
        a = max(1, k - look + 1)
        if k - a < 20:
            return None
        x = [self.a[j] / self.a[j - 1] - 1 for j in range(a, k + 1) if self.a[j - 1] > 0]
        m = sum(x) / len(x)
        return (sum((y - m) ** 2 for y in x) / (len(x) - 1) * 252) ** 0.5


def ok(x):
    return x is not None and x == x


# ------------------------------------------------------------------------------------------------- what the tape traders wait for
def pivots(s, first):
    """Livermore: the day a close clears an old high for good.  The old high is at least ten sessions old, the price came back by three
    average days' range or more after it (the natural reaction), and the close passes it by one range (his three points on a $30 stock)."""
    out, c, n = [], s.c, s.n
    top, tk, low, armed = None, None, None, False
    for k in range(n):
        x = c[k]
        if top is None or k < 252:
            if top is None or x >= top:
                top, tk, low = x, k, x
            else:
                low = min(low, x)
            armed = low <= top * (1 - 3 * s.atr[k])
            continue
        if x > top * (1 + s.atr[k]) and armed and k - tk >= 10:
            if k >= first and top >= 0.999 * max(c[max(0, k - 252):tk + 1] or [top]):
                out.append((k, {"pivot": top, "pivot_k": tk, "back": low / top - 1}))
            top, tk, low, armed = x, k, x, False
        elif x > top and (k - tk < 10 or not armed):
            top, tk, low, armed = x, k, x, False
        else:
            low = min(low, x)
            if low <= top * (1 - 3 * s.atr[k]):
                armed = True
            if k - tk > 252:                              # an older high than a year is no longer the one the market watches
                tk = s.hi_day(k - 1, 252)
                top, low = c[tk], min(c[tk:k + 1])
                armed = low <= top * (1 - 3 * s.atr[k])
    return out


def breakouts(s, first):
    """O'Neil: a close at a new 52-week high out of a base of seven weeks or more that fell no more than 35%, on volume at least 40%
    above its 50-day average, and no more than 5% above the old high."""
    out, c = [], s.c
    k = max(first, 252)
    while k < s.n:
        if c[k] >= s.hi[k] * 0.99999 and ok(s.v50[k]) and s.v50[k] > 0 and s.v[k] >= 1.4 * s.v50[k]:
            j = s.hi_day(k - 1, 252)
            old = c[j]
            if k - j >= 35 and c[k] > old and c[k] <= 1.05 * old:
                low = min(c[j:k])
                if low >= 0.65 * old:
                    out.append((k, {"pivot": old, "base_days": k - j, "depth": low / old - 1, "vol_x": s.v[k] / s.v50[k]}))
                    k += 10
                    continue
        k += 1
    return out


def wyckoff_tests(s, k, bench):
    """The nine buying tests on day k (after Pruden's list of Wyckoff's tests, each with a definition of ours), or None when there is no
    base to test.  Returns {"passed": n, "tests": {name: figure or False}, "stop", "target", "reward"}."""
    c, v = s.c, s.v
    if k < 300:
        return None
    b = s.lo_day(k, 200)                                  # the low of the base
    width = k - b
    if width < 25:
        return None
    topk = s.hi_day(b, 252)
    fall = c[b] / c[topk] - 1
    if fall > -0.20 or c[k] >= c[topk]:                   # no real markdown before it, or already back at the old top
        return None
    base = c[b:k]
    rim_k = b + base.index(max(base))                     # the highest close of the base so far
    rim, low = c[rim_k], c[b]
    va = sum(v[max(0, b - 60):max(0, b - 10)]) / 50 or 0
    climax = max(v[max(0, b - 5):b + 6]) / va if va else 0
    later = v[b + 10:k + 1]
    test_low = min(c[b + 10:k + 1]) / low - 1
    up = [v[j] for j in range(b + 1, k + 1) if c[j] > c[j - 1]]
    dn = [v[j] for j in range(b + 1, k + 1) if c[j] < c[j - 1]]
    ud = (sum(up) / len(up)) / (sum(dn) / len(dn)) if up and dn and sum(dn) else None
    half = b + width // 2
    lows = (min(c[b:half]), min(c[half:k + 1]))
    rs = None
    p, q = bench.at(s.i0 + k), bench.at(s.i0 + b)
    if p is not None and q is not None:
        rs = (c[k] / c[b]) / (bench.c[p] / bench.c[q]) - 1
    support = min(c[max(b, k - 20):k + 1])
    stop = support * (1 - s.atr[k])
    height = rim - low
    target = rim + height * min(3.0, width / 40.0)         # cause and effect: the longer the base, the further the move
    reward = (target - c[k]) / (c[k] - stop) if c[k] > stop else None
    t = {
        "decline done": round(fall, 4) if fall <= -0.20 else False,
        "selling climax and quiet test": round(climax, 1) if climax >= 1.8 and test_low >= -0.02 and (sum(later) / len(later)) < climax * va else False,
        "volume rises on rallies": round(ud, 2) if ud and ud > 1.05 else False,
        "downtrend broken": round(c[k] / s.m50[k] - 1, 4) if ok(s.m50[k]) and c[k] > s.m50[k] and s.m50[k] >= s.m50[k - 10] else False,
        "higher lows": round(lows[1] / lows[0] - 1, 4) if lows[1] > lows[0] * 1.01 else False,
        "higher highs": round(c[k] / rim - 1, 4) if c[k] >= rim else False,
        "stronger than the market": round(rs, 4) if rs is not None and rs > 0 else False,
        "base formed": width if width >= 30 else False,
        "three times the risk": round(reward, 1) if reward is not None and reward >= 3 else False,
    }
    return {"passed": sum(1 for x in t.values() if x is not False), "tests": t, "stop": stop, "target": target, "reward": reward, "base_days": width, "low": low, "rim": rim}


def strengths(s, first, bench):
    """Wyckoff: the first day in thirty that a stock leaves its base with at least seven of the nine tests, the last two among them."""
    out, c, last = [], s.c, -99
    for k in range(max(first, 300), s.n):
        if k - last < 30 or not c[k] > c[k - 1] or not ok(s.m50[k]) or c[k] <= s.m50[k] or c[k] < 0.999 * max(c[k - 20:k]):
            continue
        w = wyckoff_tests(s, k, bench)
        if w and w["passed"] >= 7 and w["tests"]["base formed"] and w["tests"]["three times the risk"]:
            out.append((k, w))
            last = k
    return out


def selling_tests(s, k, bench):
    """Five of Wyckoff's nine selling tests that need no chart reading: names of the ones met"""
    c, v = s.c, s.v
    if k < 126:
        return []
    out = []
    dn = [v[j] for j in range(k - 20, k + 1) if c[j] < c[j - 1]]
    up = [v[j] for j in range(k - 20, k + 1) if c[j] > c[j - 1]]
    if up and dn and sum(up) and (sum(dn) / len(dn)) > 1.1 * (sum(up) / len(up)):
        out.append("volume rises on falls")
    p, q = bench.at(s.i0 + k), bench.at(s.i0 + k - 63)
    if p is not None and q is not None and c[k] / c[k - 63] < bench.c[p] / bench.c[q]:
        out.append("weaker than the market")
    if ok(s.m50[k]) and c[k] < s.m50[k]:
        out.append("uptrend broken")
    if max(c[k - 20:k + 1]) < max(c[k - 60:k - 20]):
        out.append("lower highs")
    if min(c[k - 20:k + 1]) < min(c[k - 60:k - 20]):
        out.append("lower lows")
    return out


def market_states(s):
    """O'Neil's market direction on the index fund's own closes and volume: [state per place], 'up' or 'correction', and the count of
    distribution days.  Correction to uptrend: a follow-through day, the fourth or later day of a rally, up 1.25% or more on more volume
    than the day before.  Back to correction: five distribution days (down 0.2% or more on higher volume) in 25 sessions with the fund
    under its 50-day average, or a close under the low the rally began from."""
    c, v, st, dd = s.c, s.v, [], []
    state, low, low_k, days = "up", c[0], 0, deque()
    for k in range(s.n):
        r = c[k] / c[k - 1] - 1 if k else 0.0
        more = k and v[k] > v[k - 1]
        while days and (k - days[0][0] > 25 or c[k] > 1.05 * days[0][1]):
            days.popleft()
        if r <= -0.002 and more:
            days.append((k, c[k]))
        if state == "up":
            if (len(days) >= 5 and ok(s.m50[k]) and c[k] < s.m50[k]) or c[k] < low:
                state, low, low_k = "correction", c[k], k
        else:
            if c[k] < low:
                low, low_k = c[k], k
            elif k - low_k >= 4 and r >= 0.0125 and more:
                state = "up"
                days.clear()
        st.append(state)
        dd.append(len(days))
    return st, dd
