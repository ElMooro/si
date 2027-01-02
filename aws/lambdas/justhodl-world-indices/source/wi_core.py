"""World indices monitor: the arithmetic.  Pure functions on [(ISO date, close)] oldest first; no I/O, no clock.

A market's state uses the same rule as the Global Markets desk (Booming, Rising, Mixed, Falling, Dumping), read here
in the market's own currency so that a currency move is not counted as a stock market move. Breadth is read every
Friday since 1995 across a group of markets: the share above its 200-day average, near its 52-week high, in a bear
market (20% or more under the high), booming or dumping, and a net score (booming and rising minus falling and
dumping, as a share of the group). A group's index is the equal-weighted average of its markets' weekly changes.
"""
from bisect import bisect_right
from collections import deque
from datetime import date, timedelta
import math

STATES = ("DUMPING", "FALLING", "MIXED", "RISING", "BOOMING")
PLAIN = {"BOOMING": "Booming", "RISING": "Rising", "MIXED": "Mixed", "FALLING": "Falling", "DUMPING": "Dumping"}
BIG_MONTH, BIG_QUARTER = 5.0, 10.0
NEAR_HIGH, FAR_FROM_HIGH, BEAR = 5.0, 10.0, 20.0
SLACK = 10                 # days: a close older than this before a Friday is a hole, not that week's close
JUMP = 0.45                # a one-week change beyond this in an index is a break in the record (a rebase), not a market move
WAVE = 40.0                # net score at or beyond +-40: a broad boom or a broad dump
LEAN = 15.0


def clean(rows):
    seen = {}
    for d, v in rows or []:
        d = str(d or "")[:10]
        if len(d) != 10 or isinstance(v, bool) or not isinstance(v, (int, float)) or v != v or v <= 0 or math.isinf(v):
            continue
        seen[d] = float(v)
    return sorted(seen.items())


def _months_back(d, n):
    y, m = d.year, d.month - n
    while m <= 0:
        y, m = y - 1, m + 12
    last = [31, 29 if (y % 4 == 0 and (y % 100 != 0 or y % 400 == 0)) else 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31][m - 1]
    return date(y, m, min(d.day, last))


class Track:
    """Running reads over one daily series: 50- and 200-day averages, 52-week high, value on or before a day."""

    def __init__(self, series):
        self.s = series
        self.days = [d for d, _ in series]
        n = len(series)
        self.ma50, self.ma200, self.hi = [None] * n, [None] * n, [None] * n
        s50 = s200 = 0.0
        win = deque()                       # (index, value) decreasing, for the 52-week high
        for i, (d, v) in enumerate(series):
            s50 += v
            s200 += v
            if i >= 50:
                s50 -= series[i - 50][1]
            if i >= 200:
                s200 -= series[i - 200][1]
            if i >= 49:
                self.ma50[i] = s50 / 50
            if i >= 199:
                self.ma200[i] = s200 / 200
            floor = (date.fromisoformat(d) - timedelta(days=365)).isoformat()
            while win and win[-1][1] <= v:
                win.pop()
            win.append((i, v))
            while win and series[win[0][0]][0] < floor:
                win.popleft()
            self.hi[i] = win[0][1] if i >= 200 else None

    def idx(self, day, slack=SLACK):
        i = bisect_right(self.days, day) - 1
        if i < 0:
            return None
        if slack is not None and (date.fromisoformat(day) - date.fromisoformat(self.days[i])).days > slack:
            return None
        return i

    def value(self, day, slack=SLACK):
        i = self.idx(day, slack)
        return None if i is None else self.s[i][1]

    def change(self, i, months=None, days=None):
        d = date.fromisoformat(self.days[i])
        t = _months_back(d, months) if months else d - timedelta(days=days)
        j = self.idx(t.isoformat())
        if j is None or j >= i:
            return None
        return (self.s[i][1] / self.s[j][1] - 1.0) * 100.0

    def read(self, i):
        """Everything a state needs at bar i, or None when there is not enough history."""
        last = self.s[i][1]
        m, q = self.change(i, months=1), self.change(i, months=3)
        ma50, ma200, hi = self.ma50[i], self.ma200[i], self.hi[i]
        if m is None or q is None or ma50 is None or ma200 is None or not hi:
            return None
        return {"last": last, "m": m, "q": q, "ma50": ma50, "ma200": ma200, "under": max(0.0, (1.0 - last / hi) * 100.0)}


def state_of(r):
    """(state, why) by the Global Markets desk's rule."""
    if not r:
        return None, "not enough history"
    m, q, last, ma50, ma200, under = r["m"], r["q"], r["last"], r["ma50"], r["ma200"], r["under"]
    up = [("up over a month", m > 0), ("up over three months", q > 0), ("up 5% in a month or 10% in three", m >= BIG_MONTH or q >= BIG_QUARTER),
          ("above its 50-day average", last > ma50), ("above its 200-day average", last > ma200), ("within 5% of its 52-week high", under <= NEAR_HIGH)]
    down = [("down over a month", m < 0), ("down over three months", q < 0), ("down 5% in a month or 10% in three", m <= -BIG_MONTH or q <= -BIG_QUARTER),
            ("below its 50-day average", last < ma50), ("below its 200-day average", last < ma200), ("10% or more under its 52-week high", under >= FAR_FROM_HIGH)]
    if all(ok for _, ok in up):
        return "BOOMING", "; ".join(t for t, _ in up)
    if all(ok for _, ok in down):
        return "DUMPING", "; ".join(t for t, _ in down)
    if q > 0 and last > ma200:
        return "RISING", "up over three months and above its 200-day average; not booming: " + ", ".join("not " + t for t, ok in up if not ok)
    if q < 0 and last < ma200:
        return "FALLING", "down over three months and below its 200-day average; not dumping: " + ", ".join("not " + t for t, ok in down if not ok)
    return "MIXED", "three months %+.1f%% with the close %s its 200-day average" % (q, "above" if last > ma200 else "below")


def fridays(start, end):
    d = date.fromisoformat(start)
    d += timedelta(days=(4 - d.weekday()) % 7)
    e = date.fromisoformat(end)
    out = []
    while d <= e:
        out.append(d.isoformat())
        d += timedelta(days=7)
    return out


def weekly_reads(track, weeks):
    """{friday: {"c": close, "st": state, "a200": bool, "near": bool, "bear": bool}} for the weeks the series covers."""
    out = {}
    for w in weeks:
        i = track.idx(w)
        if i is None:
            continue
        r = track.read(i)
        st, _ = state_of(r)
        row = {"c": track.s[i][1]}
        if r:
            row.update({"st": st, "a200": r["last"] > r["ma200"], "near": r["under"] <= NEAR_HIGH, "bear": r["under"] >= BEAR, "u": r["under"]})
        out[w] = row
    return out


def label(net):
    if net is None:
        return None
    if net >= WAVE:
        return "Broad boom"
    if net >= LEAN:
        return "Leaning up"
    if net <= -WAVE:
        return "Broad dump"
    if net <= -LEAN:
        return "Leaning down"
    return "Mixed"


def tone(lbl):
    return {"Broad boom": "good", "Leaning up": "good", "Broad dump": "bad", "Leaning down": "bad"}.get(lbl, "warn")


def breadth_at(rows):
    """One week's breadth over a group's member rows (each from weekly_reads)."""
    rated = [r for r in rows if r.get("st")]
    n = len(rated)
    if not n:
        return None
    cnt = {s: sum(1 for r in rated if r["st"] == s) for s in STATES}
    pct = lambda k: round(100.0 * k / n, 1)
    net = pct(cnt["BOOMING"] + cnt["RISING"] - cnt["FALLING"] - cnt["DUMPING"])
    return {"n": n, "counts": cnt, "a200": pct(sum(1 for r in rated if r["a200"])), "near": pct(sum(1 for r in rated if r["near"])),
            "bear": pct(sum(1 for r in rated if r["bear"])), "boom": pct(cnt["BOOMING"]), "dump": pct(cnt["DUMPING"]), "net": net, "label": label(net)}


def composite(member_weeks, weeks):
    """Equal-weighted index of weekly changes, 100 at the first week with a member; [(friday, level, members)]."""
    level, out, prev = None, [], None
    for w in weeks:
        if prev is None:
            if any(w in m for m in member_weeks):
                level = 100.0
                out.append((w, level, sum(1 for m in member_weeks if w in m)))
                prev = w
            continue
        ch = []
        for m in member_weeks:
            a, b = m.get(prev), m.get(w)
            if a and b and a["c"] > 0:
                x = b["c"] / a["c"] - 1.0
                if abs(x) < JUMP:
                    ch.append(x)
        if ch:
            level *= 1.0 + sum(ch) / len(ch)
        out.append((w, level, len(ch)))
        prev = w
    return out


def forward(series_levels, k):
    """{friday: % change over the next k weeks} from [(friday, level)]."""
    out = {}
    for i in range(len(series_levels) - k):
        a, b = series_levels[i][1], series_levels[i + k][1]
        if a and b:
            out[series_levels[i][0]] = (b / a - 1.0) * 100.0
    return out


def test_buckets(net_by_week, fwd, edges=(-WAVE, -LEAN, LEAN, WAVE)):
    """What came next, by the net score's band, over weeks that have both."""
    names = ["Broad dump", "Leaning down", "Mixed", "Leaning up", "Broad boom"]
    groups = {n: [] for n in names}
    for w, net in net_by_week.items():
        if net is None or w not in fwd:
            continue
        groups[label(net)].append(fwd[w])
    out = []
    for n in names:
        v = groups[n]
        out.append({"band": n, "weeks": len(v), "avg_pct": round(sum(v) / len(v), 2) if v else None,
                    "up_share": round(100.0 * sum(1 for x in v if x > 0) / len(v)) if v else None})
    return out


def changes_now(track):
    """Latest close and its changes over the usual windows, local currency."""
    if len(track.s) < 2:
        return None
    i = len(track.s) - 1
    d = date.fromisoformat(track.days[i])
    ytd_j = track.idx(date(d.year - 1, 12, 31).isoformat())
    ch = {"1D": (track.s[i][1] / track.s[i - 1][1] - 1.0) * 100.0 if (d - date.fromisoformat(track.days[i - 1])).days <= SLACK else None,
          "1W": track.change(i, days=7), "1M": track.change(i, months=1), "3M": track.change(i, months=3), "6M": track.change(i, months=6),
          "1Y": track.change(i, months=12), "YTD": (track.s[i][1] / track.s[ytd_j][1] - 1.0) * 100.0 if ytd_j is not None and ytd_j < i else None}
    return {k: (round(v, 2) if v is not None else None) for k, v in ch.items()}
