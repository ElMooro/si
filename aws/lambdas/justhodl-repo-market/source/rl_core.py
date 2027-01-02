"""The arithmetic of the repo engine's picture page: how unusual a reading is, what each measure did around a date, and whether
it ever told anything in advance. Pure: no network, no clock, no storage."""
import bisect
import random

DAILY = {"win": 21, "base": 250, "past": 500, "need": 250, "step": 5}
WEEKLY = {"win": 4, "base": 52, "past": 104, "need": 52, "step": 1}


def rnd(v, n=2):
    return None if v is None else round(v + 0.0, n)


def median(xs):
    s = sorted(xs)
    n = len(s)
    return None if not n else s[n // 2] if n % 2 else (s[n // 2 - 1] + s[n // 2]) / 2.0


def quantile(xs, q):
    s = sorted(xs)
    if not s:
        return None
    k = (len(s) - 1) * q
    i = int(k)
    return s[i] if i + 1 >= len(s) else s[i] + (s[i + 1] - s[i]) * (k - i)


def clean(rows):
    """[[date, value]] in date order, one value a day, no blanks"""
    d = {}
    for r in rows or []:
        if r and r[0] and isinstance(r[1], (int, float)) and r[1] == r[1]:
            d[str(r[0])[:10]] = float(r[1])
    return [[k, d[k]] for k in sorted(d)]


def join(old, new):
    """the older record up to the day the newer one starts"""
    old, new = clean(old), clean(new)
    return new if not old else old if not new else [r for r in old if r[0] < new[0][0]] + new


def minus(a, b, scale=1.0, stale=0):
    """a - b on a's dates; b may be a stepping level (stale: it holds until it changes)"""
    a, b = clean(a), clean(b)
    if not stale:
        m = dict(map(tuple, b))
        return [[d, (v - m[d]) * scale] for d, v in a if d in m]
    ds, out = [r[0] for r in b], []
    for d, v in a:
        i = bisect.bisect_right(ds, d) - 1
        if i >= 0:
            out.append([d, (v - b[i][1]) * scale])
    return out


def on(rows, day):
    """the newest row on or before a day"""
    i = bisect.bisect_right([r[0] for r in rows], day) - 1
    return rows[i] if i >= 0 else None


def side_value(v, mid, side):
    """how far a reading leans to the stressed side of its usual level"""
    x = v - mid
    return x if side == "up" else -x if side == "down" else abs(x)


def freq(rows):
    if len(rows) < 3:
        return "m"
    from datetime import date
    t = [date.fromisoformat(r[0]).toordinal() for r in rows[-30:]]
    g = median([b - a for a, b in zip(t, t[1:])])
    return "d" if g <= 4 else "w" if g <= 10 else "m" if g <= 45 else "q"


def rank(sorted_xs, v):
    """share of the record below a value, ties counted half, 0 to 100"""
    n = len(sorted_xs)
    if not n:
        return None
    a, b = bisect.bisect_left(sorted_xs, v), bisect.bisect_right(sorted_xs, v)
    return 100.0 * (a + b) / 2.0 / n


class Around:
    """What a measure did in the month before a date and in the month after it, against its own year before.

    before = the average of the 21 sessions up to the day before, less the median of the 250 sessions before those;
    after  = the most stressed of the 21 sessions from the date on, less the same median.
    Each is placed among the same two figures worked out all along the record, so a calm month scores near 50 for both
    although the second is a maximum."""

    def __init__(self, rows, side, f="d"):
        self.r, self.side, self.c = rows, side, DAILY if f == "d" else WEEKLY
        self.d = [x[0] for x in rows]
        self.v = [x[1] for x in rows]
        self.f = f
        w, b = self.c["win"], self.c["base"]
        self.B, self.A = [], []
        for i in range(w + b, len(rows) + 1, self.c["step"]):
            q = self._at(i)
            self.B.append(q[0])
            if i + w <= len(rows):
                self.A.append(q[1])
        self.B.sort()
        self.A.sort()

    def _at(self, i):
        w, b = self.c["win"], self.c["base"]
        mid = median(self.v[i - w - b:i - w])
        bef = self.v[i - w:i]
        aft = self.v[i:i + w]
        sb = side_value(sum(bef) / w, mid, self.side)
        sa = max((side_value(x, mid, self.side) for x in aft), default=None)
        return sb, sa, mid, sum(bef) / w

    def at(self, day):
        """None when the record does not hold a full year and a month before the day"""
        i = bisect.bisect_left(self.d, day)
        w, b = self.c["win"], self.c["base"]
        if i < w + b or i > len(self.d) or (i == len(self.d) and self.d[-1] < day and self._gap(day) > (10 if self.f == "d" else 21)):
            return None
        sb, sa, mid, avg = self._at(i)
        out = {"usual": mid, "before": avg, "before_rank": rank(self.B, sb)}
        if sa is not None and len(self.v) - i >= (5 if self.f == "d" else 2):
            seg = list(zip(self.d[i:i + w], self.v[i:i + w]))
            x = max(seg, key=lambda t: side_value(t[1], mid, self.side))
            out.update({"after": x[1], "after_day": x[0], "after_rank": rank(self.A, sa)})
        return out

    def _gap(self, day):
        from datetime import date
        return (date.fromisoformat(day) - date.fromisoformat(self.d[-1])).days

    def path(self, day, back=60, ahead=60):
        """the measure less its usual level, session by session around a day"""
        i = bisect.bisect_left(self.d, day)
        w, b = self.c["win"], self.c["base"]
        if i < w + b:
            return None
        mid = median(self.v[i - w - b:i - w])
        return [None if not 0 <= k < len(self.v) else round(self.v[k] - mid, 3) for k in range(i - back, i + ahead + 1)]


def alarms(rows, side, f="d", pct=95.0, smooth=5):
    """Days on which a week's average stood higher (on the stressed side) than on 95 of 100 days of the two years before.
    Only what was known that day is used."""
    c = DAILY if f == "d" else WEEKLY
    k = smooth if f == "d" else 1
    v = [x[1] for x in rows]
    avg = [None if i < k - 1 else sum(v[i - k + 1:i + 1]) / k for i in range(len(v))]
    out, win, med = [], [], []
    for i, a in enumerate(avg):
        if a is None:
            out.append(None)
            continue
        past = avg[max(k - 1, i - c["past"]):i]
        if len(past) < c["need"]:
            out.append(None)
            continue
        if side == "both":
            mid = median(past) if i % 5 == 0 or not med else med[-1]
            med.append(mid)
            s = sorted(abs(x - mid) for x in past)
            out.append(rank(s, abs(a - mid)) >= pct)
        else:
            lo = sum(1 for x in past if (x < a if side == "up" else x > a))
            eq = sum(1 for x in past if x == a)
            out.append(100.0 * (lo + eq / 2.0) / len(past) >= pct)
    return [[rows[i][0], o] for i, o in enumerate(out) if o is not None]


def falls(px, sessions=63, drop=0.10):
    """for every day: did the index stand at least `drop` lower at some close in the next `sessions`? None near the end
    unless it already happened"""
    n, out = len(px), []
    for i in range(n):
        lim = px[i][1] * (1 - drop)
        hit = any(px[j][1] <= lim for j in range(i + 1, min(n, i + 1 + sessions)))
        out.append([px[i][0], True if hit else (False if i + sessions < n else None)])
    return out


def episodes(flags, gap):
    """first days of separate spells: a new one starts after `gap` quiet rows"""
    out, last = [], None
    for i, (d, on_) in enumerate(flags):
        if on_:
            if last is None or i - last > gap:
                out.append(d)
            last = i
    return out


def tell(flag, fall, fwd, start, end, shifts=400, seed=7):
    """fall odds and the next three months' return on alarm days against every day of the same span, with the share of
    400 shifted copies of the same alarms that did as well (an alarm's clusters are kept, only their place moves)"""
    F, R = dict(map(tuple, fall)), dict(map(tuple, fwd))
    rows = [(d, a, F[d], R.get(d)) for d, a in flag if start <= d <= end and F.get(d) is not None]
    n, k = len(rows), sum(1 for r in rows if r[1])
    if n < 250 or k < 10:
        return {"days": n, "alarm_days": k}
    A = sum(1 << i for i, r in enumerate(rows) if r[1])
    H = sum(1 << i for i, r in enumerate(rows) if r[2])
    full = (1 << n) - 1
    hit = bin(A & H).count("1")
    rng, better = random.Random(seed), 0
    for _ in range(shifts):
        s = rng.randrange(21, n - 21)
        better += bin((((A << s) | (A >> (n - s))) & full) & H).count("1") >= hit
    ra = [r[3] for r in rows if r[1] and r[3] is not None]
    rb = [r[3] for r in rows if r[3] is not None]
    return {"days": n, "alarm_days": k, "odds": rnd(100.0 * hit / k, 1), "usual": rnd(100.0 * bin(H).count("1") / n, 1), "chance": rnd(100.0 * (better + 1) / (shifts + 1), 1),
            "ret": rnd(100 * sum(ra) / len(ra), 1) if ra else None, "ret_usual": rnd(100 * sum(rb) / len(rb), 1) if rb else None,
            "spells": len(episodes([[r[0], r[1]] for r in rows], 21)), "from": rows[0][0], "to": rows[-1][0]}


def forward(px, sessions=63):
    return [[px[i][0], px[i + sessions][1] / px[i][1] - 1] for i in range(len(px) - sessions)]


def big_falls(px, drop=0.10):
    """separate falls of at least `drop` from a record-to-date peak: [peak day, first day down by drop, low day, depth].
    A fall ends when the index is back at its old peak."""
    out, peak, cur = [], None, None
    for d, v in px:
        if peak is None or v >= peak[1]:
            if cur:
                out.append(cur)
            cur, peak = None, (d, v)
        elif v <= peak[1] * (1 - drop):
            dep = v / peak[1] - 1
            if cur is None:
                cur = [peak[0], d, d, dep]
            elif dep < cur[3]:
                cur[2], cur[3] = d, dep
    if cur:
        out.append(cur)
    return out
