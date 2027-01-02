"""The rules behind fallen-giants.html. Pure Python, nothing read, no outside library: the daily engine and the long test
(scripts/fallen_giants/record.py) call the same functions, so what is shown is what was tested.

Khalid, 2027-01-01: "tracks the biggest names in sp500 with the biggest declines and also how far are they from their all time low and ...
monitor them when their bollinger band tightens too much and squeeze and also when they form double bottom on weeekly and whn they are
below their 250 moving average on weekly".

Everything weekly is judged on closes, one a week (the week's last session). A signal is called on the close that makes it and is never
taken back or moved afterwards: signal i looks at closes up to i only."""
from bisect import bisect_left, bisect_right, insort
from datetime import date
from math import sqrt

BAND_N, BAND_LOOK, BAND_MIN = 20, 125, 60      # Bollinger's own 20 closes; the width is ranked among its last 125 (about two and a half years of weeks)
TIGHT, LOOSE = 0.05, 0.25                      # a squeeze starts in the tightest twentieth and lasts until the width leaves the tightest quarter
BREAK_IN = 13                                  # after a squeeze the first close outside the bands within so many bars says which way it went
LONG_N = 250                                   # the average he asked for
DB_GAP, DB_NEAR, DB_RISE, DB_FALL = (6, 52), 0.05, 0.12, 0.20
DB_WAIT, DB_KEEP = 26, 26                      # a second low waits at most half a year for its break, and a finished bottom is shown for half a year
FALLS = (0.20, 0.30, 0.40, 0.50, 0.60, 0.70)


def week(d):
    """Monday-to-Sunday week number of a date or an ISO day"""
    return ((d if isinstance(d, date) else date.fromisoformat(d)).toordinal() - 1) // 7


def weekly(days, closes, lows=None):
    """[(week number, last session, close, lowest price)], one for each week with a session"""
    out = []
    for i, (d, c) in enumerate(zip(days, closes)):
        w, lo = week(d), (lows[i] if lows and lows[i] else c)
        if out and out[-1][0] == w:
            out[-1] = (w, d, c, min(out[-1][3], lo))
        else:
            out.append((w, d, c, lo))
    return out


def sma(c, n):
    out, s = [None] * len(c), 0.0
    for i, x in enumerate(c):
        s += x
        if i >= n:
            s -= c[i - n]
        if i >= n - 1:
            out[i] = s / n
    return out


def bands(c, n=BAND_N, k=2.0):
    """[(middle, upper, lower, width in percent of the middle)] or None while there are fewer than n closes"""
    out = [None] * len(c)
    for i in range(n - 1, len(c)):
        v = c[i - n + 1:i + 1]
        m = sum(v) / n
        s = sqrt(sum((x - m) ** 2 for x in v) / n)
        out[i] = (m, m + k * s, m - k * s, 200 * k * s / m if m > 0 else None)
    return out


def tightness(b, look=BAND_LOOK, least=BAND_MIN):
    """for each bar the share of the last `look` widths that were narrower than today's: 0 = the tightest of them all"""
    out, win, q = [None] * len(b), [], []
    for i, x in enumerate(b):
        if x is None:
            continue
        w = x[3]
        insort(win, w)
        q.append(w)
        if len(q) > look:
            win.pop(bisect_left(win, q.pop(0)))
        if len(q) >= least:
            out[i] = bisect_left(win, w) / len(q)
    return out


def squeezes(c, b=None, t=None):
    """[{on, last, break, way}]: bar numbers. `last` = the last bar inside the squeeze, still growing while it is open"""
    b = b or bands(c)
    t = t or tightness(b)
    out, cur = [], None
    for i, x in enumerate(t):
        if x is None:
            continue
        if cur is None and x <= TIGHT:
            cur = {"on": i, "last": i, "break": None, "way": None, "open": True}
            out.append(cur)
        elif cur is not None and cur["open"]:
            if x <= LOOSE:
                cur["last"] = i
            else:
                cur["open"] = False
        if cur is not None and cur["break"] is None and i > cur["on"]:
            way = 1 if c[i] > b[i][1] else -1 if c[i] < b[i][2] else 0
            if way and i - cur["last"] <= BREAK_IN:
                cur["break"], cur["way"] = i, way
        if cur is not None and not cur["open"] and (cur["break"] is not None or i - cur["last"] >= BREAK_IN):
            cur = None
    return out


def double_bottoms(c):
    """[{a, b, top, form, done, fail}] bar numbers. a and b = the two lows, top = the highest close between them, form = the bar that made the
    second low a low, done = the first close over the top, fail = a close under both lows. A bottom needs a fall before it (20%), two lows at
    the same height (5%) six weeks to a year apart, and a rise of 12% between them."""
    n, out, last_b = len(c), [], -1
    for i in range(12, n):
        b = i - 2                                                    # a low is a low once two closes stand above it
        if not (c[b] < c[b + 1] and c[b] < c[b + 2] and c[b] <= min(c[max(0, b - 5):b + 1])) or c[i] < 1.02 * c[b]:
            continue
        best = None
        for a in range(max(3, b - DB_GAP[1]), b - DB_GAP[0] + 1):
            if abs(c[a] / c[b] - 1) > DB_NEAR or c[a] > min(c[max(0, a - 5):a + 6]):
                continue
            mid = c[a:b + 1]
            top = max(mid)
            low = min(c[a], c[b])
            if top < (1 + DB_RISE) * max(c[a], c[b]) or min(mid) < low:
                continue
            if max(c[max(0, a - 52):a + 1]) < c[a] / (1 - DB_FALL):
                continue
            gap = abs(c[a] / c[b] - 1)
            if best is None or gap < best[0]:
                best = (gap, a, a + mid.index(top))
        if best is None:
            continue
        r = {"a": best[1], "b": b, "top": best[2], "form": i, "done": None, "fail": None}
        if out and out[-1]["done"] is None and out[-1]["fail"] is None and b - out[-1]["b"] <= DB_WAIT and out[-1]["top"] == r["top"]:
            out[-1]["fail"] = i                                      # the same rise with a newer second low: the newer one takes its place
            out[-1]["over"] = True
        top, low = c[r["top"]], min(c[r["a"]], c[b])
        for j in range(i, min(n, b + DB_WAIT + 1)):
            if c[j] > top:
                r["done"] = j
                break
            if c[j] < low:
                r["fail"] = j
                break
        if r["done"] is not None:
            for j in range(r["done"], min(n, r["done"] + DB_KEEP + 1)):
                if c[j] < low:
                    r["fail"] = j
                    break
        out.append(r)
    return out


def double_now(c, found=None):
    """what stands today: {"state": "forming" | "done", ...} or None"""
    i = len(c) - 1
    for r in reversed(found if found is not None else double_bottoms(c)):
        if r["fail"] is not None:
            continue
        if r["done"] is not None and i - r["done"] <= DB_KEEP:
            return {"state": "done", "since": r["done"], **r}
        if r["done"] is None and i - r["b"] <= DB_WAIT:
            return {"state": "forming", "since": r["form"], **r}
    return None


def below_runs(c, m):
    """[(first bar under the average, last bar under it)]"""
    out = []
    for i, x in enumerate(m):
        if x is None:
            continue
        if c[i] < x:
            if out and out[-1][1] == i - 1:
                out[-1][1] = i
            else:
                out.append([i, i])
    return out


def crossings(c, m, clear=8):
    """bars where a close falls under the average after at least `clear` bars at or over it, and bars where it gets back over after as many under it"""
    down, up, run, side = [], [], 0, None
    for i, x in enumerate(m):
        if x is None:
            continue
        s = c[i] >= x
        if side is not None and s != side:
            if run >= clear:
                (up if s else down).append(i)
            run = 0
        side, run = s, run + 1
    return down, up


def fall_marks(c, levels=FALLS, start=52):
    """{level: [bars where the close first stood that far under its highest close, once for each high]}"""
    top, done, out = 0.0, set(), {x: [] for x in levels}
    for i, x in enumerate(c):
        if x > top:
            top, done = x, set()
        for v in levels:
            if v not in done and x <= top * (1 - v):
                done.add(v)
                if i >= start:
                    out[v].append(i)
    return out


def new_lows(c, n=260, quiet=26):
    """bars that close under every close of the n before them, the first after `quiet` bars without one"""
    out, last, q = [], -10 ** 6, []
    for i, x in enumerate(c):
        while q and q[0] < i - n:
            q.pop(0)
        if i >= n and q and x < c[q[0]]:
            if i - last > quiet:
                out.append(i)
            last = i
        while q and c[q[-1]] >= x:
            q.pop()
        q.append(i)
    return out


def lowest_since(c, i=None):
    """the last bar before i that closed lower than bar i, or None when none did"""
    i = len(c) - 1 if i is None else i
    for j in range(i - 1, -1, -1):
        if c[j] < c[i]:
            return j
    return None


def rsi(c, n=14):
    """Wilder's"""
    if len(c) < n * 4:
        return None
    up = dn = 0.0
    for i in range(1, len(c)):
        x = c[i] - c[i - 1]
        u, d = (x, 0.0) if x > 0 else (0.0, -x)
        up, dn = (up + u / n, dn + d / n) if i <= n else ((up * (n - 1) + u) / n, (dn * (n - 1) + d) / n)
    return None if up + dn == 0 else 100 * up / (up + dn)
