"""The figures behind the fund screener and the bars behind the indicator screener. Pure Python, no reading.

Khalid, 2027-01-01, with photos of TradingView's ETF screener and Pine screener: "Im going to add pictures of cool features and easy
icons to find them". Every figure comes from the daily bank of closes the system already keeps; nothing is estimated, and a figure
the history is too short for stays blank."""
from bisect import bisect_right
from datetime import date, timedelta
from math import sqrt

SLACK = 6                                       # a close up to six days before the wanted day still stands for it
YEAR = 252
WINDOWS = (("w1", 7), ("m1", 30), ("m3", 91), ("m6", 182), ("y1", 365), ("y3", 1096), ("y5", 1826))


def bars(doc, day_of):
    """[(day, open, high, low, close, volume)] on today's share count: the bank keeps each session as it was published and names the
    splits that came later ([[day, price factor], ...]). One-day misprints of the share count take the close before them."""
    splits = [(str(d)[:10], float(f)) for d, f in (doc or {}).get("later_splits") or [] if f]
    out, last = [], ""
    for r in (doc or {}).get("rows") or []:
        if not isinstance(r, list) or len(r) < 6 or r[0] is None or not r[4] or r[4] <= 0:
            continue
        d, f = day_of(r[0]), 1.0
        if d <= last:
            continue
        for day, k in splits:
            if d < day:
                f *= k
        c = r[4] * f
        o, h, l = ((x * f if x and x > 0 else c) for x in r[1:4])
        out.append((d, o, max(o, h, c), min(o, l, c), c, (r[5] or 0) / f))
        last = d
    for i in range(1, len(out) - 1):
        a, b, c = out[i - 1][4], out[i][4], out[i + 1][4]
        if (b / a > 1.8 and b / c > 1.8 or b / a < 0.56 and b / c < 0.56) and 0.7 < c / a < 1.43:
            out[i] = (out[i][0], a, a, a, a, out[i][5])
    return out


def payouts(rows, splits, loaded):
    """[(day, dollars in today's shares)] from Sharadar's list [(day, value)]. It is loaded whole once a month and only added to in
    between, so a split after that load is not in its older payouts yet and a payout can stand there twice, before and after."""
    late, by = [(d, r) for d, r in splits if d > loaded], {}
    for d, v in rows:
        if v and v > 0:
            by.setdefault(d, []).append(float(v))
    out = []
    for d, vs in sorted(by.items()):
        f = 1.0
        for day, r in late:
            if day > d:
                f *= r
        if f != 1 and len(vs) > 1:
            keep = []
            for v in sorted(vs, reverse=f > 1):
                if not any(abs(k / f / v - 1) < .02 for k in keep):
                    keep.append(v)
            vs = keep
        out.append((d, sum(vs) / f))
    return out


def back(d, n):
    return (date.fromisoformat(d) - timedelta(days=n)).isoformat()


def upto(days, d):
    """index of the last session on or before d, -1 when the nearest is more than SLACK days older"""
    i = bisect_right(days, d) - 1
    return i if i >= 0 and (date.fromisoformat(d) - date.fromisoformat(days[i])).days <= SLACK else -1


def step_at(c, geared):
    """index of the newest day whose close is out by what only a missed split does; figures reaching back over it stay blank"""
    hi, lo = (3.2, 0.3) if geared else (2.2, 0.45)
    for i in range(len(c) - 1, 0, -1):
        if c[i] / c[i - 1] > hi or c[i] / c[i - 1] < lo:
            return i
    return 0


def rsi(c, n=14):
    """Wilder's"""
    if len(c) < n * 4:
        return None
    up = dn = 0.0
    for i in range(1, len(c)):
        x = c[i] - c[i - 1]
        u, d = (x, 0.0) if x > 0 else (0.0, -x)
        if i <= n:
            up, dn = up + u / n, dn + d / n
        else:
            up, dn = (up * (n - 1) + u) / n, (dn * (n - 1) + d) / n
    return 100.0 if dn == 0 and up else None if dn == 0 else 100 - 100 / (1 + up / dn)


def deepest(c):
    top, worst = 0.0, 0.0
    for x in c:
        top = max(top, x)
        worst = min(worst, x / top - 1)
    return worst


def sd(v):
    m = sum(v) / len(v)
    return sqrt(sum((x - m) ** 2 for x in v) / (len(v) - 1))


def weekly(days, c):
    """{Monday's ordinal week: last close}"""
    out = {}
    for d, x in zip(days, c):
        out[date.fromisoformat(d).toordinal() // 7] = x
    return out


def beta(mine, market):
    """of weekly changes, five years at most, one year at least"""
    ks = [k for k in sorted(mine) if k in market and k - 1 in mine and k - 1 in market][-260:]
    if len(ks) < 52:
        return None
    a = [mine[k] / mine[k - 1] - 1 for k in ks]
    b = [market[k] / market[k - 1] - 1 for k in ks]
    ma, mb = sum(a) / len(a), sum(b) / len(b)
    v = sum((y - mb) ** 2 for y in b)
    return sum((x - ma) * (y - mb) for x, y in zip(a, b)) / v if v else None


def measure(rows, now, market, pays=None, nav=None, nav_day=None, geared=False):
    """{figure: value} of one name; only its last day when it did not trade in the last session. Percentages as numbers (2.5 = 2.5%)."""
    if len(rows) < 2:
        return None
    days, c, v = [r[0] for r in rows], [r[4] for r in rows], [r[5] for r in rows]
    n, last = len(rows) - 1, c[-1]
    out = {"px": last, "day": days[-1]}
    if days[-1] != now:
        return out
    cut = step_at(c, geared)

    def ret(i):
        return None if i < cut or i >= n else 100 * (last / c[i] - 1)
    out["d1"] = ret(n - 1)
    for k, span in WINDOWS:
        i = upto(days, back(now, span))
        out[k] = ret(i) if i >= 0 else None
    i = upto(days, "%d-12-31" % (int(now[:4]) - 1))
    out["ytd"] = ret(i) if i >= 0 else None
    pays = [(d, x) for d, x in pays or [] if d <= now]
    for k, span, years in (("r1", 365, 1), ("r3", 1096, 3), ("r5", 1826, 5)):       # with dividends put back in; three and five years a year
        i = upto(days, back(now, span))
        if i < max(cut, 0):
            out[k] = None
            continue
        g = last / c[i]
        for d, x in pays:
            if d > days[i]:
                j = bisect_right(days, back(d, 1)) - 1
                if j >= 0 and x < .6 * c[j]:
                    g *= 1 + x / c[j] if c[j] > x else 1
        out[k] = 100 * (g ** (1 / years) - 1)
    year = [x for d, x in pays if d > back(now, 365)]
    out["yld"] = 100 * sum(year) / last if year and days[0] <= back(now, 350) else None
    out["pays"] = len(year)
    out["one"] = 100 * max(year) / sum(year) if year and sum(year) > 0 else None       # the largest payout's share of the year: a one-time payout stands out
    daily = [c[j] / c[j - 1] - 1 for j in range(max(cut, n - YEAR) + 1, n + 1)]
    out["vol"] = 100 * sd(daily) * sqrt(YEAR) if len(daily) >= 60 else None
    out["beta"] = beta(weekly(days[cut:], c[cut:]), market)
    out["dd1"] = 100 * deepest(c[max(cut, n - YEAR):]) if n - cut >= YEAR else None
    out["dd5"] = 100 * deepest(c[cut:]) if out["y5"] is not None else None
    usual = sum(v[max(0, n - 20):n]) / min(n, 20)
    out["rv"] = v[-1] / usual if usual else None
    out["vch"] = 100 * (v[-1] / v[-2] - 1) if v[-2] else None
    k = min(30, n + 1)
    out["adv"] = sum(a * b for a, b in zip(c[-k:], v[-k:])) / k
    tail = c[max(cut, n - 400):]
    out["rsi"] = rsi(tail)
    for key, m in (("s50", 50), ("s200", 200)):
        out[key] = 100 * (last / (sum(tail[-m:]) / m) - 1) if len(tail) >= m else None
    top = max(r[2] for r in rows[max(cut, n - YEAR):])
    out["hi"] = 100 * (last / top - 1) if n - cut >= YEAR else None
    out["prem"] = 100 * (last / nav - 1) if nav and nav_day == now else None
    return out


COLS = ("px", "d1", "w1", "m1", "m3", "m6", "ytd", "y1", "y3", "y5", "r1", "r3", "r5", "yld", "pays", "vol", "beta", "dd1", "dd5", "rv", "vch", "adv", "rsi", "s50", "s200", "hi", "prem", "one")
DIGITS = {"px": 4, "beta": 2, "rv": 2, "prem": 2, "adv": 0, "pays": 0, "one": 0, "vch": 0, "rsi": 1}


def line(m):
    """a name's figures in COLS order, rounded as they are shown"""
    out = []
    for k in COLS:
        x = (m or {}).get(k)
        if x is not None:
            x = round(x, DIGITS.get(k, 2))
            x = int(x) if DIGITS.get(k) == 0 else x
        out.append(x)
    return out


# ---- bars for the indicator screener ----
def weeks(rows):
    """daily bars folded into weeks, each dated by its last session"""
    out, now = [], None
    for d, o, h, l, c, v in rows:
        k = date.fromisoformat(d).toordinal() // 7
        if k != now:
            out.append([d, o, h, l, c, v])
            now = k
        else:
            w = out[-1]
            w[0], w[2], w[3], w[4], w[5] = d, max(w[2], h), min(w[3], l), c, w[5] + v
    return [tuple(w) for w in out]


def folded(rows, days):
    """One name's bars on the market's own days as whole numbers, each close as its step from the one before, so the file is small:
    [first day's place, decimals, closes, open less the close before, high above both, low below both, volume in thousands].
    A day without a trade repeats the close with no volume. None when it did not trade on the last day."""
    by = {r[0]: r for r in rows}
    if not rows or days[-1] not in by:
        return None
    at = next(i for i, d in enumerate(days) if d in by)
    p = rows[-1][4]
    dec = 2 if p >= 20 else 3 if p >= 2 else 5
    k = 10 ** dec
    c0, C_, O_, H_, L_, V_ = 0, [], [], [], [], []
    for d in days[at:]:
        r = by.get(d)
        if r is None:
            o = h = l = c = c0
            vol = 0
        else:
            o, h, l, c = (int(round(x * k)) for x in r[1:5])
            vol = int(round(r[5] / 1000))
            vol = vol if vol < 10000 else int(float("%.3g" % vol))
        C_.append(c - c0)
        O_.append(o - c0 if c0 else o - c)
        H_.append(h - max(o, c))
        L_.append(min(o, c) - l)
        V_.append(vol)
        c0 = c
    return [at, dec, C_, O_, H_, L_, V_]
