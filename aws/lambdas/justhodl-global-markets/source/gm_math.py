"""Global Markets: the arithmetic.  Pure functions on lists of (ISO date, value); no I/O, no clock.

Windows are measured by the calendar, not by counting bars, so a market that trades Sunday to Thursday and one that
trades Monday to Friday are compared over the same days.  A window's anchor is the last close on or before the day
asked for; an anchor more than ten days before that day is a hole in the history and the window is left blank.
"""
from datetime import date, timedelta
import math

WINDOWS = ("1D", "1W", "1M", "3M", "6M", "YTD", "1Y")
WINDOW_NAME = {"1D": "the last session", "1W": "a week", "1M": "a month", "3M": "three months", "6M": "six months", "YTD": "this year", "1Y": "a year"}
MONTHS = {"1M": 1, "3M": 3, "6M": 6, "1Y": 12}
SLACK_DAYS = 10
STATES = ("DUMPING", "FALLING", "MIXED", "RISING", "BOOMING")
PLAIN = {"BOOMING": "Booming", "RISING": "Rising", "MIXED": "Mixed", "FALLING": "Falling", "DUMPING": "Dumping"}
BIG_MONTH, BIG_QUARTER = 5.0, 10.0      # percent: a boom or a dump has moved at least this much in a month or in three
NEAR_HIGH, FAR_FROM_HIGH = 5.0, 10.0    # percent under the 52-week high: a boom is within the first, a dump beyond the second
JUMP = 0.35                              # a one-day move beyond this in a fund's or an index's history is a break, not a session


def clean(rows, invert=False):
    """[(iso, value)] oldest first, one per day, from (date, value) pairs; non-positive, non-finite and undated values are left out."""
    seen = {}
    for stamp, value in rows or []:
        day = str(stamp or "")[:10]
        if len(day) != 10 or isinstance(value, bool) or not isinstance(value, (int, float)) or value != value or value <= 0 or math.isinf(value):
            continue
        try:
            date.fromisoformat(day)
        except ValueError:
            continue
        seen[day] = (1.0 / value) if invert else float(value)
    return sorted(seen.items())


def months_back(d, n):
    y, m = d.year, d.month - n
    while m <= 0:
        y, m = y - 1, m + 12
    last = [31, 29 if (y % 4 == 0 and (y % 100 != 0 or y % 400 == 0)) else 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31][m - 1]
    return date(y, m, min(d.day, last))


def targets(last_iso):
    """{window: the day its anchor is looked for on or before}; 1D has no day (the bar before the last)."""
    d = date.fromisoformat(last_iso)
    out = {"1W": d - timedelta(days=7), "YTD": date(d.year - 1, 12, 31)}
    for w, n in MONTHS.items():
        out[w] = months_back(d, n)
    return {w: t.isoformat() for w, t in out.items()}


def at_or_before(series, day, slack=SLACK_DAYS):
    """(date, value) of the last point on or before `day`, or None when there is none within `slack` days of it."""
    lo, hi = 0, len(series)
    while lo < hi:
        mid = (lo + hi) // 2
        if series[mid][0] <= day:
            lo = mid + 1
        else:
            hi = mid
    if not lo:
        return None
    p = series[lo - 1]
    if slack is not None and (date.fromisoformat(day) - date.fromisoformat(p[0])).days > slack:
        return None
    return p


def anchors(series):
    """{window: [date, value]} for a series; a window whose anchor is missing is absent."""
    if len(series) < 2:
        return {}
    out = {"1D": list(series[-2])}
    if (date.fromisoformat(series[-1][0]) - date.fromisoformat(series[-2][0])).days > SLACK_DAYS:
        out.pop("1D")
    for w, day in targets(series[-1][0]).items():
        p = at_or_before(series[:-1], day)
        if p:
            out[w] = list(p)
    return out


def pct(now, then):
    return None if not then else (now / then - 1.0) * 100.0


def changes(series, kind="pct"):
    """({window: change}, {window: [anchor date, anchor value]}).  kind 'pct' = percent; 'diff' = now minus then (a yield, a spread)."""
    a = anchors(series)
    last = series[-1][1] if series else None
    out = {}
    for w in WINDOWS:
        if w in a:
            out[w] = pct(last, a[w][1]) if kind == "pct" else last - a[w][1]
    return out, a


def sma(values, n):
    return None if len(values) < n else sum(values[-n:]) / float(n)


def sigma_daily(values, bars=60):
    """Standard deviation of the last `bars` one-bar changes, in percent; None under twenty of them."""
    v = values[-(bars + 1):]
    r = [(v[i] / v[i - 1] - 1.0) * 100.0 for i in range(1, len(v)) if v[i - 1] > 0]
    if len(r) < 20:
        return None
    m = sum(r) / len(r)
    return math.sqrt(sum((x - m) ** 2 for x in r) / (len(r) - 1))


def year_range(series):
    """(low, high) of the closes in the last 365 days."""
    if not series:
        return None, None
    floor = (date.fromisoformat(series[-1][0]) - timedelta(days=365)).isoformat()
    vals = [v for d, v in series if d >= floor]
    return min(vals), max(vals)


def breaks(series, limit=JUMP, days=420):
    """Dates in the last `days` on which the series moved more than `limit` in one bar."""
    if not series:
        return []
    floor = (date.fromisoformat(series[-1][0]) - timedelta(days=days)).isoformat()
    return [series[i][0] for i in range(1, len(series)) if series[i][0] >= floor and abs(series[i][1] / series[i - 1][1] - 1.0) > limit]


def state_of(ch, last, ma50, ma200, under_high):
    """(state, why) from the dollar series.  Every condition of a boom or a dump must hold; the ones that fail are named."""
    m, q = ch.get("1M"), ch.get("3M")
    if m is None or q is None or ma50 is None or ma200 is None or under_high is None:
        return None, "not enough history to rate (a month, three months and 200 sessions are needed)"
    up = [("up over a month", m > 0), ("up over three months", q > 0), ("up %.0f%% in a month or %.0f%% in three" % (BIG_MONTH, BIG_QUARTER), m >= BIG_MONTH or q >= BIG_QUARTER),
          ("above its 50-day average", last > ma50), ("above its 200-day average", last > ma200), ("within %.0f%% of its 52-week high" % NEAR_HIGH, under_high <= NEAR_HIGH)]
    down = [("down over a month", m < 0), ("down over three months", q < 0), ("down %.0f%% in a month or %.0f%% in three" % (BIG_MONTH, BIG_QUARTER), m <= -BIG_MONTH or q <= -BIG_QUARTER),
            ("below its 50-day average", last < ma50), ("below its 200-day average", last < ma200), ("%.0f%% or more under its 52-week high" % FAR_FROM_HIGH, under_high >= FAR_FROM_HIGH)]
    if all(ok for _, ok in up):
        return "BOOMING", "; ".join(t for t, _ in up)
    if all(ok for _, ok in down):
        return "DUMPING", "; ".join(t for t, _ in down)
    if q > 0 and last > ma200:
        return "RISING", "up over three months and above its 200-day average; not booming: " + ", ".join("not " + t for t, ok in up if not ok)
    if q < 0 and last < ma200:
        return "FALLING", "down over three months and below its 200-day average; not dumping: " + ", ".join("not " + t for t, ok in down if not ok)
    return "MIXED", "three months %+.1f%% with the close %s its 200-day average" % (q, "above" if last > ma200 else "below")


def measure(series):
    """Everything read off one price series: last, date, changes, anchors, averages, range, state inputs."""
    if len(series) < 2:
        return None
    vals = [v for _, v in series]
    ch, an = changes(series)
    lo, hi = year_range(series)
    last = vals[-1]
    ma50, ma200 = sma(vals, 50), sma(vals, 200)
    sig = sigma_daily(vals)
    under = None if not hi else (1.0 - last / hi) * 100.0
    out = {"last": last, "date": series[-1][0], "ch": ch, "anchors": an, "ma50": ma50, "ma200": ma200, "low52": lo, "high52": hi, "under_high": under, "sigma": sig, "n": len(series)}
    out["z1d"] = None if not sig or ch.get("1D") is None else ch["1D"] / sig
    out["z1w"] = None if not sig or ch.get("1W") is None else ch["1W"] / (sig * math.sqrt(5.0))
    out["breaks"] = breaks(series)
    return out


def to_dollars(series, fx):
    """A local-currency series in dollars: each close times the dollar price of the currency on that day, or on the last day
    before it within a week.  Days with no currency price are left out."""
    if not fx:
        return []
    out = []
    for d, v in series:
        p = at_or_before(fx, d, slack=7)
        if p:
            out.append((d, v * p[1]))
    return out


def weekly(series):
    """The last close of each ISO week."""
    out = {}
    for d, v in series:
        y, w, _ = date.fromisoformat(d).isocalendar()
        out[(y, w)] = (d, v)
    return [out[k] for k in sorted(out)]


def beta(series, world, weeks=52, least=26):
    """Slope of the series' weekly changes on the world's, over the weeks both have; None under `least` weeks."""
    a = {date.fromisoformat(d).isocalendar()[:2]: v for d, v in weekly(series)}
    b = {date.fromisoformat(d).isocalendar()[:2]: v for d, v in weekly(world)}
    keys = sorted(set(a) & set(b))[-(weeks + 1):]
    xs, ys = [], []
    for i in range(1, len(keys)):
        k0, k1 = keys[i - 1], keys[i]
        if (k1[0] - k0[0]) * 53 + (k1[1] - k0[1]) > 2:
            continue
        xs.append(b[k1] / b[k0] - 1.0)
        ys.append(a[k1] / a[k0] - 1.0)
    if len(xs) < least:
        return None
    mx, my = sum(xs) / len(xs), sum(ys) / len(ys)
    var = sum((x - mx) ** 2 for x in xs)
    return None if var <= 0 else sum((x - mx) * (y - my) for x, y in zip(xs, ys)) / var


def spark(series, points=60):
    """The last `points` values, rounded to five significant figures, with the day the first one stands on."""
    tail = series[-points:]
    return [float("%.5g" % v) for _, v in tail], (tail[0][0] if tail else None)


def r(v, digits=2):
    return None if v is None else round(v, digits)


def rdict(d, digits=2):
    return {k: round(v, digits) for k, v in d.items() if v is not None}
