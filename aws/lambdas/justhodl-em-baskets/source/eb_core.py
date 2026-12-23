"""The arithmetic of the four baskets.  Pure: no network, no bucket, no clock.

A basket is an index worth 100 at its first month end.  At every month end its members are weighted equally again; inside a
month each keeps the weight its own move gives it.  A member counts from the month after it joined the published list to the
month it left.  A member with no quote is left out of that month and counted as missing; nothing is filled in."""
import math
from bisect import bisect_right
from datetime import date, timedelta

WINDOWS = ("1D", "1W", "1M", "3M", "6M", "YTD", "1Y")
MONTHS = {"1M": 1, "3M": 3, "6M": 6, "1Y": 12}
SLACK = 10


def fin(v):
    return isinstance(v, (int, float)) and not isinstance(v, bool) and math.isfinite(v)


def rnd(v, n=5):
    """n significant digits"""
    if not fin(v):
        return None
    if v == 0:
        return 0
    return round(v, max(0, n - 1 - int(math.floor(math.log10(abs(v))))))


def month_add(m, k):
    y, x = int(m[:4]), int(m[5:7]) - 1 + k
    return "%04d-%02d" % (y + x // 12, x % 12 + 1)


def months_between(a, b):
    out = []
    while a <= b:
        out.append(a)
        a = month_add(a, 1)
    return out


def month_end(m):
    return (date.fromisoformat(month_add(m, 1) + "-01") - timedelta(days=1)).isoformat()


def back(day, months):
    m = month_add(day[:7], -months)
    return min(m + day[7:], month_end(m))


def members_on(table, month):
    """[(country, currency)] on the list in that month"""
    return [(c, k) for c, k, spans in table if any(a <= month and (b is None or month <= b) for a, b in spans)]


# ------------------------------------------------------------------------------------------------ prices
def clean_prints(series, jump=0.03, times=8.0, undone=0.01, managed=0.002, days=8):
    """(series without bad prints, days left out).  A bad print is a close that jumps by 3% or more, and by eight times the
    currency's own usual day (the last 60 closes), and that the very next close takes back to within 1%: another source's
    quote.  Where the usual day is under 0.2% (a managed currency) such a quote may stand up to `days` closes.  A free
    currency's crash and rebound over a few days (the won in October 2008, the rouble in December 2014) is a move, not a bad
    print, and is kept; so is any move that stays, and the last closes, which nothing has confirmed yet."""
    out, dropped, i, n, moved = list(series[:1]), [], 1, len(series), []
    while i < n:
        d, v = series[i]
        base = out[-1][1]
        size = abs(v / base - 1)
        if size >= jump:
            q = sorted(moved[-60:])
            usual = 1.4826 * q[len(q) // 2] if len(q) >= 20 else 0.0
            if size >= times * usual:
                far = days if usual < managed else 1
                k = next((j for j in range(i + 1, min(n, i + 1 + far)) if abs(series[j][1] / base - 1) <= undone), None)
                if k is not None:
                    dropped += [x[0] for x in series[i:k]]
                    i = k
                    continue
        out.append((d, v))
        moved.append(size)
        i += 1
    return out, dropped


def join(monthly, daily, start="2008-01", agree=0.03, run=6):
    """One series per currency (units for one dollar): the BIS's month-ends first, the daily closes from the first month after
    which the two agree within 3% for six months running (some daily quotes begin with years of a frozen or an old rate).
    -> ([(day, value)], month the daily closes begin or None)"""
    me = {d[:7]: v for d, v in monthly if fin(v) and v > 0}
    last = {}
    for d, v in daily:
        last[d[:7]] = v
    cut = None
    if last:
        ms = [m for m in sorted(last) if m >= start]
        good = 0
        for m in ms:
            if m in me:
                good = good + 1 if abs(last[m] / me[m] - 1) <= agree else 0
                if good >= run:
                    cut = month_add(m, -(run - 1))
                    break
        if cut is None and not me and ms:
            cut = ms[0]
    head = [(month_end(m), v) for m, v in sorted(me.items()) if cut is None or m <= cut]
    tail = [(d, v) for d, v in daily if cut is not None and d[:7] > cut]
    return head + tail, cut


def at(series_d, series_v, day, slack=SLACK):
    """last value on or before `day`, at most `slack` days older"""
    i = bisect_right(series_d, day) - 1
    if i < 0 or (date.fromisoformat(day) - date.fromisoformat(series_d[i])).days > slack:
        return None
    return series_v[i]


# ------------------------------------------------------------------------------------------------ the basket
def basket(prices, members, first, last_day, daily_from, calendar):
    """prices {country: ([days], [value in dollars of one unit])}, members(month) -> [country]; calendar = the daily sessions.
    -> {d, v, n (members used), missing (members with no quote)}: month ends up to `daily_from`, every session after it."""
    d, v, used, miss = [month_end(first)], [100.0], [None], [None]
    level = 100.0
    for m in months_between(month_add(first, 1), last_day[:7]):
        prev, end = month_end(month_add(m, -1)), min(month_end(m), last_day)
        base = {k: at(*prices[k], prev) for k in members(m) if k in prices}
        base = {k: b for k, b in base.items() if b}
        days = [x for x in calendar if prev < x <= end] if m >= daily_from else [end]
        live = [k for k in base if at(*prices[k], end)]                    # quoted at both ends
        if not live:
            continue
        for x in days:
            # the latest close of this month, or the month-end the month began from (a currency with month-end prints only)
            r = [at(*prices[k], x, 40) / base[k] for k in live]
            d.append(x)
            v.append(level * sum(r) / len(r))
            used.append(len(live))
            miss.append(len(members(m)) - len(live))
        level = v[-1]
    if used and used[0] is None and len(used) > 1:
        used[0], miss[0] = used[1], miss[1]
    return {"d": d, "v": v, "n": used, "missing": miss}


def moves(d, v, kind="pct"):
    """{window: change} at the last point; percent, or a difference for yields and spreads"""
    out = {}
    if len(d) < 2:
        return out
    last, now = d[-1], v[-1]
    want = {"1D": d[-2] if (date.fromisoformat(last) - date.fromisoformat(d[-2])).days <= 5 else None,
            "1W": (date.fromisoformat(last) - timedelta(days=7)).isoformat(), "YTD": "%d-12-31" % (int(last[:4]) - 1)}
    want.update({w: back(last, k) for w, k in MONTHS.items()})
    for w in WINDOWS:
        b = at(d, v, want[w], SLACK if w != "1W" else 5) if want.get(w) else None
        if fin(b) and (b or kind != "pct"):
            out[w] = (now / b - 1) * 100 if kind == "pct" else now - b
    return out


def year_change(d, v, kind="pct"):
    """[(day, change from a year before)]"""
    out = []
    for x, now in zip(d, v):
        b = at(d, v, back(x, 12), 35 if len(d) < 400 else 12)
        if fin(b) and fin(now) and (b or kind != "pct"):
            out.append((x, (now / b - 1) * 100 if kind == "pct" else now - b))
    return out


def month_ends(d, v):
    out = {}
    for x, y in zip(d, v):
        if fin(y):
            out[x[:7]] = y
    return out


def drawdown(d, v):
    """{now, worst, worst_on} against the highest level so far, percent"""
    hi, worst, on = -1e9, 0.0, None
    for x, y in zip(d, v):
        hi = max(hi, y)
        q = (y / hi - 1) * 100
        if q < worst:
            worst, on = q, x
    return {"now": (v[-1] / hi - 1) * 100, "worst": worst, "worst_on": on}


def pct_rank(vals, now):
    vals = [x for x in vals if fin(x)]
    return 100.0 * sum(1 for x in vals if x <= now) / len(vals) if len(vals) >= 24 else None


def corr(a, b):
    n = len(a)
    if n < 24:
        return None
    ma, mb = sum(a) / n, sum(b) / n
    sa, sb = math.sqrt(sum((x - ma) ** 2 for x in a)), math.sqrt(sum((y - mb) ** 2 for y in b))
    return sum((x - ma) * (y - mb) for x, y in zip(a, b)) / (sa * sb) if sa and sb else None


# ------------------------------------------------------------------------------------------------ has it warned of falls in the S&P 500?
SPLIT = "2010-12"
FALL, AHEAD = -7.0, 3


def warn_test(me, spx, up_is_bad=False, shifts=200, rule=None):
    """Three plain warnings fixed before looking, read at month ends, against the S&P 500 over the next three months:
      drop   the basket's three-month move is among the worst fifth of everything seen up to then (60 months at least)
      trend  the basket stands on the wrong side of its own ten-month average
      year   the basket is worse than a year before
    Chosen on nothing: all three are listed.  A fall = the S&P 500's lowest month end in the next three is 7% or more below.
    Luck check: the same warnings moved in time by every possible number of months; p = how often a moved copy did as well."""
    ms = [m for m in sorted(me) if m in spx]
    v = [me[m] for m in ms]
    s = -1 if up_is_bad else 1

    def ch(i, k):
        return None if i < k else ((v[i] / v[i - k] - 1) * 100 if not up_is_bad else v[i] - v[i - k])
    sig = {"drop": [], "trend": [], "year": []}
    seen = []
    for i in range(len(ms)):
        c = ch(i, 3)
        if c is None:
            sig["drop"].append(None)
        else:
            c *= s
            sig["drop"].append(None if len(seen) < 60 else c <= sorted(seen)[len(seen) // 5])
            seen.append(c)
        sig["trend"].append(None if i < 9 else s * (v[i] - sum(v[i - 9:i + 1]) / 10) < 0)
        y = ch(i, 12)
        sig["year"].append(None if y is None else s * y < 0)
    fut, ret = [], []
    keys = sorted(spx)
    pos = {m: i for i, m in enumerate(keys)}
    for m in ms:
        i = pos[m]
        nxt = [spx[k] for k in keys[i + 1:i + 1 + AHEAD]]
        ok = len(nxt) == AHEAD
        fut.append((min(nxt) / spx[m] - 1) * 100 <= FALL if ok else None)
        ret.append((nxt[-1] / spx[m] - 1) * 100 if ok else None)
    out = {}
    for name, g in sig.items():
        parts = {}
        for label, keep in (("early", lambda m: m <= SPLIT), ("late", lambda m: m > SPLIT)):
            ix = [i for i, m in enumerate(ms) if keep(m) and g[i] is not None and fut[i] is not None]
            on = [i for i in ix if g[i]]
            off = [i for i in ix if not g[i]]
            starts = sum(1 for a, i in enumerate(ix) if g[i] and (a == 0 or not g[ix[a - 1]]))
            row = {"months": len(ix), "warned": len(on), "spells": starts, "from": ms[ix[0]] if ix else None, "to": ms[ix[-1]] if ix else None}
            if len(on) >= 6 and len(off) >= 6:
                rate = lambda q: 100.0 * sum(1 for i in q if fut[i]) / len(q)   # noqa: E731
                gap = rate(on) - rate(off)
                G, F, n, hit = [bool(g[i]) for i in ix], [bool(fut[i]) for i in ix], len(ix), 0
                turns = range(6, n - 5) if n <= shifts + 11 else range(6, n - 5, max(1, (n - 11) // shifts))
                for k in turns:
                    a = [F[i] for i in range(n) if G[(i + k) % n]]
                    b = [F[i] for i in range(n) if not G[(i + k) % n]]
                    hit += (100.0 * sum(a) / len(a) - 100.0 * sum(b) / len(b)) >= gap - 1e-9
                row.update(fall_on=rate(on), fall_off=rate(off), next_on=sum(ret[i] for i in on) / len(on),
                           next_off=sum(ret[i] for i in off) / len(off), p=hit / max(1, len(turns)))
            parts[label] = row
        now = next((g[i] for i in range(len(g) - 1, -1, -1) if g[i] is not None), None)
        out[name] = dict(parts, now=now, verdict=judge(parts))
    return out


def judge(parts):
    def held(p):
        return p.get("p") is not None and p["spells"] >= 5 and p["p"] <= 0.10 and p["fall_on"] > p["fall_off"]
    a, b = parts["early"], parts["late"]
    if a.get("p") is None and b.get("p") is None:
        return "too few"
    if held(a) and held(b):
        return "edge"
    if a.get("p") is None and held(b):
        return "later only"
    if held(a) or held(b):
        return "one period only"
    return "no edge"
