"""Dates on which someone has to trade: quarter-ends, options expiries, index changes. Pure, no network.

Holidays come from the exchange's own rules, so any year works. The rules are checked in the tests against the sessions the
S&P 500 really traded since 1996. Two expiries people often get wrong are handled here: when the third Friday is a holiday
(Good Friday, or Juneteenth since 2022) the expiry is the Thursday before it."""
from datetime import date, timedelta

ONE = timedelta(days=1)
# full-day closures no rule predicts
SPECIAL = {date(2001, 9, 11), date(2001, 9, 12), date(2001, 9, 13), date(2001, 9, 14), date(2004, 6, 11), date(2007, 1, 2),
           date(2012, 10, 29), date(2012, 10, 30), date(2018, 12, 5), date(2025, 1, 9), date(1994, 4, 27)}


def easter(y):
    a, b, c = y % 19, y // 100, y % 100
    d, e = b // 4, b % 4
    g = (8 * b + 13) // 25
    h = (19 * a + b - d - g + 15) % 30
    i, k = c // 4, c % 4
    m = (32 + 2 * e + 2 * i - h - k) % 7
    n = (a + 11 * h + 22 * m) // 451
    mo, da = divmod(h + m - 7 * n + 114, 31)
    return date(y, mo, da + 1)


def nth(y, m, wd, n):
    """the n-th weekday wd (Monday 0) of a month; n = -1 is the last one"""
    if n > 0:
        d = date(y, m, 1)
        return d + timedelta(days=(wd - d.weekday()) % 7 + 7 * (n - 1))
    d = month_last(y, m)
    return d - timedelta(days=(d.weekday() - wd) % 7)


def month_last(y, m):
    return date(y + (m == 12), m % 12 + 1, 1) - ONE


def _seen(d, new_year=False):
    """a holiday on a Saturday is kept on Friday, on a Sunday on Monday; New Year's Day on a Saturday is not kept"""
    if d.weekday() == 5:
        return None if new_year else d - ONE
    return d + ONE if d.weekday() == 6 else d


_H = {}


def holidays(y):
    if y not in _H:
        h = {_seen(date(y, 1, 1), True), nth(y, 2, 0, 3), easter(y) - timedelta(days=2), nth(y, 5, 0, -1), _seen(date(y, 7, 4)),
             nth(y, 9, 0, 1), nth(y, 11, 3, 4), _seen(date(y, 12, 25))}
        if y >= 1998:
            h.add(nth(y, 1, 0, 3))
        if y >= 2022:
            h.add(_seen(date(y, 6, 19)))
        _H[y] = {d for d in h if d} | {d for d in SPECIAL if d.year == y}
    return _H[y]


def is_open(d):
    return d.weekday() < 5 and d not in holidays(d.year)


def half_day(d):
    """1 PM closes: the day after Thanksgiving, Christmas Eve, and the day before Independence Day"""
    if not is_open(d):
        return False
    return d == nth(d.year, 11, 3, 4) + ONE or (d.month, d.day) == (12, 24) or ((d.month, d.day) == (7, 3) and d.weekday() < 4)


def back(d):
    while not is_open(d):
        d -= ONE
    return d


def ahead(d):
    while not is_open(d):
        d += ONE
    return d


def shift(d, n):
    """n sessions later (or earlier)"""
    step = ONE if n > 0 else -ONE
    for _ in range(abs(n)):
        d += step
        while not is_open(d):
            d += step
    return d


def sessions(a, b):
    """sessions after a, up to and including b (negative when b is before a)"""
    if b < a:
        return -sessions(b, a)
    n, d = 0, a
    while d < b:
        d += ONE
        n += is_open(d)
    return n


def month_end(y, m):
    return back(month_last(y, m))


def quarter_end(d):
    """the last session of the quarter that holds d; the next quarter's once that session is over"""
    m = (d.month - 1) // 3 * 3 + 3
    q = month_end(d.year, m)
    return q if d <= q else quarter_end(q + timedelta(days=12))


def prior_quarter_end(q):
    y, m = (q.year, q.month - 3) if q.month > 3 else (q.year - 1, 12)
    return month_end(y, m)


def add_month(y, m, k):
    t = y * 12 + m - 1 + k
    return t // 12, t % 12 + 1


def expiry(y, m):
    """the monthly expiry: the third Friday, or the session before it when the market is closed that day"""
    return back(nth(y, m, 4, 3))


def vix_expiry(y, m):
    """VIX futures and options settle 30 days before the next month's third Friday"""
    y2, m2 = add_month(y, m, 1)
    third = nth(y2, m2, 4, 3)
    return back((third if is_open(third) else back(third)) - timedelta(days=30))


def kind_of_expiry(m):
    return "quarterly" if m in (3, 6, 9, 12) else "monthly"


def months_from(d, n):
    return [add_month(d.year, d.month, k) for k in range(n)]


def coming(today, months=7):
    """every dated thing in the next months, oldest first: {date, kind, title, sub}"""
    ev = []

    def put(d, kind, title, sub):
        if d >= today:
            ev.append({"date": d.isoformat(), "kind": kind, "title": title, "sub": sub, "sessions": sessions(today, d)})
    for y, m in months_from(today, months):
        q, last, ex = m % 3 == 0, month_end(y, m), expiry(y, m)
        put(last, "quarter_end" if q else "month_end", "Year-end" if m == 12 else "Quarter-end" if q else "Month-end",
            "pensions and balanced funds go back to their mix; books close" if q else "the smaller, monthly version of the same trades")
        put(ex, "opex_q" if q else "opex_m", "Quarterly options expiry" if q else "January options expiry" if m == 1 else "Monthly options expiry",
            "index futures, index options and stock options end together" if q else "two-year-old long-dated options end too" if m == 1 else "stock, fund and index options end")
        put(vix_expiry(y, m), "vix", "VIX futures and options settle", "set by that morning's S&P 500 option prices")
        if q:
            put(ex, "index", "S&P 500 rebalance, Nasdaq-100 %s" % ("yearly change of members" if m == 12 else "quarterly rebalance"), "index funds trade at the close")
        if m == 6:
            put(back(nth(y, 6, 4, 4)), "index", "Russell yearly change of members", "usually the fourth Friday of June; FTSE Russell confirms")
        if m == 12:
            put(back(nth(y, 12, 4, 2)), "index", "Russell December change of members", "twice a year since 2026")
        if m in (2, 5, 8, 11):
            put(last, "index", "MSCI index review takes effect", "index funds trade at the close; FTSE Russell and MSCI confirm")
    return sorted(ev, key=lambda e: (e["date"], e["kind"]))
