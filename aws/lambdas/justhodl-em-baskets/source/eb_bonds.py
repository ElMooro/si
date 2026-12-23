"""Dollar bonds of emerging and frontier governments, bond by bond.  Pure: no network, no bucket, no clock.

The bonds are the ones in BlackRock's own dated holdings of its dollar emerging-market bond fund (EMB): each one's price,
coupon, yield, duration and value on that day.  A country's return between two dates is the value-weighted return of the
bonds held on BOTH dates: price change plus the coupon earned in between, on the price then.  A bond priced under 50 earns
no coupon here: at that price it is in default or about to be.  A country's bonds count once each, countries equally."""
from datetime import date

import eb_core as C

LOW_PRICE = 50.0
CAP_SPREAD = 3000.0        # a yield worked out on a defaulted bond is a number, not a cost of borrowing


def month_day(raw):
    s = str(raw or "").strip()
    if len(s) == 8 and s.isdigit():
        return "%s-%s-%s" % (s[:4], s[4:6], s[6:])
    return s[:10] if len(s) >= 10 and s[4] == "-" else None


def num(v):
    try:
        x = float(str(v).replace(",", ""))
    except (TypeError, ValueError):
        return None
    return x if C.fin(x) else None


def country_return(old, new):
    """(percent, bonds) for one country between two days; rows are {isin: [price, coupon, value]}"""
    days = new["days"]
    top = bot = 0.0
    n = 0
    for k, (p0, c, w) in old["bonds"].items():
        q = new["bonds"].get(k)
        if not q or not p0 or not q[0] or not w:
            continue
        earn = (c or 0.0) * days / 365.0 if p0 >= LOW_PRICE else 0.0
        top += w * ((q[0] + earn) / p0 - 1.0)
        bot += w
        n += 1
    return (100.0 * top / bot, n) if bot > 0 else (None, 0)
