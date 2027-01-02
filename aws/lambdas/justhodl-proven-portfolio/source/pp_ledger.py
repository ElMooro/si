"""The paper book's arithmetic: which side a call is on, a day's return, and the whole record worked out again.

Until version 1.3.0 every call that was not the word DOWN was held as a buy, so names expected to lag the market
(UNDERPERFORM) and names with no call (NEUTRAL) were bought. A call to lag is a short here and no call is no position."""
import bisect

import call_side

RULE = 2


def side(direction):
    return call_side.side(direction, missing=0)


def close_at(series, day):
    """The last close on or before `day` from sorted [(day, close)]; None before the first or 10 days after the last."""
    i = bisect.bisect_right(series, (day, float("inf"))) - 1
    return series[i][1] if i >= 0 else None


def day_return(positions, price_then, price_now):
    """(fraction, share of the held weight that had no price)."""
    total = missing = held = 0.0
    for p in positions or []:
        s, w = side(p.get("direction")), float(p.get("weight_pct") or 0)
        if not s or not w:
            continue
        held += w
        a, b = price_then(p), price_now(p)
        if a and b:
            total += s * w / 100.0 * (b / a - 1.0)
        else:
            missing += w
    return total, (missing / held if held else 0.0)


def replay(rows, closes):
    """The record again from each day's own positions. `closes` = {ticker: sorted [(day, close)]}; where a ticker has none,
    the two marks the book itself wrote down are used. The old figure of every day is kept beside the new one."""
    out, nav = [], 100.0
    for i, r in enumerate(rows):
        ret = gap = None
        if i:
            prev = rows[i - 1]
            marks = {p["ticker"]: p.get("mark") for p in r.get("positions") or []}
            both = lambda p, day, own: close_at(closes[p["ticker"]], day) if closes.get(p["ticker"]) else own
            ret, gap = day_return(prev.get("positions"),
                                  lambda p: both(p, prev["date"], p.get("mark") if marks.get(p["ticker"]) else None),
                                  lambda p: both(p, r["date"], marks.get(p["ticker"]) if p.get("mark") else None))
            nav *= 1.0 + ret
        out.append({**r, "nav_before_1_3": r.get("nav_before_1_3", r.get("nav")), "nav": round(nav, 4),
                    "day_ret_pct": None if ret is None else round(ret * 100, 3), "no_price_share": None if gap is None else round(gap, 3)})
    return out
