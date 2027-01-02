"""The COT desk's arithmetic. Pure functions on lists; no I/O, no clock.

A series here is two parallel lists: `ords` (day numbers of the report dates, ascending) and `values` (a number or None
per report). None means the CFTC's row did not give the figure; it is never replaced by a zero and never ranked.
"""
from bisect import bisect_right
import math

MIN_OBS = 26            # fewest earlier weeks a rank needs (the scanner's rule since v2)
COVER = 0.9             # a window is ranked only when the market's history spans this share of it
WINDOWS = (("1y", 52), ("3y", 156), ("5y", 260), ("10y", 520), ("all", None))


def finite(x):
    return isinstance(x, (int, float)) and not isinstance(x, bool) and math.isfinite(x)


def midrank(prior, value):
    """Where `value` stands among `prior`, 0-100: the share below it plus half the share equal to it (v2's rule)."""
    if not prior or not finite(value):
        return None
    below = sum(1 for v in prior if v < value)
    equal = sum(1 for v in prior if v == value)
    return round(100.0 * (below + 0.5 * equal) / len(prior), 1)


def net(longs, shorts):
    return [(a - b) if (a is not None and b is not None) else None for a, b in zip(longs, shorts)]


def share(values, oi):
    """Each value as a fraction of open interest; None where either is missing or open interest is not positive."""
    return [(v / o) if (v is not None and o is not None and o > 0) else None for v, o in zip(values, oi)]


def prior_window(ords, values, i, weeks):
    """The observations before index i inside `weeks` weeks of it (None = all of history), or None when they cannot be
    ranked against: fewer than MIN_OBS, or a history that does not reach back COVER of the window."""
    if i < 0:
        i += len(ords)
    if i <= 0 or i >= len(ords):
        return None
    if weeks is None:
        prior = [v for v in values[:i] if v is not None]
        return prior if len(prior) >= MIN_OBS else None
    floor = ords[i] - 7 * weeks
    first = next((ords[j] for j in range(i) if values[j] is not None), None)
    if first is None or first > ords[i] - int(7 * weeks * COVER):
        return None
    prior = [values[j] for j in range(i) if ords[j] >= floor and values[j] is not None]      # the week exactly `weeks` back is in
    return prior if len(prior) >= MIN_OBS else None


def ranks(ords, values, i=-1):
    """{window: percentile or None} of the observation at i against each window before it."""
    if i < 0:
        i += len(ords)
    cur = values[i] if 0 <= i < len(values) else None
    out = {}
    for name, weeks in WINDOWS:
        prior = prior_window(ords, values, i, weeks) if cur is not None else None
        out[name] = midrank(prior, cur) if prior else None
    return out


def zscore(prior, value):
    if not prior or len(prior) < MIN_OBS or not finite(value):
        return None
    mean = sum(prior) / len(prior)
    var = sum((v - mean) ** 2 for v in prior) / len(prior)
    if var <= 0:
        return None
    return round((value - mean) / math.sqrt(var), 2)


def back(ords, i, days, slack=1, tol=7):
    """Index of the observation `days` before the one at i: the latest at or before that day (a day's slack for a
    report dated a day off around a holiday), and no more than `tol` days older than it. None when there is none."""
    if i < 0:
        i += len(ords)
    target = ords[i] - days
    j = bisect_right(ords, target + slack, 0, i) - 1
    if j < 0 or target - ords[j] > tol:
        return None
    return j


def change(ords, values, i, days):
    """values[i] minus the value `days` before it, or None."""
    if i < 0:
        i += len(ords)
    j = back(ords, i, days)
    if j is None or values[i] is None or values[j] is None:
        return None
    return values[i] - values[j]


def weekly_changes(ords, values, upto=None):
    """[(index, change)] for each observation that has one a week before it."""
    out = []
    for i in range(1, len(ords) if upto is None else upto + 1):
        d = change(ords, values, i, 7)
        if d is not None:
            out.append((i, d))
    return out


def streak(ords, values, i=-1):
    """How many weeks running the series has moved the same way as its latest move: +n rising, -n falling, 0 none."""
    if i < 0:
        i += len(ords)
    n, sign = 0, 0
    while i > 0:
        d = change(ords, values, i, 7)
        if d is None or d == 0:
            break
        s = 1 if d > 0 else -1
        if sign and s != sign:
            break
        sign = s
        n += 1
        j = back(ords, i, 7)
        if j is None:
            break
        i = j
    return n * sign


def last_flip(ords, values, i=-1):
    """The latest change of sign of a net position up to i: {"weeks": weeks since, "now": it happened in the latest
    week, "to": "long" | "short", "date_index": index} or None when it never changed sign in the history held."""
    if i < 0:
        i += len(ords)
    cur = None
    k = i
    while k >= 0 and (values[k] is None or values[k] == 0):
        k -= 1
    if k < 0:
        return None
    cur = values[k] > 0
    j = k - 1
    while j >= 0:
        v = values[j]
        if v is not None and v != 0 and (v > 0) != cur:
            first = j + 1
            while first <= k and (values[first] is None or values[first] == 0):
                first += 1
            return {"weeks": int(round((ords[i] - ords[first]) / 7.0)), "now": first == i, "to": "long" if cur else "short", "date_index": first}
        j -= 1
    return None


def rolling_rank(ords, values, weeks=156, min_obs=78):
    """For every week, where it stood among the `weeks` weeks before it - what a reader could have known that week.
    None until `min_obs` earlier weeks exist in the window."""
    out = [None] * len(ords)
    start = 0
    for i in range(len(ords)):
        v = values[i]
        floor = ords[i] - 7 * weeks
        while start < i and ords[start] < floor:
            start += 1
        if v is None:
            continue
        prior = [values[j] for j in range(start, i) if values[j] is not None]
        if len(prior) >= min_obs:
            out[i] = midrank(prior, v)
    return out


def median(xs):
    xs = sorted(xs)
    if not xs:
        return None
    mid = len(xs) // 2
    return xs[mid] if len(xs) % 2 else (xs[mid - 1] + xs[mid]) / 2.0


def spaced(indexes, ords, gap_days):
    """Of the weeks given, the first of each run: a week counts only when it is `gap_days` or more after the last counted."""
    out, last = [], None
    for i in indexes:
        if last is None or ords[i] - last >= gap_days:
            out.append(i)
            last = ords[i]
    return out


JUMP = 0.25                           # a one-day move this large in a banked price is a contract roll or a dislocation


def jump_days(p_ords, p_closes, size=JUMP):
    """The days a price moved by more than `size` from the close before. Pure."""
    return [p_ords[i] for i in range(1, len(p_closes)) if p_closes[i - 1] > 0 and abs(p_closes[i] / p_closes[i - 1] - 1.0) > size]


def what_followed(ords, values, p_ords, p_closes, high=95.0, low=5.0, weeks=156, min_obs=78, horizons=(4, 13, 26),
                  gap_weeks=13, release_days=3, entry_wait=10, exit_age=10, mark_jumps=True):
    """What the price did after the weeks a positioning series stood at an extreme of its own trailing window.

    The rank of each week uses only the `weeks` weeks before it. The price is taken at the first close AFTER the
    report's normal publication day (the report date plus `release_days`), so nothing is counted that could not have
    been acted on; the change is to the last close on or before that day plus 4, 13 and 26 weeks. Weeks at an extreme
    come in runs, so an episode is the first week of a run (`gap_weeks` apart). `base` is every ranked week.

    A banked futures price is the nearest contract, not adjusted for the roll, and one market has printed below zero:
    a window that holds a one-day move of more than a quarter is counted like any other and marked (`jump`), so a
    reader can see which figures a roll or a dislocation sits inside. `mark_jumps` is for those prices only: a cash
    index, a currency or a coin has no roll, and a large day in it is the market itself.

    Returns None when fewer than 104 weeks can be ranked and priced."""
    rank = rolling_rank(ords, values, weeks, min_obs)
    jumps = jump_days(p_ords, p_closes) if mark_jumps else []
    rows = []
    for i, r in enumerate(rank):
        if r is None:
            continue
        k = bisect_right(p_ords, ords[i] + release_days)
        if k >= len(p_ords) or p_ords[k] - (ords[i] + release_days) > entry_wait:
            continue
        entry_day, entry = p_ords[k], p_closes[k]
        fwd, marked = {}, []
        for h in horizons:
            m = bisect_right(p_ords, entry_day + 7 * h) - 1
            if m > k and (entry_day + 7 * h) - p_ords[m] <= exit_age:
                fwd[h] = p_closes[m] / entry - 1.0
                a = bisect_right(jumps, entry_day)
                if a < len(jumps) and jumps[a] <= p_ords[m]:
                    marked.append(h)
        rows.append((i, r, entry_day, fwd, marked))
    if len(rows) < 104:
        return None

    def stats(sample):
        out = {}
        for h in horizons:
            xs = [fwd[h] for _, _, _, fwd, _ in sample if h in fwd]
            out[str(h)] = {"n": len(xs), "up": sum(1 for x in xs if x > 0), "median_pct": round(100 * median(xs), 2) if xs else None,
                           "mean_pct": round(100 * sum(xs) / len(xs), 2) if xs else None,
                           "worst_pct": round(100 * min(xs), 2) if xs else None, "best_pct": round(100 * max(xs), 2) if xs else None}
            held = sum(1 for _, _, _, fwd, marked in sample if h in fwd and h in marked)
            if held:
                out[str(h)]["jump"] = held                   # windows that hold a roll or a dislocation
        return out
    by_index = {i: (r, entry_day, fwd, marked) for i, r, entry_day, fwd, marked in rows}
    out = {"first_week_index": rows[0][0], "weeks_ranked": len(rows), "base": stats(rows)}
    for name, test in (("high", lambda r: r >= high), ("low", lambda r: r <= low)):
        hits = [i for i, r, _, _, _ in rows if test(r)]
        picked = spaced(hits, ords, 7 * gap_weeks)
        sample = [(i,) + by_index[i] for i in picked]
        out[name] = {"weeks": len(hits), "episodes": len(picked), "after": stats(sample),
                     "list": [dict({"i": i, "rank": by_index[i][0], "fwd": {str(h): round(100 * v, 2) for h, v in by_index[i][2].items()}},
                                   **({"jump": [str(h) for h in by_index[i][3]]} if by_index[i][3] else {})) for i in picked]}
    return out


def oi_price_regime(price_change, oi_change):
    """The textbook reading of a price move beside a move in open interest."""
    if price_change is None or oi_change is None or price_change == 0 or oi_change == 0:
        return None
    if price_change > 0:
        return "new buying" if oi_change > 0 else "short covering"
    return "new selling" if oi_change > 0 else "long liquidation"


def r(x, n=2):
    return round(x, n) if finite(x) else None
