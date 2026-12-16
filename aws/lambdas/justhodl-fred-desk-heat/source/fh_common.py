"""Shared arithmetic of justhodl-fred-desk-heat (pure: no network, no AWS). Rows are [(YYYY-MM-DD, float), ...] sorted."""
from bisect import bisect_right
from datetime import date, timedelta
import math


def f(v):
    try:
        x = float(v)
    except (TypeError, ValueError):
        return None
    return x if math.isfinite(x) else None


def clean(rows):
    """[[date, value], ...] in any order, with blanks and repeats -> sorted [(date, value)], the last print of a date kept."""
    out = {}
    for r in rows or []:
        if not isinstance(r, (list, tuple)) or len(r) < 2 or not r[0]:
            continue
        v = f(r[1])
        if v is None:
            continue
        out[str(r[0])[:10]] = v
    return sorted(out.items())


def d2(s):
    return date(int(s[:4]), int(s[5:7]), int(s[8:10]))


def shift(day, days):
    return (d2(day) - timedelta(days=days)).isoformat()


class Line:
    """A series with fast at-or-before lookups."""

    def __init__(self, rows):
        self.rows = list(rows)
        self.dates = [d for d, _ in self.rows]

    def __len__(self):
        return len(self.rows)

    @property
    def first(self):
        return self.rows[0] if self.rows else (None, None)

    @property
    def last(self):
        return self.rows[-1] if self.rows else (None, None)

    def at(self, day, tolerance=None):
        """(date, value) of the last print on or before day; None when there is none, or it is more than tolerance days older."""
        i = bisect_right(self.dates, day) - 1
        if i < 0:
            return None
        d, v = self.rows[i]
        if tolerance is not None and (d2(day) - d2(d)).days > tolerance:
            return None
        return d, v

    def back(self, days, tolerance=None):
        """the print `days` calendar days before the last one (at or before)."""
        if not self.rows:
            return None
        return self.at(shift(self.rows[-1][0], days), tolerance)


def pct(new, old):
    if new is None or old is None or old == 0:
        return None
    if (old < 0) != (new < 0) and new != 0:
        return None
    return (new / old - 1.0) * 100.0 if old > 0 else (new / old - 1.0) * 100.0


def rnd(v, n=2):
    return None if v is None else round(v, n)


def month_ends(rows, start="1900-01"):
    """{YYYY-MM: value of the last print in that month} as a sorted list of [YYYY-MM, value]."""
    out = {}
    for d, v in rows:
        if d[:7] >= start:
            out[d[:7]] = v
    return sorted(out.items())


def year_ends(rows):
    out = {}
    for d, v in rows:
        out[d[:4]] = (d, v)
    return out


def rank_pct(sorted_values, v):
    """share (0-100) of the record at or below v."""
    if v is None or not sorted_values:
        return None
    return round(100.0 * bisect_right(sorted_values, v) / len(sorted_values), 1)


def expanding_rank(values):
    """for each position, the share of the record up to and including it that is at or below it (no look-ahead)."""
    import bisect
    seen, out = [], []
    for v in values:
        if v is None:
            out.append(None)
            continue
        bisect.insort(seen, v)
        out.append(round(100.0 * bisect_right(seen, v) / len(seen), 1) if len(seen) >= 12 else None)
    return out


def splice(new, old, tolerance=0.03, gap_days=21):
    """old prints before the first new print, kept only when the two agree where they meet (within tolerance), so a line
    can reach back before its own start. Returns (rows, note) - note is None when nothing was joined."""
    if not new or not old:
        return list(new), None
    start = new[0][0]
    common = dict(old)
    both = [(d, v, common[d]) for d, v in new if d in common][:8]
    if both:
        ratios = [o / n for d, n, o in both if n]
        if not ratios or max(abs(r - 1) for r in ratios) > tolerance:
            return list(new), None
        gap = max(abs(r - 1) for r in ratios)
        where = both[0][0]
    else:
        before = [r for r in old if r[0] < start]
        if not before or (d2(start) - d2(before[-1][0])).days > gap_days or not new[0][1]:
            return list(new), None
        gap = abs(before[-1][1] / new[0][1] - 1)
        if gap > tolerance:
            return list(new), None
        where = before[-1][0]
    joined = [r for r in old if r[0] < start] + list(new)
    return joined, {"from": old[0][0], "to": start, "gap_pct": round(gap * 100, 2), "checked_at": where}
