"""Split repair for the upside radar's close rings (pure, no AWS).

The rings are built one session at a time from the grouped day file, so every close is the price as it printed that
day. When a company splits, every close before the split stays in the old share count and the ring shows a crash
(KLA's 2026 split read as -88% on a year) or a jump (a 1-for-10 reverse split read as +900%). This module rebases the
closes before a recorded split so the whole ring is in today's share count.

A split event is (date, numerator, denominator) as FMP records it: 2-for-1 is 2/1, so the price after is
denominator / numerator = 0.5 of the price before. Each event is applied once: the caller keeps `applied`
{ticker: [date, ...]} in its state, and an event already listed is never applied again.
"""
import math
from datetime import date, timedelta

MIN_LN = math.log(1.25)      # a split smaller than 5-for-4 sits inside ordinary daily moves: left alone
MATCH_LN = math.log(1.45)    # the ring's one-day ratio must land within x1.45 of the split's price factor
JUMP_LO, JUMP_HI = 0.56, 1.8  # a one-day ratio outside these is a jump worth asking about


def weekdays_between(first_iso, last_iso):
    """Weekdays from first to last, both included (0 when first is after last)."""
    try:
        d0, d1 = date.fromisoformat(first_iso[:10]), date.fromisoformat(last_iso[:10])
    except (TypeError, ValueError):
        return None
    n, d = 0, d0
    while d <= d1:
        if d.weekday() < 5:
            n += 1
        d += timedelta(days=1)
    return n


def factor_of(num, den):
    try:
        num, den = float(num), float(den)
    except (TypeError, ValueError):
        return None
    if num <= 0 or den <= 0:
        return None
    return den / num


def find_jump(ring, split_iso, last_iso, factor):
    """Index i of the ring's first close after the split (ring[i] / ring[i-1] close to `factor`), or None. The ring's
    last close is the session `last_iso`; holidays put the split a few places nearer the end than weekdays alone say."""
    k = weekdays_between(split_iso, last_iso)
    n = len(ring)
    if k is None or k <= 0 or k >= n:
        return None
    guess = n - k
    best, best_err = None, None
    for i in range(max(1, guess - 3), min(n, guess + 14)):
        a, b = ring[i - 1], ring[i]
        if not a or not b or a <= 0 or b <= 0:
            continue
        err = abs(math.log(b / a) - math.log(factor))
        if err <= MATCH_LN and (best_err is None or err < best_err):
            best, best_err = i, err
    return best


def repair(rings, events, last_iso, applied):
    """Rebase rings for split events. `events` {ticker: [(date, numerator, denominator)]}. Changes `rings` and
    `applied` in place; returns a list of what was done for the run log:
    {"t", "date", "factor", "at"} for a rebase, or with "skipped" saying why."""
    done = []
    for t, evs in events.items():
        ring = rings.get(t)
        if not ring:
            continue
        have = applied.setdefault(t, [])
        for (d, num, den) in sorted(evs, key=lambda e: str(e[0])):
            d = str(d)[:10]
            if d in have or d > str(last_iso)[:10]:
                continue
            f = factor_of(num, den)
            if f is None:
                continue
            if abs(math.log(f)) < MIN_LN:
                have.append(d)
                done.append({"t": t, "date": d, "factor": round(f, 6), "skipped": "too small to see"})
                continue
            i = find_jump(ring, d, last_iso, f)
            if i is None:
                k = weekdays_between(d, last_iso) or 0
                if k >= len(ring):
                    have.append(d)
                    done.append({"t": t, "date": d, "factor": round(f, 6), "skipped": "before the ring"})
                elif k > 15:
                    have.append(d)   # the ring shows no such jump: the day file already printed it adjusted
                    done.append({"t": t, "date": d, "factor": round(f, 6), "skipped": "no jump in the ring"})
                continue                # a split in the last few sessions waits for its print
            for j in range(i):
                ring[j] = round(ring[j] * f, 4)
            have.append(d)
            done.append({"t": t, "date": d, "factor": round(f, 6), "at": i})
    return done


def jumps(rings, lo=JUMP_LO, hi=JUMP_HI):
    """{ticker: [index, ...]} of one-day ratios outside (lo, hi): the tickers worth asking a split record for."""
    out = {}
    for t, r in rings.items():
        for i in range(1, len(r)):
            a, b = r[i - 1], r[i]
            if a and b and a > 0 and b > 0 and not (lo < b / a < hi):
                out.setdefault(t, []).append(i)
    return out


def us_rows(rows):
    """FMP split rows -> {ticker: [(date, numerator, denominator)]} for US tickers (no exchange suffix)."""
    out = {}
    for r in rows or []:
        if not isinstance(r, dict):
            continue
        s, d = str(r.get("symbol") or ""), str(r.get("date") or "")[:10]
        if not s or "." in s or len(d) != 10:
            continue
        if r.get("splitType") and r.get("splitType") not in ("stock-split", "reverse-split", "split"):
            continue
        out.setdefault(s.upper(), []).append((d, r.get("numerator"), r.get("denominator")))
    return out
