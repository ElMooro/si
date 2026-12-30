"""How a pump or a dump is found and measured. Pure Python, no reading: the monthly record and the daily engine share it.

A PUMP starts when the close stands 15% or more above the lowest close of the five sessions before it (8% for funds). It runs from that
low to its highest close, and is over when half of the gain is given back or ten sessions pass without a higher close. A DUMP is the
mirror image. Size = from the start to the furthest close. Closes only, on today's share count."""
LOOK, QUIET, GIVE = 5, 10, 0.5
TRIG = {"stock": 0.15, "etf": 0.08, "geared": 0.15}


def walk(c, lo, hi, trig, sign, st=None, floor=0, at=0):
    """Closes c[lo:hi] walked one session at a time. sign 1 = pumps, -1 = dumps. st = a move under way
    [start, start price, trigger, trigger price, best, best price] or None; floor = no start before this index (where the last move ended).
    `at` is added to every index given back. Returns (finished moves [start, trigger, best, end, size, size at trigger], st, floor)."""
    out = []
    for i in range(lo, hi):
        x = c[i]
        if st is None:
            a = max(floor, i - LOOK, 0)
            if a >= i:
                continue
            w = c[a:i]
            m = min(w) if sign > 0 else max(w)
            if (x / m - 1) * sign >= trig:
                j = i - 1
                while c[j] != m:
                    j -= 1
                st = [j, m, i, x, i, x]
        elif (x - st[5]) * sign > 0:
            st[4], st[5] = i, x
        elif i - st[4] >= QUIET or (st[5] - x) * sign >= GIVE * (st[5] - st[1]) * sign:
            out.append([st[0] + at, st[2] + at, st[4] + at, i + at, st[5] / st[1] - 1, st[3] / st[1] - 1])
            st, floor = None, (st[4] if i - st[4] >= QUIET else i)
    return out, st, floor
