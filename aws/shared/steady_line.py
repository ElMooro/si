"""steady_line 1.0.0: a stored dividend-adjusted price history kept up to date without reading it again.

The data provider's ready-made adjusted closes are right for new days, but its WHOLE history is wrong for some names: payouts before a split are not
scaled, a spin-off is counted twice or not at all.  An engine that reads the whole history again after every payout brings those errors back each
time.  A payout or a split changes every earlier adjusted close by ONE factor, so the held history is multiplied by that factor instead: every past
day keeps the move it had, only new days are added, and the provider is asked for two weeks instead of thirty years.

join(held, new) -> (rows, factor), or (None, None) when the two can't be joined (no day in common, or the days in common disagree about the factor);
the caller then reads the whole history as before.  Rows are (day, close) or (day, close, volume), oldest first.  Pure."""
from statistics import median

SAME = .0002          # a change of the held closes smaller than this is rounding
AGREE = .01           # the first days in common have to give one factor


def _short(x):
    return float("%.9g" % x)


def join(held, new, same=SAME):
    held = sorted(tuple(r) for r in held or [] if r and r[1])
    new = sorted({r[0]: tuple(r) for r in new or [] if r and r[1]}.values())
    if not held:
        return (new, 1.0) if new else (None, None)
    if not new:
        return held, 1.0
    have = {r[0]: r for r in held}
    common = [r for r in new if r[0] in have]
    if not common:
        return None, None
    first = common[:3]
    f = [r[1] / have[r[0]][1] for r in first]
    k = median(f)
    if k <= 0 or max(f) / min(f) - 1 > AGREE:
        return None, None
    start = common[0][0]
    past = [r for r in held if r[0] < start]
    if abs(k - 1) > same:
        v = 1.0
        if abs(k - 1) > .1 and len(first[0]) > 2:            # a split: earlier volumes change the other way (a spin-off leaves them alone)
            w = [r[2] / have[r[0]][2] for r in common if len(have[r[0]]) > 2 and r[2] and have[r[0]][2]]
            if w and abs(median(w) * k - 1) < .25:
                v = 1 / k
        past = [(r[0], _short(r[1] * k), *((_short(r[2] * v) if v != 1.0 and isinstance(r[2], (int, float)) else r[2]) for _ in (0,) if len(r) > 2), *r[3:]) for r in past]
    else:
        k = 1.0
    return past + [r for r in new if r[0] >= start], k
