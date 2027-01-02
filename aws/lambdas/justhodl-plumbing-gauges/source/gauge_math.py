"""Arithmetic of the plumbing gauges (pure: no network, no storage).

Every gauge is one published series read against itself. Four ways of grading, each one sentence long:

  times   the gauge now (the middle of its last few observations) against its usual value of the year before:
          elevated, high and extreme at three multiples; a five-year high that is also clearly above normal is high;
          extreme is kept for a reading with none higher in the five years before it;
  record  where the gauge stands in its whole record so far: elevated in its top quarter, high in its top tenth or at
          a new high (for slow build-ups, where "the year before" says little);
  floor   fixed steps in the gauge's own unit (a survey's net percentage, a four-week change);
  band    the New York Fed's reserve demand elasticity: elevated once two thirds of its estimates lie below zero,
          high once nineteen twentieths do, extreme once the middle estimate is below minus one;
  pace    how fast the gauge has moved: fixed steps on its change over a set number of observations (the dollar);
  either  fixed steps both ways from zero (the four-week bill against the Fed's target: a spike or a plunge).
A gauge's stress is 1 (higher is strain), -1 (lower is) or 0 (either way: the distance from zero).

Levels are 0 normal, 1 elevated, 2 high, 3 extreme. Nothing here predicts; a level says how unusual today is.
"""
import bisect
import math

VERSION = "1.1.0"
LEVELS = ("normal", "elevated", "high", "extreme")
PER_YEAR = {"d": 250, "w": 52, "b": 26, "m": 12, "q": 4}
FIVE_YEARS = 5
EPISODES = (
    ("ltcm1998", "LTCM and the Russian default", "1998-08-17", "1998-10-15"),
    ("y2k1999", "Year 2000 turn", "1999-12-15", "2000-01-05"),
    ("sep2001", "September 11", "2001-09-11", "2001-09-21"),
    ("aug2007", "August 2007 funding freeze", "2007-08-06", "2007-08-17"),
    ("bear2008", "Bear Stearns", "2008-03-10", "2008-03-20"),
    ("lehman2008", "Lehman and the money-fund run", "2008-09-15", "2008-10-10"),
    ("aug2011", "US downgrade and the euro crisis", "2011-08-04", "2011-08-12"),
    ("taper2013", "Taper tantrum", "2013-05-22", "2013-06-25"),
    ("repo2019", "September 2019 repo spike", "2019-09-16", "2019-09-20"),
    ("mar2020", "March 2020 dash for cash", "2020-03-09", "2020-03-27"),
    ("gilt2022", "UK gilt crisis", "2022-09-23", "2022-10-14"),
    ("mar2023", "March 2023 bank failures", "2023-03-09", "2023-03-24"),
    ("aug2024", "August 2024 yen carry unwind", "2024-08-02", "2024-08-08"),
    ("apr2025", "April 2025 tariff shock", "2025-04-03", "2025-04-11"),
)


def median(xs):
    s = sorted(xs)
    n = len(s)
    return None if not n else (s[n // 2] if n % 2 else (s[n // 2 - 1] + s[n // 2]) / 2.0)


def rounded(x, places=4):
    return None if x is None else round(x, places)


def smooth(values, width):
    """The middle of the last `width` observations at each point (the observation itself when width is 1)."""
    if width <= 1:
        return list(values)
    out = []
    for i in range(len(values)):
        out.append(median(values[max(0, i - width + 1):i + 1]))
    return out


def trailing_rank(level, window, need):
    """How much of the `window` observations before each point lies below it, in percent (None until `need`)."""
    out = [None] * len(level)
    for i in range(len(level)):
        past = level[max(0, i - window):i]
        if len(past) >= need:
            out[i] = int(100.0 * sum(1 for p in past if p < level[i]) / len(past))
    return out


def grade_times(values, freq, width=1, steps=(1.25, 1.5, 2.0), rank_steps=(1.1, 1.25), least=0.0):
    """times: level, normal, x, rank, grade for each observation."""
    per = PER_YEAR[freq]
    level = smooth(values, width)
    n = len(values)
    normal, x, grade = [None] * n, [None] * n, [0] * n
    for i in range(n):
        past = level[max(0, i - width + 1 - per):max(0, i - width + 1)]
        if len(past) >= per // 2:
            normal[i] = median(past)
            if normal[i] and normal[i] > 0:
                x[i] = level[i] / normal[i]
    rank = trailing_rank(level, FIVE_YEARS * per, 2 * per)
    for i in range(n):
        if x[i] is None or level[i] - normal[i] < least:
            continue
        g = 3 if x[i] >= steps[2] else 2 if x[i] >= steps[1] else 1 if x[i] >= steps[0] else 0
        if g == 3 and rank[i] is not None and rank[i] < 100:
            g = 2                                   # far above its normal, but it has stood higher within five years
        if rank[i] is not None:
            if rank[i] >= 100 and x[i] >= rank_steps[1]:
                g = max(g, 2)
            elif rank[i] >= 95 and x[i] >= rank_steps[0]:
                g = max(g, 1)
        grade[i] = g
    return {"level": level, "normal": normal, "x": x, "rank": rank, "grade": grade}


def grade_record(values, stress=1, need=16):
    """record: the share of the record so far that lies below each observation (in the direction of stress)."""
    n = len(values)
    rank, grade = [None] * n, [0] * n
    for i in range(n):
        past = [stress * v for v in values[:i]]
        if len(past) >= need:
            here = stress * values[i]
            rank[i] = int(100.0 * sum(1 for p in past if p < here) / len(past))
            grade[i] = 2 if (here > max(past) or rank[i] >= 90) else 1 if rank[i] >= 75 else 0
    return {"level": list(values), "normal": [None] * n, "x": [None] * n, "rank": rank, "grade": grade}


def grade_floor(values, floors, stress=1):
    """floor: fixed steps in the gauge's own unit; with stress -1 the steps are met from above (a fall)."""
    grade = []
    for v in values:
        s = stress * v
        f = [stress * t for t in floors]
        grade.append(3 if s >= f[2] else 2 if s >= f[1] else 1 if s >= f[0] else 0)
    n = len(values)
    return {"level": list(values), "normal": [None] * n, "x": [None] * n, "rank": [None] * n, "grade": grade}


def far(stress):
    """How far a value is in the direction of strain: v, -v, or its distance from zero when either way is strain."""
    return abs if stress == 0 else (lambda v: stress * v)


def grade_either(values, up, down):
    """either: fixed steps above zero (up) and below it (down, negative numbers); the worse of the two sides."""
    grade = []
    for v in values:
        a = 3 if v >= up[2] else 2 if v >= up[1] else 1 if v >= up[0] else 0
        b = 3 if v <= down[2] else 2 if v <= down[1] else 1 if v <= down[0] else 0
        grade.append(max(a, b))
    n = len(values)
    return {"level": list(values), "normal": [None] * n, "x": [None] * n, "rank": [None] * n, "grade": grade}


def grade_band(p50, p84, p97_5, deep=-1.0):
    grade = []
    for mid, upper, top in zip(p50, p84, p97_5):
        grade.append(3 if (top < 0 and mid <= deep) else 2 if top < 0 else 1 if upper < 0 else 0)
    n = len(p50)
    return {"level": list(p50), "normal": [None] * n, "x": [None] * n, "rank": [None] * n, "grade": grade}


def grade_pace(values, back, floors, stress=1):
    """pace: the gauge is graded on its percentage change over `back` observations; the level itself is what is drawn."""
    moved = change(values, back)
    f = [stress * t for t in floors]
    grade = []
    for m in moved:
        s = None if m is None else stress * m
        grade.append(0 if s is None else 3 if s >= f[2] else 2 if s >= f[1] else 1 if s >= f[0] else 0)
    n = len(values)
    return {"level": list(values), "normal": [None] * n, "x": [None] * n, "rank": [None] * n, "grade": grade, "pace": moved}


def record_ranks(values, stress=1):
    """Where each observation stands in the whole record, in percent, in the direction of stress (hindsight: the whole record is used)."""
    f = far(stress)
    order = sorted(f(v) for v in values)
    n = float(len(order))
    return [int(100.0 * bisect.bisect_left(order, f(v)) / n) for v in values]


def monthly(dates, values, grade, months, stress=1, carry=0):
    """For each month of `months`: the highest level of the gauge in it and where its last reading stands in the record.

    Between two readings a slow gauge keeps its last one; after its newest reading it keeps it for `carry` more months
    (the time its publisher takes), so that the newest months are not short of the gauges that simply have not printed yet.
    """
    ranks = record_ranks(values, stress)
    top, last = {}, {}
    for d, g, r in zip(dates, grade, ranks):
        m = d[:7]
        top[m] = max(top.get(m, 0), g)
        last[m] = r
    out_g, out_r, carry_g, carry_r, seen = [], [], None, None, False
    first, final = dates[0][:7], dates[-1][:7]
    y, mo = int(final[:4]), int(final[5:7]) + carry
    final = "%04d-%02d" % (y + (mo - 1) // 12, (mo - 1) % 12 + 1)
    for m in months:
        if m < first or m > final:
            out_g.append(None)
            out_r.append(None)
            continue
        if m in top:
            carry_g, carry_r = top[m], last[m]
        out_g.append(carry_g)                    # a slow gauge keeps its last reading through the months between two of them
        out_r.append(carry_r)
    return out_g, out_r


def month_range(first, last):
    y, m = int(first[:4]), int(first[5:7])
    out = []
    while "%04d-%02d" % (y, m) <= last[:7]:
        out.append("%04d-%02d" % (y, m))
        m += 1
        if m == 13:
            y, m = y + 1, 1
    return out


def dollar_index(legs):
    """The dollar index rebuilt from the Fed's H.10 rates, one value for each day all six printed (from 4 January 1999).

    legs: {series id: [[date, value], ...]} for DEXUSEU, DEXJPUS, DEXUSUK, DEXCAUS, DEXSDUS, DEXSZUS. The weights are
    the index's own: 50.14348112 x EURUSD^-0.576 x USDJPY^0.136 x GBPUSD^-0.119 x USDCAD^0.091 x USDSEK^0.042 x USDCHF^0.036.
    """
    weights = (("DEXUSEU", -0.576), ("DEXJPUS", 0.136), ("DEXUSUK", -0.119), ("DEXCAUS", 0.091), ("DEXSDUS", 0.042), ("DEXSZUS", 0.036))
    maps = {sid: {d: float(v) for d, v in legs.get(sid) or [] if v} for sid, _ in weights}
    out = []
    for day in sorted(maps["DEXUSEU"]):
        if all(day in maps[sid] for sid, _ in weights):
            value = 50.14348112
            for sid, w in weights:
                value *= maps[sid][day] ** w
            out.append((day, round(value, 3)))
    return out


def policy_target(single, upper, lower):
    """{date: the Fed's target for the federal funds rate}: the single target to 15 December 2008, the middle of the range since."""
    out = {str(d)[:10]: float(v) for d, v in single or []}
    low = {str(d)[:10]: float(v) for d, v in lower or []}
    for d, v in upper or []:
        d = str(d)[:10]
        if d in low:
            out[d] = (float(v) + low[d]) / 2.0
    return out


def over_target(rows, target, carry=10):
    """[(date, basis points over the Fed's target)] of a rate; the target of the last day it was published is used for up to `carry` days."""
    days = sorted(target)
    out = []
    for d, v in rows:
        d = str(d)[:10]
        i = bisect.bisect_right(days, d) - 1
        if i < 0:
            continue
        held = days[i]
        if held != d and (_ordinal(d) - _ordinal(held)) > carry:
            continue
        out.append((d, round((float(v) - target[held]) * 100.0, 1)))
    return out


def _ordinal(day):
    y, m, d = int(day[:4]), int(day[5:7]), int(day[8:10])
    a = (14 - m) // 12
    y2, m2 = y + 4800 - a, m + 12 * a - 3
    return d + (153 * m2 + 2) // 5 + 365 * y2 + y2 // 4 - y2 // 100 + y2 // 400


def splice_spread(history, a, b, scale=100.0, tolerance=15.0, need=5):
    """A banked spread carried on from two yields once its own record ends.

    history: [(date, spread)]; a, b: [(date, yield in percent)]. After the last banked day the spread is (a - b) x scale on
    the days both printed. The join is made only when the two agree where they overlap (median gap within `tolerance` over at
    least `need` days); otherwise the banked record is returned alone. Returns (rows, {banked_to, joined, overlap_days, overlap_gap}).
    """
    rows = [(str(d)[:10], float(v)) for d, v in history or [] if v is not None]
    ya, yb = {str(d)[:10]: float(v) for d, v in a or []}, {str(d)[:10]: float(v) for d, v in b or []}
    own = {d: round((ya[d] - yb[d]) * scale, 1) for d in ya if d in yb}
    if not rows:
        return sorted(own.items()), {"banked_to": None, "joined": bool(own), "overlap_days": 0, "overlap_gap": None}
    banked = dict(rows)
    gaps = sorted(abs(banked[d] - own[d]) for d in own if d in banked)
    gap = gaps[len(gaps) // 2] if gaps else None
    note = {"banked_to": rows[-1][0], "joined": False, "overlap_days": len(gaps), "overlap_gap": None if gap is None else round(gap, 1)}
    if len(gaps) >= need and gap <= tolerance:
        later = sorted((d, v) for d, v in own.items() if d > rows[-1][0])
        if later:
            rows, note["joined"] = rows + later, True
    return rows, note


def change(values, back, percent=True):
    """Each observation against the one `back` observations earlier (percent, or plain difference)."""
    out = [None] * len(values)
    for i in range(back, len(values)):
        a, b = values[i - back], values[i]
        if percent:
            out[i] = None if not a else 100.0 * (b / a - 1.0)
        else:
            out[i] = b - a
    return out


def stretches(dates, values, grade, stress=1, gap=1):
    """Runs of observations above normal: from, to, n, the highest level, the furthest value and its date."""
    out, run, quiet, f = [], None, 0, far(stress)
    for i, g in enumerate(grade):
        if g:
            if run is None:
                run = {"from": dates[i], "to": dates[i], "n": 0, "level": 0, "peak": values[i], "peak_date": dates[i]}
            run["to"], run["n"], run["level"] = dates[i], run["n"] + 1, max(run["level"], g)
            if f(values[i]) > f(run["peak"]):
                run["peak"], run["peak_date"] = values[i], dates[i]
            quiet = 0
        elif run is not None:
            quiet += 1
            if quiet > gap:
                out.append(run)
                run, quiet = None, 0
    if run is not None:
        out.append(run)
    return out


def episode_reading(dates, values, grade, start, end, pad, stress=1):
    """The gauge inside a named stretch (and `pad` observations after it): furthest value, its date, highest level."""
    a = bisect.bisect_left(dates, start)
    b = min(len(dates) - 1, bisect.bisect_right(dates, end) - 1 + pad)
    if a >= len(dates) or b < a:
        return None
    span = range(a, b + 1)
    f = far(stress)
    top = max(span, key=lambda i: f(values[i]))
    return {"value": values[top], "date": dates[top], "level": max(grade[i] for i in span)}


# ------------------------------------------------------------------ the Treasury curve's fit error

MATURITIES = (("DGS1MO", 1 / 12.0), ("DGS3MO", 0.25), ("DGS6MO", 0.5), ("DGS1", 1.0), ("DGS2", 2.0), ("DGS3", 3.0), ("DGS5", 5.0), ("DGS7", 7.0),
              ("DGS10", 10.0), ("DGS20", 20.0), ("DGS30", 30.0))
TAUS = (0.4, 0.8, 1.2, 1.8, 2.5, 3.5, 5.0, 8.0)
FIT_NEED = 8


def _loadings(m, tau):
    z = m / tau
    e = math.exp(-z)
    f = (1.0 - e) / z
    return (1.0, f, f - e)


_BASIS = {tau: {m: _loadings(m, tau) for _, m in MATURITIES} for tau in TAUS}


def _solve3(a, b):
    """Solve a 3x3 system by elimination; None when it is singular."""
    m = [row[:] + [b[i]] for i, row in enumerate(a)]
    for c in range(3):
        p = max(range(c, 3), key=lambda r: abs(m[r][c]))
        if abs(m[p][c]) < 1e-12:
            return None
        m[c], m[p] = m[p], m[c]
        for r in range(3):
            if r != c:
                k = m[r][c] / m[c][c]
                for j in range(c, 4):
                    m[r][j] -= k * m[c][j]
    return [m[i][3] / m[i][i] for i in range(3)]


def fit_error(points):
    """Root-mean-square distance, in basis points, between the day's par yields and the smooth curve nearest to them.

    points: [(maturity in years, yield in percent)]. The curve is Nelson and Siegel's three-factor curve; its decay is
    chosen from a fixed grid, the three factors by least squares. None when fewer than eight maturities are quoted.
    """
    if len(points) < FIT_NEED:
        return None
    best = None
    for tau in TAUS:
        rows = [_BASIS[tau][m] for m, _ in points]
        ata = [[sum(r[i] * r[j] for r in rows) for j in range(3)] for i in range(3)]
        atb = [sum(r[i] * y for r, (_, y) in zip(rows, points)) for i in range(3)]
        beta = _solve3(ata, atb)
        if beta is None:
            continue
        sse = sum((y - sum(c * w for c, w in zip(beta, r))) ** 2 for r, (_, y) in zip(rows, points))
        if best is None or sse < best:
            best = sse
    return None if best is None else 100.0 * math.sqrt(best / len(points))


def curve_errors(cmt, known=None, since="1996-01-01"):
    """{date: fit error in basis points} for every date from `since` with enough maturities; `known` dates are kept as they are."""
    by_date = {}
    for sid, m in MATURITIES:
        for day, y in cmt.get(sid) or []:
            if day >= since and y is not None:
                by_date.setdefault(day, []).append((m, float(y)))
    out = dict(known or {})
    for day, pts in by_date.items():
        if day in out:
            continue
        err = fit_error(sorted(pts))
        if err is not None:
            out[day] = round(err, 2)
    return out
