"""ds_core - pure rules of justhodl-direct-sources: bring a publisher's numbers into FRED's units, work out the few series
FRED itself works out, and compare the two (no network, no AWS)."""
import hashlib
import json
from datetime import date
from statistics import correlation, median, pstdev


def scaled(obs, k):
    """k = the power of ten between the publisher's unit and FRED's."""
    if not k:
        return obs
    if k > 0:
        return [[d, float(repr(round(v * 10 ** k, 6)))] for d, v in obs]
    return [[d, round(v / 10 ** -k, 6 - k if -k < 6 else 12)] for d, v in obs]


def join(old, new):
    """history kept from an older file, newer file on top of it."""
    out = dict(map(tuple, old))
    out.update(map(tuple, new))
    return sorted(map(list, out.items()))


def freq(obs):
    if len(obs) < 3:
        return "?"
    o = [date.fromisoformat(x[0]).toordinal() for x in obs[-30:]]
    g = median(b - a for a, b in zip(o, o[1:]))
    return "D" if g <= 4 else "W" if g <= 10 else "BW" if g <= 20 else "M" if g <= 40 else "Q" if g <= 100 else "S" if g <= 200 else "A"


# ------------------------------------------------------------------ what FRED works out itself, from the same published parts
def _two(a, b, f):
    y = dict(map(tuple, b))
    return [[d, f(v, y[d])] for d, v in a if d in y]


def minus(p, r=2):
    return _two(p[0], p[1], lambda a, b: round(a - b, r))


def forward5(p):
    """the 5-year rate expected five years from now: ((1+i10)^10 / (1+i5)^5)^(1/5) - 1, i = nominal minus real yield."""
    n10, r10, n5, r5 = (dict(map(tuple, x)) for x in p)
    out = []
    for d in sorted(set(n10) & set(r10) & set(n5) & set(r5)):
        a, b = 1 + (n10[d] - r10[d]) / 100, 1 + (n5[d] - r5[d]) / 100
        out.append([d, round(((a ** 10 / b ** 5) ** 0.2 - 1) * 100, 2)])
    return out


def average4(p):
    o = p[0]
    return [[o[i][0], round(sum(v for _, v in o[i - 3:i + 1]) / 4 / 250) * 250.0] for i in range(3, len(o))]


def sahm(p):
    """three-month average unemployment rate minus its lowest three-month average of the last twelve months."""
    o = p[0]
    a = [[o[i][0], sum(v for _, v in o[i - 2:i + 1]) / 3] for i in range(2, len(o))]
    return [[a[i][0], round(a[i][1] - min(v for _, v in a[i - 12:i]), 2) + 0.0] for i in range(12, len(a))]


def ratio_q(p, k=1.0, r=3):
    """a quarterly amount over the average of a monthly (or quarterly) one."""
    acc = {}
    for d, v in p[1]:
        acc.setdefault("%s-%02d-01" % (d[:4], (int(d[5:7]) - 1) // 3 * 3 + 1), []).append(v)
    n = max([len(x) for x in acc.values()] or [0])
    return [[d, round(v / (sum(acc[d]) / n) * k, r)] for d, v in p[0] if len(acc.get(d) or []) == n]


def over(p, k=100.0, r=1):
    return _two(p[0], p[1], lambda a, b: round(a / b * k, r))


def month_mean(p, r=2):
    acc = {}
    for d, v in p[0]:
        acc.setdefault(d[:7] + "-01", []).append(v)
    last = p[0][-1][0][:7] + "-01" if p[0] else ""
    return [[d, round(sum(v) / len(v), r)] for d, v in sorted(acc.items()) if d != last]


def gap_mean(p, r=2):
    """a month's average of the daily difference of two rates."""
    return month_mean([minus(p, r)], r)


def changes(p):
    """only the days on which a rate moved (the prime rate's own list of changes)."""
    return [o for i, o in enumerate(p[0]) if i == 0 or o[1] != p[0][i - 1][1]]


def rebased(p, year, r=2):
    """an index set to 100 for one whole year, from the publisher's own history."""
    base = [v for d, v in p[0] if d[:4] == str(year)]
    if len(base) != 12:
        raise ValueError("%d months in the base year" % len(base))
    return [[d, round(v / (sum(base) / 12) * 100, r)] for d, v in p[0]]


CALC = {"rebased": rebased, "gap_mean": gap_mean, "changes": changes, "minus": minus, "forward5": forward5, "average4": average4, "sahm": sahm, "ratio_q": ratio_q, "over": over, "month_mean": month_mean}


# ------------------------------------------------------------------ the two sides against each other
def decimals(vals):
    return max([len(repr(v).split(".")[1]) if "." in repr(v) and "e" not in repr(v) and not repr(v).endswith(".0") else 0 for v in vals] + [0])


def compare(fred, direct, soft=0):
    """FRED's newest readings against ours. ok when at least 90% of the shared days carry the same number, the newest shared
    day included or the one before it (a revision can reach one side a few hours earlier). soft = the largest relative gap
    of a series that is known to be rounded differently."""
    y = dict(map(tuple, direct))
    both = [(d, v, y[d]) for d, v in fred if d in y]
    tol = 0.5001 * 10.0 ** -min(decimals([v for _, v in fred]), 6)
    off = [d for d, a, b in both if abs(a - b) > max(tol, 2e-6 * abs(a), soft * abs(a))]
    lf, ld = fred[-1][0] if fred else None, direct[-1][0] if direct else None
    ok = len(both) >= min(3, len(fred)) and bool(both) and len(off) <= 0.1 * len(both) and not (len(off) >= 2 and off[-2:] == [d for d, _, _ in both[-2:]])
    behind = sum(1 for d, _ in fred if d > (ld or ""))                   # a publisher's copy that has fallen behind must not stand in with old news
    ok = ok and behind <= {"D": 3, "W": 1}.get(freq(fred), 0)
    return {"ok": bool(ok), "behind": behind, "n": len(both), "off": len(off), "off_days": off[-3:], "fred_last": lf, "direct_last": ld}


STOPPED = {"D": 30, "W": 45, "BW": 60, "M": 120, "Q": 270, "S": 500, "A": 800}      # days FRED's copy may lie behind before it counts as stopped


def carried_on(fred, direct):
    """a series the publisher has revised since: not the same numbers any more, but plainly the same line.  ok when both move
    together over their newest shared readings and the usual gap is small beside the line's own swings.  whole = FRED's copy
    has stopped, so the publisher's history (one vintage, never glued to FRED's) is the one to read."""
    y = dict(map(tuple, direct))
    both = [(d, v, y[d]) for d, v in fred if d in y][-240:]
    lf, ld = fred[-1][0] if fred else None, direct[-1][0] if direct else None
    a, b = [x[1] for x in both], [x[2] for x in both]
    sa, sb = (pstdev(a), pstdev(b)) if len(both) >= 5 else (0, 0)
    corr = correlation(a, b) if sa and sb else 0.0
    gap = median(abs(p - q) for p, q in zip(a, b)) / sa if sa else 9.0
    tol = 0.5001 * 10.0 ** -min(decimals(a), 6)
    off = [d for d, p, q in both if abs(p - q) > max(tol, 2e-6 * abs(p))]
    ok = corr >= 0.95 and gap <= 0.3 and (ld or "") >= (lf or "9999")
    days = (date.fromisoformat(ld) - date.fromisoformat(lf)).days if lf and ld else 0
    return {"ok": ok, "behind": 0, "n": len(both), "off": len(off), "off_days": off[-3:], "fred_last": lf, "direct_last": ld, "whole": ok and days > STOPPED.get(freq(direct), 120), "corr": round(corr, 4), "gap": round(gap, 4),
            "step": round(abs(a[-1] - b[-1]) / sa, 4) if sa else 9.0}               # how far apart the two are at their newest shared day


def late_rows(direct, fred_last, cap=40):
    rows = [o for o in direct if o[0] > (fred_last or "9999")]
    return rows if 0 < len(rows) <= cap else []


def digest(obs):
    return hashlib.sha256(json.dumps(obs, separators=(",", ":")).encode()).hexdigest()[:16]
