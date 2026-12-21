"""dd_math -- month arithmetic, monthly panels and plain statistics for the decision desk (pure Python, no I/O).
Copied from justhodl-regime-verdict rv_math so both engines score readings the same way."""
import math


def mi(ym):
    """'YYYY-MM' -> month index."""
    return int(ym[:4]) * 12 + int(ym[5:7]) - 1


def ym(i):
    return "%04d-%02d" % (i // 12, i % 12 + 1)


def shift(m, k):
    return ym(mi(m) + k)


def month_range(a, b):
    return [ym(i) for i in range(mi(a), mi(b) + 1)]


def last_in_month(pts):
    """[(date, v)] daily/weekly -> {ym: last value of the month}."""
    out = {}
    for d, v in pts:
        if v is None:
            continue
        out[str(d)[:7]] = float(v)
    return out


def monthly_known(pts, lag=1):
    """[(YYYY-MM-01, v)] monthly -> {ym: value known at the end of ym} (the month `lag` months earlier)."""
    out = {}
    for d, v in pts:
        if v is None:
            continue
        out[shift(str(d)[:7], lag)] = float(v)
    return out


def ffill(s, months, limit=6):
    """carry the last value forward up to `limit` months (quarterly and gappy series)."""
    out, last, age = {}, None, 0
    for m in months:
        if m in s and s[m] is not None:
            last, age = s[m], 0
        elif last is not None:
            age += 1
        if last is not None and age <= limit:
            out[m] = last
    return out


def pct_chg(s, k):
    out = {}
    for m, v in s.items():
        p = s.get(shift(m, -k))
        if p not in (None, 0) and v is not None:
            out[m] = (v / p - 1.0) * 100.0
    return out


def diff(s, k):
    out = {}
    for m, v in s.items():
        p = s.get(shift(m, -k))
        if p is not None and v is not None:
            out[m] = v - p
    return out


def mean_back(s, k):
    out = {}
    for m in s:
        xs = [s.get(shift(m, -j)) for j in range(k)]
        if all(x is not None for x in xs):
            out[m] = sum(xs) / k
    return out


def vs_mean(s, k):
    """value minus its own average of the last k months."""
    a = mean_back(s, k)
    return {m: s[m] - a[m] for m in s if m in a}


def ratio_to_mean(s, k):
    a = mean_back(s, k)
    return {m: (s[m] / a[m] - 1.0) * 100.0 for m in s if m in a and a[m]}


def neg(s):
    return {m: -v for m, v in s.items()}


def combine(a, b, f):
    return {m: f(a[m], b[m]) for m in a if m in b and a[m] is not None and b[m] is not None}


def expanding_z(s, months, min_n=36, clip=2.5):
    """z of each month's value against every earlier month's value (no look-ahead), clipped."""
    out, n, sm, sq = {}, 0, 0.0, 0.0
    for m in months:
        v = s.get(m)
        if v is None:
            continue
        if n >= min_n:
            mu = sm / n
            var = max(sq / n - mu * mu, 1e-12)
            z = (v - mu) / math.sqrt(var)
            out[m] = max(-clip, min(clip, z))
        n += 1
        sm += v
        sq += v * v
    return out


def pearson(xs, ys):
    n = len(xs)
    if n < 6:
        return None
    mx, my = sum(xs) / n, sum(ys) / n
    sx = math.sqrt(sum((x - mx) ** 2 for x in xs))
    sy = math.sqrt(sum((y - my) ** 2 for y in ys))
    if sx == 0 or sy == 0:
        return None
    return sum((x - mx) * (y - my) for x, y in zip(xs, ys)) / (sx * sy)


def ic_t(ic, n, h):
    """t-stat of a correlation from n overlapping h-month windows (effective sample n/h)."""
    if ic is None:
        return None
    ne = max(n / float(max(h, 1)), 3.0)
    if abs(ic) >= 0.999:
        return 99.0 * (1 if ic > 0 else -1)
    return ic * math.sqrt(ne - 2) / math.sqrt(1 - ic * ic)


def logistic_fit(xs, ys, iters=50):
    """y in {0,1}: fit p = 1/(1+exp(-(a+b x))) by Newton steps; returns (a, b)."""
    a, b = 0.0, 0.0
    for _ in range(iters):
        ga = gb = haa = hab = hbb = 0.0
        for x, y in zip(xs, ys):
            z = max(-30.0, min(30.0, a + b * x))
            p = 1.0 / (1.0 + math.exp(-z))
            w = p * (1 - p)
            ga += y - p
            gb += (y - p) * x
            haa += w
            hab += w * x
            hbb += w * x * x
        det = haa * hbb - hab * hab
        if det <= 1e-12:
            break
        da = (hbb * ga - hab * gb) / det
        db = (haa * gb - hab * ga) / det
        a += da
        b += db
        if abs(da) + abs(db) < 1e-9:
            break
    return a, b


def logistic_p(a, b, x):
    z = max(-30.0, min(30.0, a + b * x))
    return 1.0 / (1.0 + math.exp(-z))


def curve_stats(rets, per_year=12):
    """monthly simple returns (%) -> cagr %, vol %, sharpe (vs 0, returns given as excess when asked), worst fall %."""
    if not rets:
        return None
    eq, peak, worst = 1.0, 1.0, 0.0
    for r in rets:
        eq *= 1 + r / 100.0
        peak = max(peak, eq)
        worst = min(worst, eq / peak - 1)
    yrs = len(rets) / float(per_year)
    cagr = (eq ** (1 / yrs) - 1) * 100 if yrs > 0 and eq > 0 else None
    mu = sum(rets) / len(rets)
    sd = math.sqrt(sum((r - mu) ** 2 for r in rets) / max(len(rets) - 1, 1))
    return {"cagr": round(cagr, 2) if cagr is not None else None, "vol": round(sd * math.sqrt(per_year), 2),
            "worst": round(worst * 100, 1), "months": len(rets)}
