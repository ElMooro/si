"""grid - the weekly table every barometer is read from. One column a week (Fridays); a reading counts only from the day it was
out, so no test and no gauge ever sees a figure before its publisher printed it. Pure numpy: no network, no storage."""
from __future__ import annotations

import datetime as D
import re

import numpy as np

EPOCH = D.date(1970, 1, 1)


def dn(s):
    return (D.date.fromisoformat(s) - EPOCH).days


def iso(n):
    return str(EPOCH + D.timedelta(int(n)))


FRI0 = dn("1970-01-02")


class Grid:
    """Weeks from start to the Friday on or after `today`: the last column is the running week as known so far."""

    def __init__(g, start="1962-01-05", today="2026-12-25"):
        a, b = dn(start), dn(today)
        a += (FRI0 - a) % 7
        b += (FRI0 - b) % 7
        g.days = np.arange(a, b + 1, 7)
        g.n = len(g.days)
        g.dates = [iso(x) for x in g.days]
        g.year = np.array([int(x[:4]) for x in g.dates])

    def at(g, day):
        return int(np.searchsorted(g.days, dn(day) if isinstance(day, str) else day))


def spacing(days):
    return float(np.median(np.diff(np.asarray(days[-60:], float)))) if len(days) > 2 else 0.0


def lag_of(sp):
    """Days from the date a reading carries to the day it is out, and how long it may stand, from its own spacing."""
    if sp <= 8:
        return 0, 45            # daily and weekly (one point a week is kept)
    if sp <= 20:
        return 14, 60
    if sp <= 45:
        return 52, 150          # monthly, dated by the first day of its month
    if sp <= 120:
        return 150, 330         # quarterly, dated by its first day
    return 545, 1000            # yearly


def onto(g, day, val, early=0):
    """One history on the grid. early=n dates it n days sooner (only for outcomes, which are judged at their true time)."""
    d, v = np.asarray(day, float), np.asarray(val, float)
    ok = np.isfinite(v)
    d, v = d[ok], v[ok]
    out = np.full(g.n, np.nan, np.float32)
    if len(d) < 8:
        return out, 0.0
    sp = spacing(d)
    lag, keep = lag_of(sp)
    av = d + lag - early
    i = np.searchsorted(av, g.days, side="right") - 1
    good = i >= 0
    age = np.full(g.n, 1e9)
    age[good] = g.days[good] - av[i[good]]
    good &= age <= keep
    out[good] = v[i[good]]
    return out, sp


def changed(day, val, mode):
    """A level turned into the change its TradingView code shows: yoy, mom (per cent) or chg (plain difference)."""
    d, v = np.asarray(day, float), np.asarray(val, float)
    if mode not in ("yoy", "mom", "chg") or len(d) < 3:
        return d, v
    if mode == "yoy":
        j = np.searchsorted(d, d - 365.25 + 12, side="right") - 1        # the reading a year earlier, within three weeks
        ok = (j >= 0) & (np.abs(d - 365.25 - d[np.maximum(j, 0)]) <= 21)
        base = v[np.maximum(j, 0)]
    else:
        ok = np.arange(len(d)) > 0
        base = np.concatenate([[np.nan], v[:-1]])
    with np.errstate(all="ignore"):
        r = v - base if mode == "chg" else (v / base - 1) * 100
    ok &= np.isfinite(r) & ((base > 0) | (mode == "chg"))
    return d[ok], r[ok]


# ------------------------------------------------------------------ spreads and ratios
TOK = re.compile(r"\s*(?:(\d+(?:\.\d+)?)(?![\d.]*[A-Za-z_]*:)|([A-Za-z0-9_]+:[A-Za-z0-9_.!^=&]+)|([-+*/()]))")


def parse(s):
    s = re.sub("^expr:", "", s, flags=re.I)
    t, i = [], 0
    while i < len(s):
        m = TOK.match(s, i)
        if not m:
            raise ValueError(s[i:])
        t.append(("n", float(m[1])) if m[1] else ("l", m[2]) if m[2] else ("o", m[3]))
        i = m.end()
    p = [0]

    def more(ops):
        return p[0] < len(t) and t[p[0]][0] == "o" and t[p[0]][1] in ops

    def fac():
        k, v = t[p[0]]
        p[0] += 1
        if k in "nl":
            return (k, v)
        if v == "(":
            e = ex()
            if not more(")"):
                raise ValueError("open bracket")
            p[0] += 1
            return e
        if v == "-":
            return ("neg", fac())
        raise ValueError(v)

    def chain(part, ops):
        a = part()
        while more(ops):
            o = t[p[0]][1]
            p[0] += 1
            a = (o, a, part())
        return a

    def ex():
        return chain(lambda: chain(fac, "*/"), "+-")

    try:
        e = ex()
    except IndexError:
        raise ValueError("cut short")
    if p[0] != len(t):
        raise ValueError("trailing")
    return e


def is_expr(s):
    if ":" not in s or not re.search(r"[()+*/]|[A-Za-z0-9!)]\s*-\s*[A-Za-z0-9(]|^\s*-", s):
        return False
    try:
        return parse(s)[0] != "l"
    except ValueError:
        return False


def legs(e, o=None):
    o = [] if o is None else o
    if e[0] == "l":
        o.append(e[1])
    elif e[0] != "n":
        for x in e[1:]:
            legs(x, o)
    return o


def ev(e, get):
    k = e[0]
    if k == "n":
        return e[1]
    if k == "l":
        return get(e[1])
    if k == "neg":
        return -ev(e[1], get)
    a, b = ev(e[1], get), ev(e[2], get)
    with np.errstate(all="ignore"):
        r = a + b if k == "+" else a - b if k == "-" else a * b if k == "*" else np.divide(a, b)
    return np.where(np.isfinite(r), r, np.nan) if isinstance(r, np.ndarray) else r


# ------------------------------------------------------------------ rates move in points, prices in per cent
RATE = re.compile(r"yield|spread|rate\b|rates\b|percent|balance of opinion|index of consumer sent|diffus|pmi|volatil|condition|"
                  r"stress|ratio|as % of|per cent", re.I)
RATEID = re.compile(r"^(TVC:[A-Z]{2}\d+M?Y|TVC:BTPBUND|TVC:VIX|TVC:MOVE|CBOE:.*VIX|FRED:(BAML.*(EY|OAS|A0|YTW|SYTW|M2|B|HY|IY)$|DGS|"
                    r"T10Y|TB|DFF|SOFR|FEDF|BAA|AAA|NFCI|ANFCI|STLFSI|KCFSI|TED|THREEFF|DTB))")


# country figures that are a rate, a ratio or a balance whatever their source calls them: a year's change is counted in points
ECRATE = re.compile(r"^ECONOMICS:[A-Z]{2}(FI|INTR|INBR|DIR|LIR|BLR|LR|OIAR|RRR|CRR|RR|UR|YUR|LTUR|EMR|LFPR|GDPCG|FYGDPG|GDPGA|CIR|CCPI|LG|WG|GDG|GSG|HDG|HDI|EDTGDP|CAG|CU|PSP|MIP|COUT|"
                    r"[A-Z]{2,6}(YY|MM|QQ))$")


def is_rate(s, name, unit, v):
    x = v[np.isfinite(v)]
    if not len(x) or x.min() <= 0 or RATEID.match(s):
        return True
    if ECRATE.match(s) and np.nanpercentile(np.abs(x), 95) < 1000:
        return True
    if s.upper().startswith(("COT", "CFTC", "FX", "NASDAQ:", "NYSE:", "AMEX:", "CRYPTO", "COINBASE:", "BINANCE:")):
        return False                                       # positions, currencies and listed prices move in per cent, whatever their name says
    if unit and re.search(r"percent|index points|basis", str(unit), re.I) and x.max() < 200 and not re.search(r"index \d{4}", str(unit), re.I):
        return True
    return bool(name and RATE.search(str(name)) and x.max() < 200 and np.nanmedian(x) < 60)


def shift(a, k):
    """The value k weeks earlier (k>0) or later (k<0)."""
    o = np.full(a.shape, np.nan, a.dtype)
    if k == 0:
        return a.copy()
    if k > 0:
        o[..., k:] = a[..., :-k]
    else:
        o[..., :k] = a[..., -k:]
    return o


def z(x, win=520, mn=104, least=0.0):
    """How unusual this week is against the ten years up to it: the past only, this week included; cut at four deviations."""
    f = np.isfinite(x)
    y = np.where(f, x, 0.0).astype(np.float64)
    n1 = x.shape[-1]
    i = np.arange(1, n1 + 1)
    j = np.maximum(0, i - win)

    def cs(a):
        c = np.cumsum(a, -1)
        c = np.concatenate([np.zeros(c.shape[:-1] + (1,)), c], -1)
        return c[..., i] - c[..., j]
    n, s, q = cs(f.astype(np.float64)), cs(y), cs(y * y)
    with np.errstate(all="ignore"):
        m = s / n
        sd = np.sqrt(np.maximum(q / n - m * m, 0) * n / (n - 1))
        r = (x - m) / sd
    r[(n < mn) | ~(sd > np.maximum(1e-9 * (1 + np.abs(m)), least))] = np.nan
    return np.clip(r, -4, 4).astype(np.float32)
