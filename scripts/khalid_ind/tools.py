"""tools - what the chart tools built from Khalid's notes read every night (Khalid, 2026-12-28: "keep scanning my brain to read the notes
to determine if there are any new indicators or chart tools you can build. Test them first and give them a score").

Then and now: his notes hold the present against 2008, 2000 and 2020 again and again. The S&P 500's path a year into and a year out
of every big top, and how closely today's path matches the best of them (that reading is tested like every other indicator).
His levels: the round numbers he watches (the VIX at 30, oil at 100, the curve at zero), where each one stands and what followed.
Moves with: his notes tie every market to the dollar, yields, Fed money, oil, fear. How closely any chart has moved with each of them
over the last year, against its usual, and the links that broke. Asked of 27 markets (links): does a link last, and does a broken one
come back? (Dec 29 2026. The other way round was tried first and failed: of 748 pairs of a sign of his and a market, those that led
before 2011 led after it 48 times in 100, a coin, so there is no "what leads this chart".)"""
from __future__ import annotations

import numpy as np

import trial as T

YEAR, DROP = 252, .18                               # a big top: a record close with a fall of 18% or more before the next record


def tops(v, drop=DROP):
    """-> [(place of the top, how far it fell)] for closes v, from records only"""
    out, k, low = [], 0, 1.0
    for i, x in enumerate(v):
        if x >= v[k]:
            if low <= 1 - drop:
                out.append((k, low - 1))
            k, low = i, 1.0
        else:
            low = min(low, x / v[k])
    if low <= 1 - drop:
        out.append((k, low - 1))
    return out


def likeness(v):
    """each day: the closest match, 0 to 100, between the last year's path and the path around a past top at the same distance from the
    high. Only tops whose whole second year was over by that day count, so nothing later is seen."""
    v = np.asarray(v, float)
    L, W, n = np.log(v), YEAR + 1, len(v)
    T_ = [k for k, _ in tops(v) if k >= YEAR and k + YEAR < n]
    out = np.full(n, np.nan)
    if not T_:
        return out
    path = np.array([L[k - YEAR:k + YEAR + 1] for k in T_])
    for i in range(YEAR, n):
        m = sum(k + YEAR <= i for k in T_)
        if not m:
            continue
        w = v[i - YEAR + 1:i + 1]
        since = YEAR - 1 - int(np.flatnonzero(w == w.max())[-1])
        a = L[i - YEAR:i + 1]
        a = a - a.mean()
        b = path[:m, since:since + W]
        b = b - b.mean(1, keepdims=True)
        out[i] = max(0.0, float(np.max(b @ a / np.sqrt((b * b).sum(1) * (a @ a))))) * 100
    return out


def tops_file(days, v, day):
    """the public file the 'Then and now' panel draws. day(n) -> its date in words"""
    v = np.asarray(v, float)
    n, out = len(v), []
    for k, f in tops(v):
        if k < YEAR:
            continue
        w = [None if j >= n else round(float(v[j] / v[k] * 100), 2) for j in range(k - YEAR, k + YEAR + 1)]
        if w[-1] is not None:
            out.append({"id": day(int(days[k]))[:4], "day": int(days[k]), "fall": round(f * 100, 1), "v": w})
    return {"as_of": day(int(days[-1])), "tops": out, "now": [round(float(x), 2) for x in v[-760:]]}


# his levels: reading, the number, which side counts, what it is asked. Each is asked one question, fixed before it was looked at.
FALL, UP = ({"of": "spx", "what": "fall10", "n": 126, "dir": 1}, {"of": "spx", "what": "up", "n": 126, "dir": 1})
LEVELS = [("vix", 15, -1, FALL, "The VIX", "VIX"), ("vix", 20, -1, UP, "The VIX", "VIX"), ("vix", 30, 1, UP, "The VIX", "VIX"), ("vix", 40, 1, UP, "The VIX", "VIX"),
          ("y10", 5, 1, FALL, "The 10-year Treasury yield", "US10Y"), ("y10-y2", 0, -1, FALL, "The 10-year yield minus the 2-year", "T10Y2Y"), ("real10", 2, 1, FALL, "The 10-year real yield", "DFII10"),
          ("cpi", 3, -1, UP, "Inflation", "CPIAUCSL"), ("cpi", 4, 1, FALL, "Inflation", "CPIAUCSL"), ("sahm", .5, 1, FALL, "The jobless rate's rise off its low", "SAHMREALTIME"),
          ("oil", 100, 1, FALL, "Oil", "CL=F"), ("dxy", 102, 1, FALL, "The dollar index", "DXY"), ("jpy", 110, 1, UP, "Yen per dollar", "JPY=X")]


def sahm(s, days, stale):
    """the jobless rate's three-month average over its lowest of the year before"""
    a = np.convolve(s.v, np.ones(3) / 3, "valid")
    g = np.array([a[i] - a[i - 12:i].min() for i in range(12, len(a))])
    j = np.searchsorted(s.t[14:], days, "right") - 1
    ok = (j >= 0) & (days - s.t[14:][np.maximum(j, 0)] <= stale)
    return np.where(ok, np.round(g[np.maximum(j, 0)], 2), np.nan)


def levels(desk, split, start):
    """-> rows for the panel, each with its record; the caller adds the verdict once every question is counted"""
    out = []
    for x, lim, side, ask, name, sym in LEVELS:
        if x == "sahm":
            s = desk.S.get("fred:UNRATE")
            v = np.full(len(desk.days), np.nan) if s is None or len(s.t) < 40 else sahm(s, desk.days, 60)
        else:
            v = desk.raw(x)
        ok = np.flatnonzero(np.isfinite(v))
        if len(ok) < 1000:
            continue
        on = np.where(np.isfinite(v), ((v > lim) if side > 0 else (v < lim)) * 100.0, np.nan)
        j, z = T.judge(on, desk.raw(ask["of"]), desk.days, ask, split, start), on[ok] >= T.HIGH
        for h in ("early", "late"):                 # a level never passed, always passed or passed once says nothing in that period
            if j[h] and (j[h]["highdays"] < 20 or j[h]["days"] - j[h]["highdays"] < 20 or j[h]["times"] < 2):
                j[h] = None
        flips = np.flatnonzero(z[1:] != z[:-1])
        yr = v[max(0, ok[-1] - YEAR)]
        sp = T.spells((on >= T.HIGH) & (desk.days >= start), desk.days)
        y = T.outcome(desk.raw("spx"), UP)
        out.append({"id": "%s%s%g" % (x.replace("-", ""), "a" if side > 0 else "b", lim), "name": name, "sym": sym, "level": lim, "side": side, "now": round(float(v[ok[-1]]), 2),
                    "year": None if not np.isfinite(yr) else round(float(yr), 2), "on": bool(z[-1]), "since": int(desk.days[ok[flips[-1] + 1]]) if len(flips) else None,
                    "claim": ask, "times": len(sp), "marks": [[int(desk.days[i]), None if not np.isfinite(y[i]) else round(float(y[i]), 1)] for i in sp], **j})
    return out


# ---- what a chart moves with -----------------------------------------------------------------------------------------------------
# reading, its name on the panel, turned round (yen per dollar -> the yen), days between a reading's day and the day it was known
MOVERS = [("spx", "The S&P 500", 1, 0), ("dxy", "The dollar", 1, 0), ("y10", "The 10-year yield", 1, 1), ("y2", "The 2-year yield", 1, 1), ("netliq", "Fed money left in markets", 1, 2), ("hy", "The junk bond spread", 1, 1),
          ("vix", "The VIX", 1, 1), ("bondvol", "Bond swings", 1, 1), ("oil", "Oil", 1, 0), ("copper", "Copper", 1, 0), ("gold", "Gold", 1, 0), ("eem", "Emerging markets", 1, 0), ("jpy", "The yen", -1, 1), ("cny", "The yuan", -1, 1), ("btc", "Bitcoin", 1, 0)]
ASKED = ("spx", "ndx", "small", "eem", "hsi", "nikkei", "dax", "banks", "staples", "cyclical", "industry", "utilities", "semis", "energy", "homes", "longbond", "gold", "silver", "copper", "oil", "btc", "dxy", "jpy", "cny", "chf", "krw", "aud")
WEEKS, STRONG = 52, .3


def weekly(days):
    """the last trading day of every week"""
    d = np.asarray(days)
    k = (d + 3) // 7                                # day 0 was a Thursday: weeks run Monday to Sunday
    return np.flatnonzero(np.append(k[1:] != k[:-1], True))


def link(a, b, n=WEEKS):
    """how closely two rows of weekly changes went together over the last n weeks, -1 to 1; four fifths of them must be known"""
    ok = np.isfinite(a) & np.isfinite(b)
    a, b = np.where(ok, a, 0.0), np.where(ok, b, 0.0)
    f = lambda z: np.append(np.full(n - 1, np.nan), np.convolve(z, np.ones(n), "valid")) if len(z) >= n else np.full(len(z), np.nan)  # noqa: E731
    k = f(ok * 1.0)
    with np.errstate(all="ignore"):
        r = (f(a * b) - f(a) * f(b) / k) / np.sqrt((f(a * a) - f(a) ** 2 / k) * (f(b * b) - f(b) ** 2 / k))
        return np.where((k >= n * .8) & np.isfinite(r), np.clip(r, -1, 1), np.nan)


def broken(r, i):
    """a link of .3 or more over the five years before this one, gone or turned over the last year -> its usual side, or 0"""
    if i < 6 * WEEKS or not np.isfinite(r[i]):
        return 0
    w = r[i - 5 * WEEKS:i - WEEKS + 1]
    if np.isfinite(w).mean() < .9:
        return 0
    m = np.nanmean(w)
    return int(np.sign(m)) if abs(m) >= STRONG and r[i] * np.sign(m) <= 0 else 0


def links(changes, week, split, start):
    """changes: {name: weekly changes}. -> the tool's own record: did a link last another year, did a broken one come back"""
    out = {h: {"n": 0, "same": 0, "broke": 0, "back": 0} for h in ("early", "late")}
    for t in ASKED:
        for g, _, _, _ in MOVERS:
            if t == g or t not in changes or g not in changes:
                continue
            r, last = link(changes[t], changes[g]), -WEEKS
            for i in range(WEEKS - 1, len(r) - WEEKS):
                h = "early" if start <= week[i] and week[i + WEEKS] < split else "late" if week[i] >= split else None
                if not h or not np.isfinite(r[i + WEEKS]):
                    continue
                if (i + 1) % WEEKS == 0 and np.isfinite(r[i]) and abs(r[i]) >= STRONG:      # one question a year, no year asked twice
                    out[h]["n"] += 1
                    out[h]["same"] += bool(r[i] * r[i + WEEKS] > 0)
                m = broken(r, i)
                if m and i - last >= WEEKS and not broken(r, i - 1):      # wobbling round zero is one break, not many
                    last = i
                    out[h]["broke"] += 1
                    out[h]["back"] += bool(r[i + WEEKS] * m > 0)
    return out


def links_file(desk, lags, split, start, day):
    """the public file of the panel 'What it moves with': each reading once a week since 1995 and the tool's record. lags: {series id: days}"""
    import atoms as A
    w = weekly(desk.days)
    w = w[desk.days[w] >= start - 400]
    week = desk.days[w]

    def at(x, late):                                # as it stood on its own day, not on the day it was known: this is about moving together
        ids, _, _, stale = A.ATOMS[x]
        s = next((desk.S[i] for i in ids if i in desk.S), None)
        return np.full(len(w), np.nan) if s is None else np.asarray(s.at(week + late, stale), float)
    late = {m[0]: m[3] for m in MOVERS}
    val = {x: at(x, late.get(x, lags.get(x, 0))) for x in {m[0] for m in MOVERS} | set(ASKED)}
    price = {x: A.unit(x) == "price" for x in val}
    with np.errstate(all="ignore"):
        ch = {x: np.append(np.nan, np.diff(np.log(np.where(v > 0, v, np.nan))) if price[x] else np.diff(v)) for x, v in val.items()}
    rows = []
    for x, nm, side, _ in MOVERS:
        if np.isfinite(val[x]).sum() < 3 * WEEKS or not np.isfinite(ch[x][-6:]).any():
            continue
        rows.append({"id": x, "name": nm, "side": side, "price": price[x], "v": [None if not np.isfinite(z) else float("%.5g" % z) for z in val[x]]})
    return {"as_of": day(int(week[-1])), "weeks": [int(z) for z in week], "rows": rows, "markets": len(ASKED), "score": links(ch, week, split, start)}
