"""The stress signs of the money market, and what each did in past crises.  Pure sums on the one calendar of weekdays, no network.

A sign is measured against its own recent past: what is usual is the middle of the 500 weekdays before it (at least 100), leaving out the newest
five.  It is lit when it stands away from that by a set number of points AND by three of its own ordinary swings, so a jumpy series must jump
further.  Every reading uses only what was published by that day.  The points were set before looking at what followed."""
import datetime as dt
import math

import numpy as np

D0 = np.datetime64("1954-01-01")
N = int(np.busday_count(D0, np.datetime64("2041-01-01")))
ERAS = {"early": ("1996-01-01", "2010-12-31"), "late": ("2011-01-01", "2040-12-31")}
LONG, LEAST, GAP = 500, 100, 5
# id: name, what it compares, unit, which way is stress (1 up, -1 down, 0 both), points for raised / high / extreme, weekdays until it is published, longest gap filled
SIGNS = {
    "repo": ("Overnight repo against the Fed's target", "What it costs to borrow cash overnight against Treasuries, less the Fed's target rate.", "bp", 1, (15, 30, 100), 1, 3),
    "tail": ("The dearest repo loans", "What the last 1% of overnight repo borrowers pay, less the usual rate.", "bp", 1, (15, 30, 100), 1, 3),
    "ff": ("Banks' overnight loans against the Fed's target", "The federal funds rate less the Fed's target.", "bp", 1, (15, 30, 75), 1, 3),
    "cp": ("3-month bank paper against Treasury bills", "What top-rated banks and lenders pay for three months, less what the Treasury pays.", "bp", 1, (20, 50, 100), 1, 8),
    "tier2": ("Weaker companies against strong ones", "30-day commercial paper of second-tier companies less that of top-rated ones.", "bp", 1, (25, 60, 150), 1, 5),
    "abcp": ("Paper backed by loans", "30-day paper backed by loans and receivables less that of top-rated companies.", "bp", 1, (15, 40, 100), 1, 5),
    "bill": ("Rush into Treasury bills", "The 3-month Treasury bill rate less the Fed's target. Far below means everyone wants the safest paper.", "bp", -1, (30, 75, 150), 0, 3),
    "bill4": ("The 4-week Treasury bill", "Its rate less the Fed's target. Far below is a rush to safety, far above is fear of a debt ceiling or too many bills.", "bp", 0, (20, 60, 125), 0, 3),
    "ted": ("Banks abroad against Treasury bills (TED spread)", "3-month dollar loans between banks in London less Treasury bills. It ended with Libor in January 2022.", "bp", 1, (25, 60, 150), 0, 3),
    "cpout": ("Commercial paper shrinking", "Change in all commercial paper outstanding over four weeks.", "%", -1, (4, 8, 12), 1, 6),
    "mmf": ("Cash rushing into money funds", "Change in money market fund assets over four weeks.", "%", 1, (3, 5, 8), 5, 6),
    "window": ("Banks borrowing at the Fed's discount window", "Loans outstanding to banks, in billions.", "$bn", 1, (5, 25, 75), 1, 6),
    "fedrepo": ("The Fed lending against bonds (repo)", "Cash the Fed has lent in repo, in billions.", "$bn", 1, (25, 75, 200), 0, 6),
    "swaps": ("Dollars lent to central banks abroad", "The Fed's currency swaps outstanding, in billions.", "$bn", 1, (5, 50, 200), 1, 6)}
# the crises Khalid asks every test to go through, and the day each is measured against
CRISES = [("1998", "1998: Russia and the LTCM fund", "1998-06-15", "1998-11-17", None), ("2008", "2007 to 2009: the financial crisis", "2007-07-02", "2009-06-30", None),
          ("2019", "September 2019: repo ran short of cash", "2019-08-15", "2019-10-31", "2019-09-17"), ("2020", "2020: the Covid crash", "2020-01-21", "2020-05-29", None)]


def at(d):
    return int(np.busday_count(D0, np.datetime64(d)))


def day(i):
    return str(np.busday_offset(D0, int(i), roll="forward"))


def line(d):
    """{date: value} -> array on weekdays; a weekend's figure is left out unless the weekday has none"""
    x = np.full(N, np.nan)
    if not d:
        return x
    k = np.array(sorted(d), dtype="datetime64[D]")
    v = np.array([d[q] for q in sorted(d)], dtype=float)
    ok = np.is_busday(k) & (k >= D0)
    x[np.busday_count(D0, k[ok])] = v[ok]
    return x


def fill(x, most):
    """a figure stands until the next one, for `most` weekdays at the longest"""
    i = np.where(np.isfinite(x), np.arange(N), -1)
    np.maximum.accumulate(i, out=i)
    ok = (i >= 0) & (np.arange(N) - i <= most)
    return np.where(ok, x[np.maximum(i, 0)], np.nan)


def ago(x, n):
    return np.r_[np.full(n, np.nan), x[:-n]] if n else x


def last(x):
    i = np.nonzero(np.isfinite(x))[0]
    return int(i[-1]) if len(i) else None


def first(x):
    i = np.nonzero(np.isfinite(x))[0]
    return int(i[0]) if len(i) else None


def usual(x):
    """(middle, ordinary swing) of the weekdays before each day"""
    a, b = first(x), last(x)
    m, s = np.full(N, np.nan), np.full(N, np.nan)
    if a is None:
        return m, s
    for i in range(a + LEAST + GAP, b + 1):
        w = x[max(a, i - GAP - LONG):i - GAP]
        w = w[np.isfinite(w)]
        if len(w) >= LEAST:
            m[i] = np.median(w)
            s[i] = 1.4826 * np.median(np.abs(w - m[i]))
    return m, s


def levels(x, way, pts, step=1):
    """0 quiet, 1 raised, 2 high, 3 extreme; nan where the series has no reading or no past yet"""
    m, s = usual(x)
    d = x - m
    d = d if way > 0 else -d if way < 0 else np.abs(d)
    with np.errstate(invalid="ignore"):
        out = np.where(np.isfinite(d), sum((d >= np.maximum(p, 3 * s)).astype(float) for p in pts), np.nan)
    return out, m


def spells(lit, gap=20):
    """[[first, last]] of lit days; two spells closer than `gap` weekdays are one"""
    out = []
    for i in np.nonzero(lit)[0]:
        if out and i - out[-1][1] <= gap:
            out[-1][1] = int(i)
        else:
            out.append([int(i), int(i)])
    return out


def turn(i):
    """the last weekday of a month, or the first: cash is always scarce then"""
    d = dt.date.fromisoformat(day(i))
    n, p = dt.date.fromisoformat(day(i + 1)), dt.date.fromisoformat(day(i - 1))
    w = d if n.month != d.month else p if p.month != d.month else None
    return None if w is None else "year end" if w.month == 12 else "quarter end" if w.month % 3 == 0 else "month end"


def fell(px, ahead=126, by=.10):
    """1 where the S&P 500 closed 10% lower within the next six months"""
    x = fill(px, 5)
    out = np.full(N, np.nan)
    b = last(px)
    for i in range(first(px), b):
        w = x[i + 1:i + 1 + ahead]
        w = w[np.isfinite(w)]
        if len(w) and (w.min() <= (1 - by) * x[i]):
            out[i] = 1
        elif i + ahead <= b:
            out[i] = 0
    return out


def later(px, ahead=63):
    x = fill(px, 5)
    return np.r_[100 * (x[ahead:] / x[:-ahead] - 1), np.full(ahead, np.nan)]


def down10(px, a, b):
    """the first day between a and b that the S&P 500 stood 10% under its high of the year before"""
    x = fill(px, 5)
    for i in range(at(a), at(b) + 1):
        if x[i] <= .9 * np.nanmax(x[i - 252:i + 1]):
            return i
    return None


def crisis(x, lv, m, way, lag, a, b, event):
    """how one sign went through one crisis: its worst day, and how long before the event it lit up"""
    i, j = at(a), at(b)
    w = lv[i:j + 1]
    if np.isfinite(w).sum() < .5 * len(w):
        return {"say": "none"}
    d = (x - m) if way > 0 else (m - x) if way < 0 else np.abs(x - m)
    k = i + int(np.nanargmax(np.where(np.isfinite(d[i:j + 1]), d[i:j + 1], -np.inf)))
    on = np.nonzero(w >= 1)[0]
    out = {"v": float(x[k]), "u": float(m[k]), "d": day(k), "l": int(np.nanmax(w))}
    if not len(on):
        return dict(out, say="silent")
    f = i + int(on[0]) + lag
    return dict(out, first=day(f), lead=int(event - f), say="before" if event - f >= 5 else "with" if event - f > -10 else "after", days=int(len(on)))


def grade(lv, lag, falls, ahead, era, draws=400, seed=11):
    """of the days a sign was lit, how many came before a 10% fall, against all days; and how often luck does as well"""
    a, b = at(ERAS[era][0]), at(ERAS[era][1])
    z = ago(lv, lag)[a:b + 1]
    f, g = falls[a:b + 1], ahead[a:b + 1]
    ok = np.isfinite(z) & np.isfinite(f)
    if ok.sum() < 750:
        return None
    i = np.nonzero(ok)[0]
    z, f, g = z[i[0]:i[-1] + 1], f[i[0]:i[-1] + 1], g[i[0]:i[-1] + 1]
    ok = np.isfinite(z) & np.isfinite(f)
    on = (z >= 1) & ok
    n = int(on.sum())
    base = float(f[ok].mean())
    out = {"n": n, "spells": len(spells(on)), "base": 100 * base, "from": day(a + int(i[0]))}
    if n < 20:
        return out
    hit = float(f[on].mean())
    rng = np.random.default_rng(seed)
    more = 0
    for _ in range(draws):
        q = np.roll(on, int(rng.integers(60, len(on) - 60))) & ok
        more += q.sum() > 0 and f[q].mean() >= hit
    return dict(out, hit=100 * hit, luck=100 * more / draws, after=float(np.nanmean(g[on])) if np.isfinite(g[on]).any() else None, usual=float(np.nanmean(g[ok])))


def verdict(e, l):
    """what both periods say together"""
    def good(q):
        return q and q.get("hit") is not None and q["hit"] >= q["base"] + 5
    have = [q for q in (e, l) if q and q.get("hit") is not None]
    if not have:
        return "too few"
    if len(have) < 2:
        return "one period, leaned right" if good(have[0]) else "one period, no help"
    if good(e) and good(l):
        return "held, luck unlikely" if e["luck"] <= 10 and l["luck"] <= 10 else "held, luck possible"
    return "only before 2011" if good(e) else "only since 2011" if good(l) else "no help"


def lines(D, docs):
    """every sign as one series"""
    F = D["fred"]
    L = {k: line(F[k]) for k in ("SOFR", "SOFR99", "DFF", "DTB3", "DTB4WK", "DFEDTAR", "DFEDTARU", "DFEDTARL", "TEDRATE", "COMPOUT")}
    for k in ("RIFSPPFAAD90NB", "RIFSPPNAAD30NB", "RIFSPPNA2P2D30NB", "RIFSPPAAAD30NB"):
        L[k] = fill(line(F[k]), 5)
    mid = np.where(np.isfinite(L["DFEDTARU"]), (L["DFEDTARU"] + L["DFEDTARL"]) / 2, L["DFEDTAR"])
    gc = docs["gc"]
    repo = line(dict(zip(gc["dates"], gc["values"])))
    repo = np.where(np.isfinite(L["SOFR"]), L["SOFR"], repo)
    fm, lo = docs["fedm"], docs["loans"]["history"]
    X = {"repo": 100 * (repo - mid), "tail": 100 * (L["SOFR99"] - L["SOFR"]), "ff": 100 * (L["DFF"] - mid), "cp": 100 * (L["RIFSPPFAAD90NB"] - fill(L["DTB3"], 3)), "tier2": 100 * (L["RIFSPPNA2P2D30NB"] - L["RIFSPPNAAD30NB"]),
         "abcp": 100 * (L["RIFSPPAAAD30NB"] - L["RIFSPPNAAD30NB"]), "bill": 100 * (L["DTB3"] - mid), "bill4": 100 * (L["DTB4WK"] - mid), "ted": 100 * L["TEDRATE"], "cpout": four(F["COMPOUT"]), "mmf": rush(docs["flows"]),
         "window": line({d: v for d, v in zip(lo["d"], lo["window"]) if v is not None}), "fedrepo": line({d: v for d, v in zip(fm["d"], fm["repo"]) if v is not None and d >= "1996"}),
         "swaps": line({d: v for d, v in zip(fm["d"], fm["sw"]) if v is not None and d >= "2002-12"})}
    return X, repo, mid


def weekly(d):
    """a weekly figure dated on a weekend stands on the Friday before"""
    out = {}
    for k, v in d.items():
        q = dt.date.fromisoformat(k)
        while q.weekday() > 4:
            q -= dt.timedelta(days=1)
        out[q.isoformat()] = v
    return out


def four(d):
    """change over four weeks, per cent, on the series' own weeks"""
    k = sorted(d)
    out = {}
    for i in range(4, len(k)):
        gap = (dt.date.fromisoformat(k[i]) - dt.date.fromisoformat(k[i - 4])).days
        if 21 <= gap <= 38:
            out[k[i]] = 100 * (d[k[i]] / d[k[i - 4]] - 1)
    return line(weekly(out))


def rush(fl):
    """money into the funds over four weeks, as a share of what they held: weekly flows over the newest count of their assets"""
    c, cm = fl["cols"]["w"], fl["cols"]["m"]
    i, j = c.index("all"), c.index("assets")
    held = sorted([(r[0], r[j]) for r in fl["w"] if r[j]] + [(r[0] + "-28", r[cm.index("a_all")]) for r in fl["m"] if r[cm.index("a_all")]])
    out, k = {}, 0
    for n in range(4, len(fl["w"])):
        w = fl["w"][n - 3:n + 1]
        while k + 1 < len(held) and held[k + 1][0] <= fl["w"][n - 4][0]:
            k += 1
        if all(r[i] is not None for r in w) and held[k][0] <= w[0][0]:
            out[w[-1][0]] = 100 * sum(r[i] for r in w) / held[k][1]
    return line(weekly(out))


def whole(X):
    """every sign read day by day, and the market as one: how many of the signs that have a reading are lit"""
    R = {}
    for k, (_, _, _, way, pts, lag, most) in SIGNS.items():
        x = fill(X[k], most)
        lv, m = levels(x, way, pts)
        R[k] = {"x": x, "lv": lv, "m": m}
    Z = np.stack([ago(R[k]["lv"], SIGNS[k][5]) for k in SIGNS])
    n = np.isfinite(Z).sum(0)
    lit = (np.nan_to_num(Z) >= 1).sum(0)
    top = np.nan_to_num(Z).max(0)
    share = np.where(n >= 7, lit / np.maximum(n, 1), np.nan)
    state = np.where(np.isnan(share), np.nan, np.where((share >= .4) | ((share >= .2) & (top >= 3)), 2, np.where(share >= .2, 1, 0)))
    return R, {"n": n, "lit": lit, "share": share, "state": state}


if __name__ == "__main__":                                                  # a look at the record: python3 mk_signs.py <D.json> <docs.json>
    import json
    import sys
    D, docs = json.load(open(sys.argv[1])), json.load(open(sys.argv[2]))
    X, repo, mid = lines(D, docs)
    px = line(dict(zip(docs["spx"]["d"], docs["spx"]["c"])))
    R, W = whole(X)
    falls, ahead = fell(px), later(px)
    ev = {k: at(e) if e else down10(px, a, b) for k, _, a, b, e in CRISES}
    print({k: day(v) for k, v in ev.items()})
    for k, s in SIGNS.items():
        r = R[k]
        i = last(r["x"])
        print("\n%s  now %.1f usual %.1f lv %s (%s) from %s" % (k, r["x"][i], r["m"][i], r["lv"][i], day(i), day(first(r["x"]))))
        for c, _, a, b, _ in CRISES:
            print("  ", c, {q: (round(v, 1) if isinstance(v, float) else v) for q, v in crisis(r["x"], r["lv"], r["m"], s[3], s[5], a, b, ev[c]).items()})
        g = {e: grade(r["lv"], s[5], falls, ahead, e) for e in ERAS}
        print("  ", {e: {q: (round(v, 1) if isinstance(v, float) else v) for q, v in (o or {}).items()} for e, o in g.items()}, verdict(g["early"], g["late"]))
    i = last(W["share"] * np.where(np.isfinite(px), 1, np.nan))
    print("\nnow", W["lit"][i], W["n"][i], W["state"][i])
    st = W["state"]
    print("share of days", [round(float((st[at("1998-06-01"):i + 1] == q).mean()), 3) for q in (0, 1, 2)])
    print("stressed spells", [(day(a), day(b), int(W["lit"][a:b + 1].max())) for a, b in spells(st == 2)])
    for nm, q in (("stressed", 2), ("tight", 1)):
        lv = np.where(np.isfinite(st), (st >= q).astype(float), np.nan)
        g = {e: grade(lv, 0, falls, ahead, e) for e in ERAS}
        print(nm, g, verdict(g["early"], g["late"]))
