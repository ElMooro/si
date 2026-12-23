"""Regime board core: read today's rates, inflation, liquidity, risk, carry and growth regime, find the past months
that looked most like it, and rank every asset by what it did next, for the risk it took, and how long to hold it.

Pure functions (no network, no clock). The engine hands in monthly series as {"YYYY-MM": value}.

The idea, in plain words
------------------------
Each month since 1990 is described by readings grouped in six pillars (rates, inflation, liquidity, risk, carry,
growth). Each reading is measured against its own history up to that month (a z-score that only uses the past), and
a month's "distance" from today is the average squared gap per pillar, so every pillar counts the same however many
readings it has.

To read today we take the 24 nearest past months, kept at least 3 months apart so one episode does not count many
times, and only months whose outcome was already known (a month s is usable for a hold of h months only when s + h
is in the past). For every asset we look at what it did over the next 1, 3, 6 and 12 months from those months: the
return over Treasury bills, the chance it beat bills, the bad case (10th percentile), the deepest fall during the
hold and the spread of outcomes.

The expected return is pulled toward the asset's usual result (shrinkage: 24 look-alikes count as much as 12
ordinary months), because history never repeats exactly. The score is that expected return over bills divided by the
spread of outcomes, put on a yearly scale so a 1-month and a 12-month hold compare fairly. The hold is the horizon with
the best score; an asset whose expected return over bills is not positive at any horizon gets no hold ("avoid").

Honesty: the same rule runs month by month from 2001 using only what was known then (z-scores from the past,
look-alikes whose outcomes were already in), and its picks are scored against what came next: the rank correlation
between scores and later returns (IC), how often the top picks beat bills and the median asset of their group, and a
top-pick portfolio rebalanced monthly against the S&P 500.
"""
from __future__ import annotations

import math
import strict_test as S

HORIZONS = (1, 3, 6, 12)
K = 24                 # look-alike months kept
GAP = 3                # look-alikes at least this many months apart
SHRINK = 12            # the usual result counts like this many look-alike months
MIN_ANALOGS = 12       # fewer look-alikes with data than this and the asset is not ranked at that horizon
MIN_Z_OBS = 60         # months of history a reading needs before it is measured against its past
FEATURE_FROM = "1985-01"   # readings from here, so every z-score has five years behind it by 1990
TEST_FROM = "2001-01"
TOP_N = 5              # picks per group in the walk-forward test
MIN_HIT_FOR_HOLD = 0.5

PILLARS = (("rates", "Rates"), ("inflation", "Inflation"), ("liquidity", "Liquidity"), ("risk", "Risk"),
           ("carry", "Carry"), ("growth", "Growth"))

# key, pillar, label, unit, plain meaning of a high reading
FEATURES = [
    ("ff", "rates", "Fed funds rate", "%", "short rates high"),
    ("ff12", "rates", "Fed funds change over 12 months", "pts", "the Fed has been raising"),
    ("curve", "rates", "10-year minus 3-month Treasury yield", "pts", "a steep yield curve"),
    ("real", "rates", "Fed funds minus core inflation", "pts", "rates well above inflation"),
    ("cpi", "inflation", "CPI inflation, 12 months", "%", "high inflation"),
    ("core", "inflation", "Core CPI inflation, 12 months", "%", "high underlying inflation"),
    ("core_trend", "inflation", "Core CPI, last 6 months yearly rate minus 12-month rate", "pts", "inflation speeding up"),
    ("m2", "liquidity", "M2 money supply growth, 12 months", "%", "money growing fast"),
    ("nfci", "liquidity", "Chicago Fed financial conditions (NFCI)", "index", "tight financial conditions"),
    ("credit", "risk", "Baa company bond yield minus 10-year Treasury", "pts", "riskier borrowers pay a lot more"),
    ("vix", "risk", "VIX, monthly average", "index", "a nervous stock market"),
    ("trend", "risk", "S&P 500 vs its 10-month average", "%", "stocks well above trend"),
    ("carry_diff", "carry", "US 3-month bill minus Japan 3-month rate", "pts", "borrowing in yen pays a lot"),
    ("yen12", "carry", "Dollar vs yen, 12-month change", "%", "the yen has been weakening"),
    ("dollar12", "carry", "US dollar index, 12-month change", "%", "the dollar has been rising"),
    ("unemp12", "growth", "Unemployment rate change over 12 months", "pts", "unemployment rising"),
    ("indpro", "growth", "Industrial production growth, 12 months", "%", "output growing fast"),
]
FEATURE_KEYS = [f[0] for f in FEATURES]
PILLAR_OF = {f[0]: f[1] for f in FEATURES}


# ---------------------------------------------------------------- months and series

def is_num(v):
    return isinstance(v, (int, float)) and not isinstance(v, bool) and math.isfinite(v)


def mi(m):
    """'YYYY-MM' -> month index."""
    return int(m[:4]) * 12 + int(m[5:7]) - 1


def ms(i):
    return "%04d-%02d" % (i // 12, i % 12 + 1)


def add_months(m, k):
    return ms(mi(m) + k)


def month_range(a, b):
    return [ms(i) for i in range(mi(a), mi(b) + 1)]


def to_monthly(pairs, how="last"):
    """[(date, value)] daily/weekly/monthly -> {'YYYY-MM': last or average value}."""
    acc = {}
    for p in pairs or []:
        if not p or len(p) < 2:
            continue
        d, v = str(p[0]), p[1]
        if isinstance(v, str):
            try:
                v = float(v)
            except ValueError:
                continue
        m = d[:7]
        if len(m) != 7 or m[4] != "-" or not is_num(v):
            continue
        acc.setdefault(m, []).append((d, v))
    out = {}
    for m, rows in acc.items():
        rows.sort()
        out[m] = rows[-1][1] if how == "last" else sum(v for _, v in rows) / len(rows)
    return out


def lag(series, k):
    """Value of month m is the reading of month m-k (what was published by the end of month m)."""
    return {add_months(m, k): v for m, v in series.items()} if k else dict(series)


def pct_change(series, k):
    out = {}
    for m, v in series.items():
        p = series.get(add_months(m, -k))
        if is_num(v) and is_num(p) and p > 0:
            out[m] = (v / p - 1.0) * 100.0
    return out


def diff(series, k):
    out = {}
    for m, v in series.items():
        p = series.get(add_months(m, -k))
        if is_num(v) and is_num(p):
            out[m] = v - p
    return out


def combine(a, b, fn):
    return {m: fn(a[m], b[m]) for m in a if m in b and is_num(a[m]) and is_num(b[m])}


def build_features(raw):
    """raw: monthly series by name (see the engine). Returns {feature: {month: value}} as known at each month end.

    Monthly releases (CPI, M2, unemployment, industrial production, the OECD Japan rate) are lagged one month: the
    figure for November is only out in December. Market readings (rates, spreads, VIX, prices) are the month's own.
    """
    f = {}
    ff = raw.get("ff") or {}
    tb3 = raw.get("tb3") or {}
    gs10 = raw.get("gs10") or {}
    cpi = lag(raw.get("cpi") or {}, 1)
    core = lag(raw.get("core") or {}, 1)
    f["ff"] = dict(ff)
    f["ff12"] = diff(ff, 12)
    f["curve"] = combine(gs10, tb3, lambda a, b: a - b)
    f["cpi"] = pct_change(cpi, 12)
    f["core"] = pct_change(core, 12)
    core6 = {m: ((1 + v / 100.0) ** 2 - 1) * 100.0 for m, v in pct_change(core, 6).items()}
    f["core_trend"] = combine(core6, f["core"], lambda a, b: a - b)
    f["real"] = combine(ff, f["core"], lambda a, b: a - b)
    f["m2"] = pct_change(lag(raw.get("m2") or {}, 1), 12)
    f["nfci"] = dict(raw.get("nfci") or {})
    f["credit"] = dict(raw.get("baa10y") or {})
    f["vix"] = dict(raw.get("vix") or {})
    spx = raw.get("spx") or {}
    tr = {}
    for m, v in spx.items():
        win = [spx.get(add_months(m, -k)) for k in range(10)]
        if all(is_num(x) for x in win) and is_num(v):
            tr[m] = (v / (sum(win) / 10.0) - 1.0) * 100.0
    f["trend"] = tr
    f["carry_diff"] = combine(tb3, lag(raw.get("jp3m") or {}, 1), lambda a, b: a - b)
    f["yen12"] = pct_change(raw.get("usdjpy") or {}, 12)
    f["dollar12"] = pct_change(raw.get("dollar") or {}, 12)
    f["unemp12"] = diff(lag(raw.get("unrate") or {}, 1), 12)
    f["indpro"] = pct_change(lag(raw.get("indpro") or {}, 1), 12)
    return {k: {m: v for m, v in s.items() if is_num(v) and m >= FEATURE_FROM} for k, s in f.items()}


# ---------------------------------------------------------------- z-scores that only use the past

class ZBank:
    """Expanding mean and standard deviation of every reading, up to any month, from prefix sums."""

    def __init__(self, feats, grid):
        self.grid = grid
        self.pos = {m: i for i, m in enumerate(grid)}
        self.vals = {}
        self.pref = {}
        for k in FEATURE_KEYS:
            s = feats.get(k) or {}
            v = [s.get(m) for m in grid]
            n = s1 = s2 = 0.0
            p = []
            for x in v:
                if is_num(x):
                    n += 1
                    s1 += x
                    s2 += x * x
                p.append((n, s1, s2))
            self.vals[k] = v
            self.pref[k] = p

    def stats(self, upto):
        """{feature: (mean, sd)} from every month up to and including `upto`."""
        i = self.pos.get(upto)
        out = {}
        if i is None:
            return out
        for k in FEATURE_KEYS:
            n, s1, s2 = self.pref[k][i]
            if n >= MIN_Z_OBS:
                mu = s1 / n
                var = max(s2 / n - mu * mu, 0.0)
                sd = math.sqrt(var)
                if sd > 1e-12:
                    out[k] = (mu, sd)
        return out

    def z(self, month, st):
        i = self.pos.get(month)
        out = {}
        if i is None:
            return out
        for k, (mu, sd) in st.items():
            x = self.vals[k][i]
            if is_num(x):
                out[k] = (x - mu) / sd
        return out


def distance(za, zb):
    """Average over pillars of the mean squared gap of the pillar's readings; None if any pillar has no reading in
    common (so a month without, say, carry readings is never called a look-alike on the other pillars alone)."""
    tot, npil = 0.0, 0
    for p, _ in PILLARS:
        acc, n = 0.0, 0
        for k in FEATURE_KEYS:
            if PILLAR_OF[k] != p:
                continue
            a, b = za.get(k), zb.get(k)
            if a is not None and b is not None:
                acc += (a - b) ** 2
                n += 1
        if not n:
            return None
        tot += acc / n
        npil += 1
    return math.sqrt(tot / npil) if npil else None


def pick_analogs(target_z, cand, k=K, gap=GAP):
    """cand: [(month, z)] -> the k nearest [(month, distance)], at least `gap` months apart."""
    scored = []
    for m, z in cand:
        d = distance(target_z, z)
        if d is not None:
            scored.append((d, m))
    scored.sort()
    chosen, taken = [], []
    for d, m in scored:
        i = mi(m)
        if any(abs(i - j) < gap for j in taken):
            continue
        chosen.append((m, d))
        taken.append(i)
        if len(chosen) >= k:
            break
    return chosen


def pillar_reads(z):
    """{pillar: mean z of its readings}."""
    out = {}
    for p, _ in PILLARS:
        xs = [z[k] for k in FEATURE_KEYS if PILLAR_OF[k] == p and k in z]
        if xs:
            out[p] = sum(xs) / len(xs)
    return out


# ---------------------------------------------------------------- asset paths and outcomes

class Paths:
    """Monthly log prices of every asset and of Treasury bills on one grid, with forward outcomes on demand."""

    def __init__(self, grid, assets, cash_rate):
        """assets: {sym: {month: month-end price}} (real prices only); cash_rate: {month: bill yield in %}."""
        self.grid = grid
        self.pos = {m: i for i, m in enumerate(grid)}
        self.n = len(grid)
        c, cl = 0.0, []
        for m in grid:
            cl.append(c)
            r = cash_rate.get(m)
            c += math.log(1 + (r if is_num(r) else 0.0) / 100.0 / 12.0)
        self.cash = cl
        self.L = {}
        for sym, px in assets.items():
            row = [None] * self.n
            for m, v in px.items():
                i = self.pos.get(m)
                if i is not None and is_num(v) and v > 0:
                    row[i] = math.log(v)
            self.L[sym] = row
        self._fwd = {}

    def fwd(self, sym, h):
        """[(excess over bills, total return, deepest fall during the hold)] per start month (None where unknown)."""
        key = (sym, h)
        if key in self._fwd:
            return self._fwd[key]
        L = self.L[sym]
        out = [None] * self.n
        for i in range(self.n - h):
            a, b = L[i], L[i + h]
            if a is None or b is None:
                continue
            path = L[i:i + h + 1]
            if any(x is None for x in path):
                continue
            peak, dd = path[0], 0.0
            for x in path:
                peak = max(peak, x)
                dd = min(dd, x - peak)
            tot = math.exp(b - a) - 1.0
            cash = math.exp(self.cash[i + h] - self.cash[i]) - 1.0
            out[i] = (tot - cash, tot, math.exp(dd) - 1.0)
        self._fwd[key] = out
        return out

    def ret1(self, sym, i):
        """Total return over month i -> i+1."""
        L = self.L[sym]
        if i + 1 < self.n and L[i] is not None and L[i + 1] is not None:
            return math.exp(L[i + 1] - L[i]) - 1.0
        return None


class Usual:
    """An asset's usual excess return per horizon over every start month up to any point (prefix sums)."""

    def __init__(self, paths):
        self.p = paths
        self.cache = {}

    def pref(self, sym, h):
        key = (sym, h)
        if key not in self.cache:
            n = s1 = s2 = 0.0
            out = []
            for x in self.p.fwd(sym, h):
                if x is not None:
                    n += 1
                    s1 += x[0]
                    s2 += x[0] * x[0]
                out.append((n, s1, s2))
            self.cache[key] = out
        return self.cache[key]

    def upto(self, sym, h, i):
        """(n, mean, sd) of excess returns for start months 0..i."""
        if i < 0:
            return 0, None, None
        n, s1, s2 = self.pref(sym, h)[min(i, self.p.n - 1)]
        if n < 2:
            return int(n), None, None
        mu = s1 / n
        return int(n), mu, math.sqrt(max(s2 / n - mu * mu, 0.0))

    def log_sd(self, sym, h, i):
        """Standard deviation of the log total return over h months, start months 0..i (None when fewer than 2)."""
        if i < 0:
            return None
        xs = [math.log(1.0 + x[1]) for x in self.p.fwd(sym, h)[: i + 1] if x is not None and x[1] > -1.0]
        if len(xs) < 2:
            return None
        m = sum(xs) / len(xs)
        return math.sqrt(sum((x - m) ** 2 for x in xs) / len(xs))


def outcome_range(total, cash, log_sd):
    """(bad case 1 in 10, good case 1 in 10, chance of beating bills) for an expected total return, with outcomes spread
    evenly in logs around it, so a loss can never be larger than the money put in."""
    if not (is_num(total) and is_num(log_sd)) or total <= -1.0 or log_sd <= 0:
        return None, None, None
    mid = math.log(1.0 + total) - log_sd * log_sd / 2.0
    beat = 0.5 * (1 + math.erf((mid - math.log(1.0 + cash)) / log_sd / math.sqrt(2)))
    return math.exp(mid - 1.2816 * log_sd) - 1.0, math.exp(mid + 1.2816 * log_sd) - 1.0, beat


def quantile(xs, q):
    xs = sorted(xs)
    if not xs:
        return None
    pos = (len(xs) - 1) * q
    lo = int(math.floor(pos))
    hi = min(lo + 1, len(xs) - 1)
    return xs[lo] + (xs[hi] - xs[lo]) * (pos - lo)


def horizon_read(paths, usual, sym, h, analog_idx, last_start):
    """What `sym` did over h months after the look-alike months (indexes), with the usual result to shrink toward.
    last_start: the last start month index whose outcome was known at the time of the read."""
    fw = paths.fwd(sym, h)
    xs = [fw[i] for i in analog_idx if fw[i] is not None]
    n = len(xs)
    if n < MIN_ANALOGS:
        return None
    ex = [x[0] for x in xs]
    tot = [x[1] for x in xs]
    dds = [x[2] for x in xs]
    m = sum(ex) / n
    var = sum((e - m) ** 2 for e in ex) / max(n - 1, 1)
    un, umu, usd = usual.upto(sym, h, last_start)
    if umu is None or un < MIN_ANALOGS:
        umu, usd = m, math.sqrt(var)
    mu = (n * m + SHRINK * umu) / (n + SHRINK)
    sd = math.sqrt(max((n * var + SHRINK * usd * usd) / (n + SHRINK), 1e-12))
    score = mu / sd * math.sqrt(12.0 / h)
    return {
        "h": h, "n": n, "exp_excess": mu, "raw_excess": m, "usual_excess": umu, "sd": sd, "score": score,
        "exp_total": sum(tot) / n, "median_total": quantile(tot, 0.5), "p10": quantile(tot, 0.1), "p90": quantile(tot, 0.9),
        "hit": sum(1 for e in ex if e > 0) / n, "avg_dd": sum(dds) / n, "worst_dd": min(dds),
    }


def best_hold(reads):
    """reads: {h: read or None} -> (best read or None, every read). The hold is the horizon with the best yearly
    score among those whose expected return beats bills and that beat bills at least half the time."""
    ok = [r for r in reads.values() if r and r["exp_excess"] > 0 and r["hit"] >= MIN_HIT_FOR_HOLD]
    if not ok:
        return None
    return max(ok, key=lambda r: (r["score"], -r["h"]))


def asset_score(reads):
    """One number to rank by: the best hold's score, or for an asset with no hold the best (negative) score so
    'avoid' rows still sort among themselves."""
    b = best_hold(reads)
    if b:
        return b["score"], b
    xs = [r["score"] for r in reads.values() if r]
    return (max(xs) if xs else None), None


# ---------------------------------------------------------------- ranking at one month

def read_month(zb, paths, usual, t, syms, feats_grid_from=None):
    """Everything the board says at month t using only what was known then.

    Returns {"z", "pillars", "analogs": {h: [(month, d)]}, "rows": {sym: {"score", "best", "reads"}}}."""
    st = zb.stats(t)
    zt = zb.z(t, st)
    ti = paths.pos[t]
    cand_all = []
    for m in zb.grid:
        if m >= t:
            break
        if feats_grid_from and m < feats_grid_from:
            continue
        z = zb.z(m, st)
        if z:
            cand_all.append((m, z))
    analogs = {}
    for h in HORIZONS:
        last = ti - h
        cand = [(m, z) for m, z in cand_all if paths.pos[m] <= last]
        analogs[h] = pick_analogs(zt, cand)
    rows = {}
    for sym in syms:
        reads = {}
        for h in HORIZONS:
            idx = [paths.pos[m] for m, _ in analogs[h]]
            reads[h] = horizon_read(paths, usual, sym, h, idx, ti - h)
        sc, best = asset_score(reads)
        if sc is not None:
            rows[sym] = {"score": sc, "best": best, "reads": reads}
    return {"z": zt, "pillars": pillar_reads(zt), "analogs": analogs, "rows": rows}


def slim(rd):
    """A read_month result cut to what the test and the blend use later (keeps memory small over 30 years)."""
    rows = {}
    for s, r in rd["rows"].items():
        b = r["best"]
        rows[s] = {"score": r["score"], "best": {"h": b["h"], "exp_excess": b["exp_excess"]} if b else None,
                   "reads": {h: ({"score": x["score"], "exp_excess": x["exp_excess"]} if x else None) for h, x in r["reads"].items()}}
    return {"pillars": rd["pillars"], "analogs": rd["analogs"], "rows": rows}


# ---------------------------------------------------------------- scoring the rule against what came next

def ranks(xs):
    order = sorted(range(len(xs)), key=lambda i: xs[i])
    r = [0.0] * len(xs)
    i = 0
    while i < len(order):
        j = i
        while j + 1 < len(order) and xs[order[j + 1]] == xs[order[i]]:
            j += 1
        avg = (i + j) / 2.0
        for k in range(i, j + 1):
            r[order[k]] = avg
        i = j + 1
    return r


def spearman(a, b):
    if len(a) < 5:
        return None
    ra, rb = ranks(a), ranks(b)
    n = len(a)
    ma, mb = sum(ra) / n, sum(rb) / n
    cov = sum((x - ma) * (y - mb) for x, y in zip(ra, rb))
    va = sum((x - ma) ** 2 for x in ra)
    vb = sum((y - mb) ** 2 for y in rb)
    if va <= 0 or vb <= 0:
        return None
    return cov / math.sqrt(va * vb)


def summarize_ic(ics, h):
    """Mean IC, share of months positive and a t-statistic that counts overlapping holds once (n / h)."""
    xs = [x for x in ics if x is not None]
    if len(xs) < 12:
        return None
    m = sum(xs) / len(xs)
    sd = math.sqrt(sum((x - m) ** 2 for x in xs) / max(len(xs) - 1, 1))
    neff = max(len(xs) / float(h), 2.0)
    t = m / (sd / math.sqrt(neff)) if sd > 0 else None
    return {"months": len(xs), "ic": m, "positive": sum(1 for x in xs if x > 0) / len(xs), "t": t}


def walk_forward(zb, paths, usual, groups, test_from=TEST_FROM, test_to=None, top_n=TOP_N, bench="SPY", members=None,
                 reads=None, rows_fn=None):
    """Run the rule month by month and score it.

    groups: {group: [syms]}. Returns per group: IC per horizon, the pick record (each top pick's realised excess
    over its own hold vs the group's median asset over the same hold), a monthly top-pick portfolio vs the benchmark
    and the group's equal weight, and a per-asset record of its picks. Also returns, per test month, the top picks
    and the regime pillars (for the history file).

    members: optional {group: function(month) -> set of symbols in the group that month}, so a group such as the
    S&P 500 is tested on the companies that were in it at the time, not on today's survivors.

    reads: optional {month: read_month(...)} already made; rows_fn: optional function(month, group) -> rows in
    read_month's shape ({sym: {"score", "best", "reads": {h: {"score", ...}}}}) to test another ranking rule."""
    grid = paths.grid
    months = [m for m in grid if m >= test_from and (test_to is None or m <= test_to)]
    allsyms = sorted({s for g in groups.values() for s in g})
    res = {g: {"ic": {h: [] for h in HORIZONS}, "picks": [], "curve": [], "asset": {}} for g in groups}
    timeline = []
    for t in months:
        ti = paths.pos[t]
        rd = reads[t] if reads and t in reads else read_month(zb, paths, usual, t, allsyms)
        rows = rd["rows"]
        tl = {"m": t, "pillars": {k: round(v, 3) for k, v in rd["pillars"].items()}, "top": {}}
        for g, syms in groups.items():
            if rows_fn:
                rows = rows_fn(t, g)
            mem = members.get(g)(t) if members and members.get(g) else None
            have = [s for s in syms if s in rows and (mem is None or s in mem)]
            # IC per horizon: score at h vs realised excess over h
            for h in HORIZONS:
                a, b = [], []
                for s in have:
                    r = rows[s]["reads"].get(h)
                    x = paths.fwd(s, h)[ti]
                    if r and x is not None:
                        a.append(r["score"])
                        b.append(x[0])
                res[g]["ic"][h].append(spearman(a, b) if len(a) >= 5 else None)
            ranked = sorted([s for s in have if rows[s]["best"]], key=lambda s: -rows[s]["score"])
            top = ranked[:top_n]
            tl["top"][g] = top
            # pick record over each pick's own hold
            for s in top:
                b = rows[s]["best"]
                h = b["h"]
                x = paths.fwd(s, h)[ti]
                if x is None:
                    continue
                peers = [paths.fwd(p, h)[ti] for p in have]
                peers = [p[0] for p in peers if p is not None]
                med = quantile(peers, 0.5) if peers else None
                rec = {"m": t, "s": s, "h": h, "pred": b["exp_excess"], "real": x[0], "tot": x[1], "dd": x[2],
                       "beat_group": (x[0] > med) if med is not None else None}
                res[g]["picks"].append(rec)
                ar = res[g]["asset"].setdefault(s, {"n": 0, "hit": 0, "sum": 0.0, "beat": 0, "beat_n": 0})
                ar["n"] += 1
                ar["hit"] += 1 if x[0] > 0 else 0
                ar["sum"] += x[0]
                if rec["beat_group"] is not None:
                    ar["beat_n"] += 1
                    ar["beat"] += 1 if rec["beat_group"] else 0
            # one-month top-pick portfolio vs the benchmark and the group's equal weight
            r_top = [paths.ret1(s, ti) for s in top]
            r_top = [x for x in r_top if x is not None]
            r_all = [paths.ret1(s, ti) for s in have]
            r_all = [x for x in r_all if x is not None]
            r_b = paths.ret1(bench, ti) if bench in paths.L else None
            if r_top and r_all and r_b is not None:
                res[g]["curve"].append((t, sum(r_top) / len(r_top), sum(r_all) / len(r_all), r_b, list(top)))
        timeline.append(tl)
    out = {}
    for g in groups:
        R = res[g]
        picks = R["picks"]
        done = [p for p in picks]
        summ = {}
        for h in HORIZONS:
            summ[h] = summarize_ic(R["ic"][h], h)
        rec = None
        if done:
            bg = [p for p in done if p["beat_group"] is not None]
            rec = {"picks": len(done), "beat_bills": sum(1 for p in done if p["real"] > 0) / len(done),
                   "avg_excess": sum(p["real"] for p in done) / len(done),
                   "avg_pred": sum(p["pred"] for p in done) / len(done),
                   "beat_group": (sum(1 for p in bg if p["beat_group"]) / len(bg)) if bg else None,
                   "avg_dd": sum(p["dd"] for p in done) / len(done)}
            for lo, hi, name in (("2001-01", "2009-12", "2001-2009"), ("2010-01", "2019-12", "2010-2019"), ("2020-01", "2099-12", "2020 on")):
                part = [p for p in done if lo <= p["m"] <= hi]
                if part:
                    bgp = [p for p in part if p["beat_group"] is not None]
                    rec.setdefault("eras", []).append({
                        "era": name, "picks": len(part), "beat_bills": sum(1 for p in part if p["real"] > 0) / len(part),
                        "avg_excess": sum(p["real"] for p in part) / len(part),
                        "beat_group": (sum(1 for p in bgp if p["beat_group"]) / len(bgp)) if bgp else None})
        curve = R["curve"]
        cstats = None
        if len(curve) >= 24:
            def growth(ix):
                g_, out_ = 1.0, []
                for row in curve:
                    g_ *= 1 + row[ix]
                    out_.append(g_)
                return out_
            gt, ga, gb = growth(1), growth(2), growth(3)
            yrs = len(curve) / 12.0

            def cagr(v):
                return v ** (1 / yrs) - 1 if v > 0 else None

            def mdd(series):
                peak, worst = series[0], 0.0
                for v in series:
                    peak = max(peak, v)
                    worst = min(worst, v / peak - 1)
                return worst

            def vol(ix):
                xs = [row[ix] for row in curve]
                mu = sum(xs) / len(xs)
                return math.sqrt(sum((x - mu) ** 2 for x in xs) / (len(xs) - 1)) * math.sqrt(12)
            cstats = {"from": curve[0][0], "to": curve[-1][0], "months": len(curve),
                      "top": {"cagr": cagr(gt[-1]), "max_dd": mdd(gt), "vol": vol(1), "beat_bench_months": sum(1 for r in curve if r[1] > r[3]) / len(curve)},
                      "group": {"cagr": cagr(ga[-1]), "max_dd": mdd(ga), "vol": vol(2)},
                      "bench": {"cagr": cagr(gb[-1]), "max_dd": mdd(gb), "vol": vol(3)},
                      "series": [[r[0], round(a, 4), round(b, 4), round(c, 4)] for r, a, b, c in zip(curve, gt, ga, gb)]}
        # strict test (2026-12-23, aws/shared/strict_test.py): costs from the names replaced each month, survivors, luck
        try:
            kind = "stocks" if g in ("stocks", "industries") else "funds"
            surv = "free" if g in ("assets", "sectors") else "partly"
            strict = S.strict_record([(c[0], c[4], c[1], c[2]) for c in curve], kind=kind, survivor=surv, set_from="2001-01",
                                     note="top picks each month against the group's equal weight; ETFs and stocks are today's list "
                                          "(stocks: members of each month), so names that closed early are missing")
        except Exception as e:  # noqa: BLE001
            strict = {"error": str(e)[:200]}
        out[g] = {"ic": summ, "record": rec, "portfolio": cstats, "strict": strict,
                  "asset": {s: {"picked": a["n"], "beat_bills": a["hit"] / a["n"], "avg_excess": a["sum"] / a["n"],
                                "beat_group": (a["beat"] / a["beat_n"]) if a["beat_n"] else None}
                            for s, a in R["asset"].items()},
                  "recent_picks": [p for p in picks if p["m"] >= add_months(months[-1], -36)] if months else []}
    return out, timeline


# ---------------------------------------------------------------- plain words for today's regime

def describe(feats, t):
    """Plain-language labels for each pillar from the raw readings at month t (or the latest before it)."""
    def at(k):
        s = feats.get(k) or {}
        best = None
        for m in sorted(s):
            if m <= t:
                best = (m, s[m])
        return best

    def v(k):
        x = at(k)
        return x[1] if x else None

    out = {}
    ff, ff12, curve, real = v("ff"), v("ff12"), v("curve"), v("real")
    if is_num(ff12):
        pol = "the Fed has been cutting" if ff12 <= -0.5 else "the Fed has been raising" if ff12 >= 0.5 else "the Fed has been on hold"
        cv = ("an inverted yield curve" if is_num(curve) and curve < 0 else "a flat yield curve" if is_num(curve) and curve < 1
              else "a steep yield curve" if is_num(curve) else "")
        rr = ("rates above inflation" if is_num(real) and real > 0.5 else "rates below inflation" if is_num(real) and real < -0.5
              else "rates near inflation")
        out["rates"] = "%s; %s, %s" % (pol[0].upper() + pol[1:], cv, rr) if cv else pol
    core, tr = v("core"), v("core_trend")
    if is_num(core):
        lvl = "high" if core >= 3.5 else "above target" if core >= 2.5 else "near target" if core >= 1.5 else "low"
        drift = (" and speeding up" if is_num(tr) and tr > 0.3 else " and slowing" if is_num(tr) and tr < -0.3 else " and steady")
        out["inflation"] = "Core inflation %s (%.1f%%)%s" % (lvl, core, drift)
    m2, nf = v("m2"), v("nfci")
    if is_num(m2) or is_num(nf):
        a = ("money growing fast" if is_num(m2) and m2 >= 8 else "money growing" if is_num(m2) and m2 >= 3
             else "money barely growing" if is_num(m2) and m2 >= 0 else "money shrinking" if is_num(m2) else "")
        b = ("loose financial conditions" if is_num(nf) and nf < -0.3 else "tight financial conditions" if is_num(nf) and nf > 0.3
             else "normal financial conditions" if is_num(nf) else "")
        out["liquidity"] = (", ".join(x for x in (a, b) if x)).capitalize()
    cr, vx, trd = v("credit"), v("vix"), v("trend")
    if is_num(vx) or is_num(cr):
        calm = ("calm" if is_num(vx) and vx < 16 else "normal" if is_num(vx) and vx < 22 else "nervous" if is_num(vx) and vx < 30 else "stressed")
        tr_ = ("stocks above their 10-month trend" if is_num(trd) and trd > 0 else "stocks below their 10-month trend" if is_num(trd) else "")
        spread = ("tight credit spreads" if is_num(cr) and cr < 1.9 else "wide credit spreads" if is_num(cr) and cr > 2.8 else "normal credit spreads")
        out["risk"] = "Markets %s, %s, %s" % (calm, spread, tr_) if tr_ else "Markets %s, %s" % (calm, spread)
    cd, yen, dol = v("carry_diff"), v("yen12"), v("dollar12")
    if is_num(cd):
        pay = "borrowing in yen pays %.1f points" % cd if cd > 0 else "borrowing in yen costs %.1f points" % -cd
        y = (", yen weakening" if is_num(yen) and yen > 3 else ", yen strengthening (carry unwinding risk)" if is_num(yen) and yen < -3 else ", yen steady")
        d = (", dollar rising" if is_num(dol) and dol > 3 else ", dollar falling" if is_num(dol) and dol < -3 else ", dollar steady" if is_num(dol) else "")
        out["carry"] = (pay + y + d).capitalize() if not pay[0].isupper() else pay + y + d
        out["carry"] = out["carry"][0].upper() + out["carry"][1:]
    un, ip = v("unemp12"), v("indpro")
    if is_num(un) or is_num(ip):
        a = ("unemployment rising" if is_num(un) and un >= 0.3 else "unemployment falling" if is_num(un) and un <= -0.3 else "unemployment steady")
        b = ("output growing" if is_num(ip) and ip > 1 else "output shrinking" if is_num(ip) and ip < -1 else "output flat") if is_num(ip) else ""
        out["growth"] = (", ".join(x for x in (a, b) if x)).capitalize()
    return out
