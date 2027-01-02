"""Regime-weighted signal blend (methods 1.1 and 1.2; 1.2 sets the tables).

Version 1.0 ranked each asset by its own average result after the 24 past months that looked most like now. Its test
showed that 24 outcomes per asset are mostly noise: the ranking had no reliable power. This module keeps the regime
read but uses it where it is strong, choosing WHICH well-known price signals to trust in a regime like today's:

  signals per asset, each month, from prices known that month:
    mom12   12-month momentum, skipping the last month
    mom3    3-month momentum
    trend   price against its 10-month average
    lowvol  low volatility over the last 12 months (minus the volatility)
    rev     long-term reversal (minus the return from 3 years to 1 year back)
    analog  what the asset did after the look-alike months (the 1.0 read)

  For every past month whose outcome was known, how well each signal ranked the group over the next h months
  (rank correlation, "IC"). A signal's weight today = its average IC in the look-alike months, pulled toward its
  average IC over all known months. Signals that did not help (weight <= 0) get no weight.

  Expected return over bills for an asset = the group's regime-conditional average + the blend's past skill (IC)
  x the usual spread of results across the group x the asset's blended score. Risk = the asset's usual spread of
  h-month results; score = expected return over bills per year (1.1.2); risk is shown beside it, not divided into it.

Method 1.2 (2026-12-23) repairs the LEVEL of that expected return. 1.1 started every asset from the group's average, so
one to three year Treasuries were expected to beat bills by 10% a year next to stocks. Now an asset starts from its OWN
usual result, and the look-alike months and the signals can only shift it, by no more than its own spread allows:
    expected = own usual + (group's regime shift / group spread + skill x score) x min(own spread, group spread)
  The own usual is trusted as far as its record is long and steady: w = tau^2 / (tau^2 + se^2), se = own spread /
  sqrt(months / h), tau = the robust spread of usual results across the group; the rest leans on the group's middle usual
  result (matters for coins and young companies, not for Treasuries or the S&P 500).
"""
from __future__ import annotations

import math

import rb_core as C

SIGNALS = [
    ("mom12", "12-month momentum (skipping the last month)"),
    ("mom3", "3-month momentum"),
    ("trend", "price against its 10-month average"),
    ("lowvol", "low volatility over the last year"),
    ("rev", "long-term reversal (3 years to 1 year back)"),
    ("analog", "what it did after the look-alike months"),
]
SIG_KEYS = [k for k, _ in SIGNALS]
W_SHRINK = 24          # all-history IC counts like this many look-alike months
MIN_IC_MONTHS = 24     # a signal needs this many known months of IC before it can carry weight
MIN_GROUP = 5          # assets with data needed for a cross-sectional read


def price_signals(L, i):
    """{signal: value} for one asset at grid index i from its log prices L (None where history is short)."""
    def at(k):
        j = i - k
        return L[j] if 0 <= j < len(L) else None
    out = {}
    a, b = at(1), at(12)
    if a is not None and b is not None:
        out["mom12"] = a - b
    a, b = at(0), at(3)
    if a is not None and b is not None:
        out["mom3"] = a - b
    win = [at(k) for k in range(10)]
    if all(x is not None for x in win):
        out["trend"] = win[0] - sum(win) / 10.0
    win = [at(k) for k in range(13)]
    if all(x is not None for x in win):
        r = [win[k] - win[k + 1] for k in range(12)]
        mu = sum(r) / 12.0
        out["lowvol"] = -math.sqrt(sum((x - mu) ** 2 for x in r) / 11.0)
    a, b = at(12), at(36)
    if a is not None and b is not None:
        out["rev"] = -(a - b)
    return out


def rank_scores(vals):
    """{sym: value} -> {sym: rank score in [-1, 1]} (ties share the average rank)."""
    syms = list(vals)
    if len(syms) < 2:
        return {s: 0.0 for s in syms}
    r = C.ranks([vals[s] for s in syms])
    n = len(syms)
    return {s: 2.0 * r[k] / (n - 1) - 1.0 for k, s in enumerate(syms)}


class Blend:
    """Signals, their history of skill, and the blended read for one group of assets."""

    def __init__(self, paths, usual, syms, members=None):
        self.p = paths
        self.u = usual
        self.syms = [s for s in syms if s in paths.L]
        self.members = members
        self._sig = {}
        self._have = {}
        self._hset = {}
        self.analog = {}      # {(i, h): {sym: analog expected excess}} filled from 1.0 reads
        self.ic = {h: {k: [None] * paths.n for k in SIG_KEYS} for h in C.HORIZONS}
        self.blend_ic = {h: [None] * paths.n for h in C.HORIZONS}
        self.cs = {h: [None] * paths.n for h in C.HORIZONS}       # (group mean excess, cross-sectional sd)

    def have(self, i):
        if i not in self._have:
            m = self.p.grid[i]
            mem = self.members(m) if self.members else None
            L = self.p.L
            self._have[i] = [s for s in self.syms if L[s][i] is not None and (mem is None or s in mem)]
        return self._have[i]

    def sig(self, i):
        if i not in self._sig:
            out = {}
            for s in self.have(i):
                v = price_signals(self.p.L[s], i)
                if v:
                    out[s] = v
            self._sig[i] = out
        return self._sig[i]

    def sig_ranks(self, i, h):
        """{signal: {sym: rank score}} at index i (the analog signal at horizon h)."""
        sg = self.sig(i)
        out = {}
        for k in SIG_KEYS:
            if k == "analog":
                vals = self.analog.get((i, h)) or {}
                vals = {s: v for s, v in vals.items() if s in sg or s in self.have_set(i)}
            else:
                vals = {s: v[k] for s, v in sg.items() if k in v}
            if len(vals) >= MIN_GROUP:
                out[k] = rank_scores(vals)
        return out

    def have_set(self, i):
        if i not in self._hset:
            self._hset[i] = set(self.have(i))
        return self._hset[i]

    def learn(self, i):
        """Record, for start month i, how each signal ranked what came next (call once the outcome exists)."""
        for h in C.HORIZONS:
            if i + h >= self.p.n:
                continue
            rk = self.sig_ranks(i, h)
            outs = {}
            for s in self.have(i):
                x = self.p.fwd(s, h)[i]
                if x is not None:
                    outs[s] = x[0]
            if len(outs) >= MIN_GROUP:
                xs = list(outs.values())
                mu = sum(xs) / len(xs)
                sd = math.sqrt(sum((x - mu) ** 2 for x in xs) / max(len(xs) - 1, 1))
                self.cs[h][i] = (mu, sd)
            for k, r in rk.items():
                common = [s for s in r if s in outs]
                if len(common) >= MIN_GROUP:
                    self.ic[h][k][i] = C.spearman([r[s] for s in common], [outs[s] for s in common])

    def weights(self, h, ti, analog_idx):
        """{signal: weight} at test index ti from months whose h-month outcome was known (index <= ti - h)."""
        last = ti - h
        w = {}
        for k in SIG_KEYS:
            hist = [x for x in self.ic[h][k][: last + 1] if x is not None]
            if len(hist) < MIN_IC_MONTHS:
                continue
            allm = sum(hist) / len(hist)
            reg = [self.ic[h][k][j] for j in analog_idx if j <= last and self.ic[h][k][j] is not None]
            n = len(reg)
            wk = ((sum(reg) + W_SHRINK * allm) / (n + W_SHRINK)) if n else allm
            if wk > 0:
                w[k] = wk
        return w

    def base(self, h, ti, analog_idx):
        """(regime-conditional group mean excess, usual cross-sectional sd, usual group mean) for h months from index ti."""
        last = ti - h
        allc = [c for c in self.cs[h][: last + 1] if c is not None]
        if len(allc) < MIN_IC_MONTHS:
            return None, None, None
        amu = sum(c[0] for c in allc) / len(allc)
        asd = sum(c[1] for c in allc) / len(allc)
        reg = [self.cs[h][j] for j in analog_idx if j <= last and self.cs[h][j] is not None]
        n = len(reg)
        mu = ((sum(c[0] for c in reg) + C.SHRINK * amu) / (n + C.SHRINK)) if n else amu
        return mu, asd, amu

    def skill(self, h, ti, w):
        """Expected rank correlation of the blend: its own past record where there is one, else the weights'."""
        last = ti - h
        hist = [x for x in self.blend_ic[h][: last + 1] if x is not None]
        if len(hist) >= MIN_IC_MONTHS:
            m = sum(hist) / len(hist)
            return max(m, 0.0)
        return max(w.values()) if w else 0.0

    def usual_base(self, h, ti):
        """{sym: (usual result to start from, own spread)}: each asset's own usual excess return over h months from what
        was known at ti, leaning on the group's middle usual result only as far as its own record is short or wild."""
        own = {}
        for s in self.have(ti):
            n, umu, usd = self.u.upto(s, h, ti - h)
            if usd is None or n < C.MIN_ANALOGS or usd <= 0:
                continue
            own[s] = (n, umu, usd)
        if not own:
            return {}
        mid = C.quantile([v[1] for v in own.values()], 0.5)
        tau = 1.4826 * C.quantile([abs(v[1] - mid) for v in own.values()], 0.5)
        out = {}
        for s, (n, umu, usd) in own.items():
            se2 = usd * usd / max(n / float(h), 1.0)
            w = tau * tau / (tau * tau + se2) if tau > 0 else 1.0
            out[s] = (w * umu + (1 - w) * mid, usd)
        return out

    def read(self, ti, analogs):
        """{h: {sym: (blended score z, expected excess 1.1, risk sd, 1.1's ratio, expected excess 1.2)}} at index ti.
        analogs: {h: [grid indexes of look-alike months]}."""
        out = {}
        for h in C.HORIZONS:
            aidx = analogs.get(h) or []
            w = self.weights(h, ti, aidx)
            rk = self.sig_ranks(ti, h)
            mu_g, sd_cs, amu = self.base(h, ti, aidx)
            if mu_g is None:
                continue
            tw = sum(w.get(k, 0.0) for k in rk)
            comb = {}
            for s in self.have(ti):
                if tw <= 0:
                    comb[s] = 0.0
                    continue
                acc, ww = 0.0, 0.0
                for k, r in rk.items():
                    if k in w and s in r:
                        acc += w[k] * r[s]
                        ww += w[k]
                comb[s] = acc / ww if ww > 0 else 0.0
            # rank scores in [-1, 1] have sd ~0.58; scale to unit sd before the skill x spread step
            ic = self.skill(h, ti, w)
            rows = {}
            start = self.usual_base(h, ti)
            shift = (mu_g - amu) / sd_cs if sd_cs > 0 else 0.0    # what the look-alike months did to the whole group
            for s, c in comb.items():
                if s not in start:
                    continue
                z = c / 0.577
                exp = mu_g + ic * sd_cs * z
                own, usd = start[s]
                rows[s] = (z, exp, usd, exp / usd * math.sqrt(12.0 / h), own + (shift + ic * z) * min(usd, sd_cs))
            out[h] = {"rows": rows, "weights": w, "skill": ic, "base": mu_g, "usual": amu, "spread": sd_cs}
        return out

    def score_ic(self, ti, h, comb):
        """Record the realised rank correlation of the blend made at ti (once its outcome exists)."""
        outs = {}
        for s in comb:
            x = self.p.fwd(s, h)[ti]
            if x is not None:
                outs[s] = x[0]
        common = [s for s in comb if s in outs]
        if len(common) >= MIN_GROUP:
            self.blend_ic[h][ti] = C.spearman([comb[s] for s in common], [outs[s] for s in common])


def rows_from(rd, rule="1.2"):
    """B.read(...) -> rows in read_month's shape: {sym: {"score", "best", "reads": {h: {...}}}}.
    Score = expected return over bills per year (1.1.2). Dividing by risk (1.1.0-1.1.1) floated cash-like funds to the
    top and lost to the group in the live test, so risk is shown beside the score ("ratio", "sd") and not inside it.
    The hold is the horizon with the best yearly expected return that beats bills; none = avoid."""
    out = {}
    for h, x in rd.items():
        for s, (z, exp, sd, sc, exp12) in x["rows"].items():
            if rule != "1.1":
                exp, sc = exp12, exp12 / sd * math.sqrt(12.0 / h)
            r = out.setdefault(s, {"reads": {}})
            r["reads"][h] = {"h": h, "z": z, "exp_excess": exp, "sd": sd, "ratio": sc, "score": exp * 12.0 / h}
    for s, r in out.items():
        ok = [v for v in r["reads"].values() if v["exp_excess"] > 0]
        best = max(ok, key=lambda v: (v["score"], -v["h"])) if ok else None
        r["best"] = best
        r["score"] = best["score"] if best else max(v["score"] for v in r["reads"].values())
    return out


def build(paths, usual, groups, reads, members=None, start=None, last=None, rule="1.2"):
    """One Blend per group, its skill history filled from `start` (needs reads for those months), and every month's
    read from `start` to `last`. Returns (blends, {month: {group: (rows, read)}})."""
    months = [m for m in paths.grid if (start is None or m >= start) and (last is None or m <= last) and m in reads]
    blends, per = {}, {m: {} for m in months}
    for g, syms in groups.items():
        B = Blend(paths, usual, syms, members=(members or {}).get(g))
        for m in months:
            i = paths.pos[m]
            rows = reads[m]["rows"]
            for h in C.HORIZONS:
                B.analog[(i, h)] = {s: r["reads"][h]["exp_excess"] for s, r in rows.items()
                                    if s in B.have_set(i) and r["reads"].get(h)}
        for m in months:
            B.learn(paths.pos[m])
        for m in months:
            i = paths.pos[m]
            an = {h: [paths.pos[mm] for mm, _ in reads[m]["analogs"][h]] for h in C.HORIZONS}
            rd = B.read(i, an)
            for h, x in rd.items():
                B.score_ic(i, h, {s: r[0] for s, r in x["rows"].items()})
            per[m][g] = (rows_from(rd, rule), rd)
        blends[g] = B
    return blends, per
