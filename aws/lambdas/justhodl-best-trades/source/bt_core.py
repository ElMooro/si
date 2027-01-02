"""bt_core - the best trades rule and its honest record. Pure: no S3, no clock, no network.

Months are "YYYY-MM". A list is one picking method's ranked names at a month end (best first). A trade is held from that
month end to the next one. rets[sym][month] is the return DURING that month, so names picked at the end of month m earn
rets[sym][nxt(m)].

The rule was chosen on 1996-2010 only, from the grid in RULES, and is judged on 2011 onward (see docs/audit/2026-12-21/
best-trades-study.json, which this module's grid() reproduces).
"""
from __future__ import annotations

import math

START, TRAIN_END, TEST_FROM = "1996-01", "2010-12", "2011-01"
LISTS = ["vmq", "etf", "asset", "theme", "score"]      # the order names are taken in when two lists want the same one
COST = 0.001            # every buy and every sell pays 0.10% (spread and slippage; no commission)
RISK_OFF = -0.1         # the market regime verdict's own line: a risk score at or under this reads "risk off"
VOL_MONTHS, VOL_MIN, VOL_FLOOR, VOL_UNKNOWN = 24, 8, 0.05, 0.25
SHRINK = 60             # months of the pooled average mixed into one list's own average
RULE = {"select": "top2", "weight": "eq", "gate": "cash"}    # best Sharpe ratio on 1996-2010 (study file)
BENCH_SAME = {"SPY", "IVV", "VOO", "SPYM", "SPLG", "^GSPC"}   # the benchmark itself is never a pick
# funds that hold the same thing: only one of a family can be on the list at once
TWIN = {"IAU": "GLD", "GLDM": "GLD", "QQQM": "QQQ", "SOXX": "SMH", "IEMG": "EEM", "VWO": "EEM", "XLRE": "VNQ", "VGT": "XLK",
        "IYW": "XLK", "IJH": "MDY", "IEFA": "EFA", "VEA": "EFA", "BND": "AGG", "SGOV": "BIL", "FBTC": "IBIT", "IBB": "XBI"}


def nxt(m, k=1):
    i = int(m[:4]) * 12 + int(m[5:7]) - 1 + k
    return "%04d-%02d" % (i // 12, i % 12 + 1)


def months(a, b):
    out = []
    while a <= b:
        out.append(a)
        a = nxt(a)
    return out


def finite(x):
    return isinstance(x, (int, float)) and not isinstance(x, bool) and math.isfinite(x)


def mean(xs):
    return sum(xs) / len(xs) if xs else None


def stdev(xs):
    if len(xs) < 3:
        return None
    m = mean(xs)
    return math.sqrt(sum((x - m) ** 2 for x in xs) / (len(xs) - 1))


def quantile(xs, q):
    xs = sorted(xs)
    if not xs:
        return None
    p = (len(xs) - 1) * q
    i = int(p)
    return xs[i] if i + 1 >= len(xs) else xs[i] + (p - i) * (xs[i + 1] - xs[i])


def rets_of(closes):
    """{month: close} -> {month: return during the month}; only consecutive months count."""
    out = {}
    for m, v in closes.items():
        p = closes.get(nxt(m, -1))
        if finite(p) and finite(v) and p > 0 and v > 0:
            out[m] = v / p - 1
    return out


def splice(first, older):
    """the fund's own months where it traded, the index it tracks before."""
    out = dict(older or {})
    if first:
        a = min(first)
        out = {m: v for m, v in out.items() if m < a}
        out.update(first)
    return out


class Book:
    """Everything the rule needs: lists {month: {list id: [sym, ...]}}, rets, cash {month: return}, risk {month: score},
    trade {sym: the US ticker it is bought as}."""

    def __init__(self, lists, rets, cash, risk, trade=None):
        self.lists, self.rets, self.cash_, self.risk, self.trade = lists, rets, cash, risk, trade or {}
        self.active = list(LISTS)       # the lists allowed to pick
        self._vol = {}
        self._last_cash = cash[max(cash)] if cash else 0.0

    def ticker(self, s):
        return self.trade.get(s, s)

    def family(self, s):
        t = self.ticker(s)
        return TWIN.get(t, t)

    def cash(self, m):
        """bill return over the month after m."""
        v = self.cash_.get(m)
        return v if finite(v) else self._last_cash

    def fwd(self, s, m, n=1):
        g = 1.0
        for k in range(1, n + 1):
            r = (self.rets.get(s) or {}).get(nxt(m, k))
            if not finite(r):
                return None
            g *= 1 + r
        return g - 1

    def vol(self, s, m):
        """yearly swing of the last 24 months known at the end of m."""
        key = (s, m)
        if key not in self._vol:
            r = self.rets.get(s) or {}
            xs = [r[k] for k in (nxt(m, -i) for i in range(VOL_MONTHS)) if finite(r.get(k))]
            sd = stdev(xs) if len(xs) >= VOL_MIN else None
            self._vol[key] = max(sd * math.sqrt(12), VOL_FLOOR) if sd is not None else None
        return self._vol[key]

    def risk_off(self, m):
        x = self.risk.get(m)
        return finite(x) and x <= RISK_OFF


def take(book, m, n_each, need_fwd=True):
    """the first n_each names of every list at month m, no name or same-exposure fund twice, the S&P 500 itself never:
    [(sym, list id, place in its list, [every list that has it in its own first five])]."""
    ls = book.lists.get(m) or {}
    seen, out = set(), []
    fam5 = {k: {book.family(s) for s in (ls.get(k) or [])[:5]} for k in book.active}
    for k in book.active:
        got = 0
        for i, s in enumerate(ls.get(k) or []):
            f = book.family(s)
            if book.ticker(s) in BENCH_SAME or s in BENCH_SAME or f in seen:
                continue
            if need_fwd and book.fwd(s, m) is None:
                continue
            seen.add(f)
            out.append((s, k, i + 1, [q for q in book.active if q == k or f in fam5[q]]))
            got += 1
            if got == n_each:
                break
    return out


def list_means(book, ms):
    """{month: {list: average monthly return over cash of its first five names, using only months already finished}}"""
    acc, out = {k: [] for k in LISTS}, {}
    for m in ms:
        allx = [x for v in acc.values() for x in v]
        g = mean(allx) if len(allx) >= 24 else 0.006
        out[m] = {k: (sum(v) + SHRINK * g) / (len(v) + SHRINK) for k, v in acc.items()}
        for k in LISTS:
            rs = [book.fwd(s, m) for s in ((book.lists.get(m) or {}).get(k) or [])[:5]]
            rs = [r for r in rs if r is not None]
            if rs:
                acc[k].append(mean(rs) - book.cash(m))
    return out


def choose(book, m, select, lm=None):
    if select in ("top1", "top2"):
        return take(book, m, 1 if select == "top1" else 2)
    pool = take(book, m, 5)
    n = int(select[-2:]) if select[-2:].isdigit() else int(select[-1])
    cap = max(2, int(n * 0.4))
    v = lambda p: book.vol(p[0], m) or VOL_UNKNOWN
    if select.startswith("rr"):
        pool.sort(key=lambda p: -(lm[m][p[1]] * 12 / v(p)))
    else:
        pool.sort(key=v)
    cnt, out = {}, []
    for p in pool:
        if cnt.get(p[1], 0) < cap:
            cnt[p[1]] = cnt.get(p[1], 0) + 1
            out.append(p)
        if len(out) == n:
            break
    return out


def simulate(book, ms, rule, cost=COST, lm=None):
    """monthly returns after costs: {month the return was earned: r}, picks per signal month, yearly turnover."""
    prev, out, picks, turn = {}, {}, {}, []
    for m in ms:
        ps = choose(book, m, rule["select"], lm)
        w = {p[0]: (1.0 if rule["weight"] == "eq" else 1.0 / (book.vol(p[0], m) or VOL_UNKNOWN)) for p in ps}
        t = sum(w.values())
        g = 1.0
        if rule["gate"] != "none" and book.risk_off(m):
            g = 0.5 if rule["gate"] == "half" else 0.0
        w = {s: g * x / t for s, x in w.items()} if t else {}
        tr = sum(abs(w.get(s, 0) - prev.get(s, 0)) for s in set(w) | set(prev))
        turn.append(tr / 2)
        r = sum(x * book.fwd(s, m) for s, x in w.items()) + (1 - sum(w.values())) * book.cash(m) - cost * tr
        out[nxt(m)] = r
        picks[m] = ps
        prev = w
    return out, picks, (mean(turn) or 0) * 12


def stats(rs, cash=None):
    """{month: return} -> yearly growth, swing, Sharpe over bills, worst fall."""
    ks = sorted(rs)
    if len(ks) < 12:
        return None
    lv = pk = 1.0
    dd = 0.0
    for k in ks:
        lv *= 1 + rs[k]
        pk = max(pk, lv)
        dd = min(dd, lv / pk - 1)
    ex = [rs[k] - (cash(nxt(k, -1)) if cash else 0.0) for k in ks]
    sd = stdev(list(rs.values()))
    se = stdev(ex)
    return {"months": len(ks), "from": ks[0], "to": ks[-1], "cagr": round(lv ** (12 / len(ks)) - 1, 4), "vol": round(sd * math.sqrt(12), 4),
            "sharpe": round(mean(ex) / se * math.sqrt(12), 3) if se else None, "mdd": round(dd, 4), "growth": round(lv, 3)}


def versus(rs, bench, cash):
    """the picks against the benchmark, month by month: average gap and its t-stat, share of months ahead, and what is
    left after allowing for how much market they carry (alpha a year, its t-stat, beta)."""
    ks = [k for k in sorted(rs) if finite(bench.get(k))]
    if len(ks) < 24:
        return None
    d = [rs[k] - bench[k] for k in ks]
    x = [bench[k] - cash(nxt(k, -1)) for k in ks]
    y = [rs[k] - cash(nxt(k, -1)) for k in ks]
    mx, my = mean(x), mean(y)
    sxx = sum((a - mx) ** 2 for a in x)
    b = sum((a - mx) * (c - my) for a, c in zip(x, y)) / sxx
    a = my - b * mx
    s2 = sum((c - a - b * q) ** 2 for q, c in zip(x, y)) / (len(ks) - 2)
    se = math.sqrt(s2 * (1 / len(ks) + mx * mx / sxx))
    sd = stdev(d)
    return {"months": len(ks), "ahead_pct": round(100 * sum(1 for v in d if v > 0) / len(d), 1), "gap_m": round(mean(d), 5),
            "t": round(mean(d) / sd * math.sqrt(len(d)), 2) if sd else None, "alpha": round(12 * a, 4),
            "alpha_t": round(a / se, 2) if se else None, "beta": round(b, 2)}


def split(rs, lo=None, hi=None):
    return {k: v for k, v in rs.items() if (lo is None or k >= lo) and (hi is None or k <= hi)}


SELECTS = ("top1", "top2", "rr5", "rr10", "calm5", "calm10")
RULES = [{"select": s, "weight": w, "gate": g} for s in SELECTS for w in ("eq", "iv") for g in ("none", "half", "cash")]


def grid(book, ms):
    """every rule tried, best 1996-2010 Sharpe first, with its 2011+ result beside it."""
    lm = list_means(book, ms)
    rows = []
    for r in RULES:
        rs, _, to = simulate(book, ms, r, lm=lm)
        rows.append(dict(r, early=stats(split(rs, None, TRAIN_END), book.cash), late=stats(split(rs, TEST_FROM), book.cash), turnover=round(to, 2)))
    rows.sort(key=lambda x: -(x["early"]["sharpe"] or -9))
    return rows


def is_coin(s):
    return s.endswith("USD") and s[:-3] in ("BTC", "ETH", "SOL", "XRP", "BNB", "ADA", "DOGE", "LTC") or s in ("IBIT", "ETHA", "FBTC")


def list_record(book, ms, k, group=None, n=5, coins=True, taken=None):
    """one method on the shared yardstick: its first n names held a month (after costs) against its own group. The same
    exposure counts once (GLD and IAU are one name). coins=False leaves bitcoin and ether out; taken = {month: names}
    judges the names the rule really took from this list instead."""
    prev, rs = set(), {}
    for m in ms:
        ss, fam = [], set()
        for s in (book.lists.get(m) or {}).get(k) or [] if taken is None else taken.get(m) or []:
            f = book.family(s)
            if book.fwd(s, m) is None or s in BENCH_SAME or book.ticker(s) in BENCH_SAME or f in fam or (not coins and is_coin(s)):
                continue
            fam.add(f)
            ss.append(s)
            if len(ss) == n:
                break
        if not ss:
            continue
        cur = set(ss)
        ch = len(cur ^ prev) / len(cur | prev) if prev else 1.0
        rs[nxt(m)] = mean([book.fwd(s, m) for s in ss]) - 2 * COST * ch
        prev = cur
    out = {}
    for nm, a, b in (("early", None, TRAIN_END), ("late", TEST_FROM, None)):
        x = split(rs, a, b)
        g = split({q: v for q, v in (group or {}).items() if q in x}, a, b)
        out[nm] = {"picks": stats(x, book.cash), "group": stats(g, book.cash)}
        if len(g) >= 24:
            d = [x[q] - g[q] for q in g]
            sd = stdev(d)
            out[nm]["t_group"] = round(mean(d) / sd * math.sqrt(len(d)), 2) if sd else None
    return out, rs


def ahead(rec):
    """the picks grew faster than their own group from 2011 on"""
    l = (rec or {}).get("late") or {}
    p, g = l.get("picks"), l.get("group")
    return bool(p and g and p["cagr"] > g["cagr"])


def may_pick(rec, took=None, no_coins=None):
    """a method may pick when its own engine's test passed and, on this shared yardstick from 2011 on, it grew faster than its
    own group three ways: its first five names, the two names the rule really takes from it, and without bitcoin and ether
    (one coin's run is not a method)."""
    return ahead(rec) and (took is None or ahead(took)) and (no_coins is None or ahead(no_coins))


def outcomes(book, picks, lo=TEST_FROM):
    """how the rule's own picks ended after 3 months, from 2011 on: per list the average gain, and for all of them the
    result over bills in units of each name's own usual 3-month swing (so a calm fund and a wild stock can share a table)."""
    per, pz, z, wins, raw = {k: [] for k in LISTS}, {k: [] for k in LISTS}, [], {k: [] for k in LISTS}, []
    for m, ps in picks.items():
        if m < lo:
            continue
        c3 = (1 + book.cash(m)) ** 3 - 1
        for s, k, _, _ in ps:
            r = book.fwd(s, m, 3)
            v = book.vol(s, m)
            if r is None:
                continue
            per[k].append(r - c3)
            wins[k].append(1 if r > 0 else 0)
            raw.append(r)
            if v:
                z.append((r - c3) / (v * 0.5))
                pz[k].append(z[-1])
    g = mean([x for v in per.values() for x in v]) or 0.0
    gz = mean(z) or 0.0
    lists = {k: {"n": len(v), "avg_x": round(mean(v), 4) if v else None, "exp_z": round((sum(pz[k]) + SHRINK * gz) / (len(pz[k]) + SHRINK), 3),
                 "up_pct": round(100 * mean(wins[k]), 1) if v else None} for k, v in per.items()}
    qs = {q: round(quantile(z, q / 100.0), 3) for q in (5, 10, 25, 50, 75, 90, 95)} if z else {}
    return {"n": len(raw), "avg_x": round(g, 4), "up_pct": round(100 * sum(1 for r in raw if r > 0) / len(raw), 1) if raw else None,
            "z": qs, "lists": lists}


def band(out, lid, vol, cash3):
    """expected 3-month gain, bad case (1 in 10), good case (1 in 10) and reward for risk for a name of a list. All three grow
    with the name's own swing: from 2011 on the average gain per unit of swing was about the same for calm and wild names."""
    v = (vol or VOL_UNKNOWN) * 0.5
    exp = out["lists"][lid]["exp_z"] * v + cash3
    bad = min(-0.001, cash3 + out["z"][10] * v)
    good = cash3 + out["z"][90] * v
    return {"exp": round(exp, 4), "bad": round(bad, 4), "good": round(good, 4), "rr": round(exp / -bad, 2)}


def coverage_check(book, picks):
    """were the bad and good cases honest? bands set on picks before 2011, checked on picks from 2011 on."""
    def zs(lo, hi):
        xs = []
        for m, ps in picks.items():
            if (lo and m < lo) or (hi and m > hi):
                continue
            c3 = (1 + book.cash(m)) ** 3 - 1
            for s, _, _, _ in ps:
                r, v = book.fwd(s, m, 3), book.vol(s, m)
                if r is not None and v:
                    xs.append((r - c3) / (v * 0.5))
        return xs
    a, b = zs(None, TRAIN_END), zs(TEST_FROM, None)
    if len(a) < 50 or len(b) < 50:
        return None
    lo, hi = quantile(a, 0.10), quantile(a, 0.90)
    return {"n": len(b), "below_bad_pct": round(100 * sum(1 for x in b if x < lo) / len(b), 1),
            "above_good_pct": round(100 * sum(1 for x in b if x > hi) / len(b), 1), "want_pct": 10.0}


def order_check(book, picks, lm, lo=TEST_FROM):
    """does the order on the page mean anything? the better-paid-for-risk half of each month's names against the other half."""
    a, b = {}, {}
    for m, ps in picks.items():
        if m < lo or len(ps) < 6:
            continue
        q = sorted(ps, key=lambda p: -(lm[m][p[1]] * 12 / (book.vol(p[0], m) or VOL_UNKNOWN)))
        h = len(q) // 2
        a[nxt(m)] = mean([book.fwd(p[0], m) for p in q[:h]])
        b[nxt(m)] = mean([book.fwd(p[0], m) for p in q[-h:]])
    return {"first_half": stats(a, book.cash), "second_half": stats(b, book.cash)}


def years(rs, bench):
    by = {}
    for k in sorted(rs):
        if finite(bench.get(k)):
            a = by.setdefault(k[:4], [1.0, 1.0, 0])
            a[0] *= 1 + rs[k]
            a[1] *= 1 + bench[k]
            a[2] += 1
    return [[y, round(v[0] - 1, 4), round(v[1] - 1, 4), v[2]] for y, v in sorted(by.items())]


def curve(series):
    """growth of $1 for several {month: return} series over their shared months: [[month, a, b, ...]]"""
    ks = sorted(set.intersection(*[set(s) for s in series]))
    g = [1.0] * len(series)
    out = []
    for k in ks:
        g = [x * (1 + s[k]) for x, s in zip(g, series)]
        out.append([k] + [round(x, 4) for x in g])
    return out


def yoy(cv):
    """12-month change of each column of a curve: [[month, a, b, ...]]"""
    ix = {r[0]: r for r in cv}
    out = []
    for r in cv:
        p = ix.get(nxt(r[0], -12))
        if p:
            out.append([r[0]] + [round(x / y - 1, 4) for x, y in zip(r[1:], p[1:])])
    return out
