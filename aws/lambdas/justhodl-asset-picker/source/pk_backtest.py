"""pk_backtest - honest monthly tests of each stock signal and of the blended score.

Pure functions. The panel is {month_end: {ticker: {"sig": {name: value}, "f1": r, "f3": r, "f12": r}}}
with forward returns measured from that month end (dividends in). Only members of the S&P 500 on that
day are in a month (point-in-time list, former members included), so companies that later failed or
were taken over stay in the test.

For every signal, each month:
  rank the members by the signal, take the top fifth ("picks") and compare with all members (equal weight).
  excess = picks' average forward return - all members' average.
  hit    = excess > 0.
  ic     = rank correlation between the signal and the forward return.
Then over the months: hit rate, average excess, average pick return, worst month, worst 12 months,
growth of $1 (monthly picks, 1-month holding), drawdown, and information ratio of the excess.

The blended score is built walk-forward: in each month the weight of a signal is its average 1-month
rank correlation over the months whose 1-month result was already known (a signal that has not worked
gets no weight). No month uses anything learned from itself or later, so every blended month is out of
sample. The record is also split at 2011 so the latest 15 years can be read alone.
"""
from __future__ import annotations

import math

SPLIT = "2011-01-01"
MIN_NAMES = 40          # a month needs this many members with the signal
MIN_TRAIN = 36          # months of known results before the blend may run
TOP = 0.2


def rankdata(xs):
    """Average ranks (1-based) with ties shared."""
    order = sorted(range(len(xs)), key=lambda i: xs[i])
    ranks = [0.0] * len(xs)
    i = 0
    while i < len(order):
        j = i
        while j + 1 < len(order) and xs[order[j + 1]] == xs[order[i]]:
            j += 1
        r = (i + j) / 2 + 1
        for k in range(i, j + 1):
            ranks[order[k]] = r
        i = j + 1
    return ranks


def spearman(a, b):
    if len(a) < 5:
        return None
    ra, rb = rankdata(a), rankdata(b)
    n = len(a)
    ma, mb = sum(ra) / n, sum(rb) / n
    num = sum((x - ma) * (y - mb) for x, y in zip(ra, rb))
    da = math.sqrt(sum((x - ma) ** 2 for x in ra))
    db = math.sqrt(sum((y - mb) ** 2 for y in rb))
    return None if da == 0 or db == 0 else num / (da * db)


def mean(xs):
    xs = [x for x in xs if x is not None]
    return sum(xs) / len(xs) if xs else None


def sd(xs):
    xs = [x for x in xs if x is not None]
    if len(xs) < 3:
        return None
    m = sum(xs) / len(xs)
    return math.sqrt(sum((x - m) ** 2 for x in xs) / (len(xs) - 1))


def winsor_z(vals):
    """Rank-based score in (-1, 1): robust to outliers and to different scales."""
    r = rankdata(vals)
    n = len(vals)
    return [2 * (x - 0.5) / n - 1 for x in r]


def month_rows(month, name, horizon="f1", sign=1):
    """[(signal, fwd)] for one signal in one month (members with both)."""
    out = []
    for t, row in month.items():
        v = row["sig"].get(name)
        f = row.get(horizon)
        if v is None or f is None:
            continue
        out.append((sign * v, f, t))
    return out


def one_month(rows):
    """Picks vs all for one month's [(signal, fwd, ticker)]."""
    if len(rows) < MIN_NAMES:
        return None
    rows = sorted(rows, key=lambda r: r[0], reverse=True)
    k = max(1, int(len(rows) * TOP))
    picks = [r[1] for r in rows[:k]]
    allr = [r[1] for r in rows]
    bottom = [r[1] for r in rows[-k:]]
    pa, aa = mean(picks), mean(allr)
    return {"pick": pa, "all": aa, "ex": pa - aa, "bot": mean(bottom), "worst_pick": min(picks),
            "ic": spearman([r[0] for r in rows], [r[1] for r in rows]), "n": len(rows)}


def summarize(months):
    """Record over [(day, one_month result)] with 1-month holding."""
    rs = [(d, m) for d, m in months if m]
    if not rs:
        return None
    ex = [m["ex"] for _, m in rs]
    pk = [m["pick"] for _, m in rs]
    al = [m["all"] for _, m in rs]
    ics = [m["ic"] for _, m in rs if m["ic"] is not None]
    g = gp = ga = 1.0
    peak, mdd = 1.0, 0.0
    curve = []
    for (d, m) in rs:
        gp *= 1 + m["pick"]
        ga *= 1 + m["all"]
        peak = max(peak, gp)
        mdd = min(mdd, gp / peak - 1)
        curve.append([d, round(gp, 4), round(ga, 4)])
    # worst 12 months of the picks (rolling)
    w12 = None
    for i in range(11, len(pk)):
        prod = 1.0
        for x in pk[i - 11: i + 1]:
            prod *= 1 + x
        w12 = prod - 1 if w12 is None else min(w12, prod - 1)
    yrs = len(rs) / 12
    sde = sd(ex)
    sdp = sd(pk)
    return {
        "months": len(rs), "from": rs[0][0], "to": rs[-1][0],
        "hit_rate": round(sum(1 for x in ex if x > 0) / len(ex), 4),
        "avg_excess_m": round(mean(ex), 5), "avg_pick_m": round(mean(pk), 5), "avg_all_m": round(mean(al), 5),
        "worst_month": round(min(pk), 4), "best_month": round(max(pk), 4),
        "worst_12m": None if w12 is None else round(w12, 4),
        "cagr_picks": round(gp ** (1 / yrs) - 1, 4) if yrs >= 1 else None,
        "cagr_all": round(ga ** (1 / yrs) - 1, 4) if yrs >= 1 else None,
        "max_drawdown": round(mdd, 4),
        "vol_picks": None if sdp is None else round(sdp * math.sqrt(12), 4),
        "sharpe_picks": None if not sdp else round(mean(pk) / sdp * math.sqrt(12), 3),
        "info_ratio": None if not sde else round(mean(ex) / sde * math.sqrt(12), 3),
        "avg_ic": None if not ics else round(mean(ics), 4),
        "ic_hit": None if not ics else round(sum(1 for x in ics if x > 0) / len(ics), 4),
        "curve": curve,
    }


def split_record(months):
    """Whole record plus before and from 2011."""
    return {
        "all": summarize(months),
        "early": summarize([(d, m) for d, m in months if d < SPLIT]),
        "late": summarize([(d, m) for d, m in months if d >= SPLIT]),
    }


def horizon_hits(panel, days, name, sign=1):
    """Hit rate and average excess at 3 and 12 months (overlapping months; for reading, not compounding)."""
    out = {}
    for h in ("f3", "f12"):
        ex = []
        for d in days:
            m = one_month(month_rows(panel[d], name, h, sign))
            if m:
                ex.append(m["ex"])
        if ex:
            out[h] = {"hit_rate": round(sum(1 for x in ex if x > 0) / len(ex), 4), "avg_excess": round(mean(ex), 5), "months": len(ex)}
    return out


def test_signal(panel, name, sign=1):
    days = sorted(panel)
    months = [(d, one_month(month_rows(panel[d], name, "f1", sign))) for d in days]
    rec = split_record(months)
    rec["horizons"] = horizon_hits(panel, days, name, sign)
    return rec


def blend_scores(month, weights):
    """Blended score per ticker for one month: weighted average of rank scores over the signals it has
    (needs signals carrying at least half the total weight)."""
    names = [n for n, w in weights.items() if w > 0]
    if not names:
        return {}
    per = {}
    for n in names:
        tick = [(t, r["sig"].get(n)) for t, r in month.items() if r["sig"].get(n) is not None]
        if len(tick) < MIN_NAMES:
            continue
        zs = winsor_z([v for _, v in tick])
        for (t, _), z in zip(tick, zs):
            per.setdefault(t, {})[n] = z
    tot = sum(weights[n] for n in names)
    out = {}
    for t, zs in per.items():
        w = sum(weights[n] for n in zs)
        if w < 0.5 * tot:
            continue
        out[t] = sum(weights[n] * z for n, z in zs.items()) / w
    return out


def walk_forward(panel, names, signs=None):
    """Blend the signals with weights learned only from earlier months; returns (months, weights by month)."""
    signs = signs or {}
    days = sorted(panel)
    ic_hist = {n: [] for n in names}
    months, wlog = [], []
    for i, d in enumerate(days):
        # results of month i-1 (1-month holding) are known at d
        if i >= 1:
            prev = days[i - 1]
            for n in names:
                m = one_month(month_rows(panel[prev], n, "f1", signs.get(n, 1)))
                if m and m["ic"] is not None:
                    ic_hist[n].append(m["ic"])
        if min((len(v) for v in ic_hist.values()), default=0) < MIN_TRAIN and max((len(v) for v in ic_hist.values()), default=0) < MIN_TRAIN:
            continue
        weights = {}
        for n in names:
            h = ic_hist[n]
            if len(h) < MIN_TRAIN:
                continue
            m, s = mean(h), sd(h)
            t = m / (s / math.sqrt(len(h))) if s else 0
            weights[n] = max(0.0, m) if t > 1.0 else 0.0
        if not any(weights.values()):
            continue
        signed = {t: {"sig": {n: (None if r["sig"].get(n) is None else signs.get(n, 1) * r["sig"][n]) for n in names}} for t, r in panel[d].items()}
        sc = blend_scores(signed, weights)
        rows = [(sc[t], panel[d][t].get("f1"), t) for t in sc if panel[d][t].get("f1") is not None]
        months.append((d, one_month(rows)))
        wlog.append((d, {n: round(w, 4) for n, w in weights.items()}))
    return months, wlog


def latest_weights(panel, names, signs=None):
    """Weights for today's blend from every month with a known 1-month result."""
    signs = signs or {}
    out = {}
    for n in names:
        h = []
        for d in sorted(panel):
            m = one_month(month_rows(panel[d], n, "f1", signs.get(n, 1)))
            if m and m["ic"] is not None:
                h.append(m["ic"])
        if len(h) < MIN_TRAIN:
            out[n] = 0.0
            continue
        mu, s = mean(h), sd(h)
        t = mu / (s / math.sqrt(len(h))) if s else 0
        out[n] = round(max(0.0, mu), 5) if t > 1.0 else 0.0
    return out


def decile_forward(panel, score_by_month, horizon="f12"):
    """Average forward return and its spread by score tenth (1 = top), over every month with scores.
    Used to turn today's score into an estimate of the next 12 months, with its range."""
    buckets = {k: [] for k in range(1, 11)}
    for d, sc in score_by_month.items():
        rows = [(s, panel[d][t].get(horizon)) for t, s in sc.items() if panel[d].get(t, {}).get(horizon) is not None]
        if len(rows) < MIN_NAMES:
            continue
        rows.sort(key=lambda r: r[0], reverse=True)
        n = len(rows)
        for i, (_, f) in enumerate(rows):
            buckets[min(10, int(10 * i / n) + 1)].append(f)
    out = {}
    for k, xs in buckets.items():
        if len(xs) < 50:
            continue
        xs.sort()
        out[k] = {"avg": round(mean(xs), 4), "median": round(xs[len(xs) // 2], 4), "p10": round(xs[int(0.1 * len(xs))], 4),
                  "p90": round(xs[int(0.9 * len(xs))], 4), "win": round(sum(1 for x in xs if x > 0) / len(xs), 4),
                  "sd": round(sd(xs), 4), "n": len(xs)}
    return out


def veto_test(panel, flag, bad):
    """Do members flagged bad (bad(value) True) do worse over the next 12 months than the rest?"""
    ex, hits, n_flag = [], 0, 0
    for d in sorted(panel):
        good_f, bad_f = [], []
        for t, r in panel[d].items():
            v, f = r["sig"].get(flag), r.get("f12")
            if v is None or f is None:
                continue
            (bad_f if bad(v) else good_f).append(f)
        if len(bad_f) < 5 or len(good_f) < MIN_NAMES:
            continue
        e = mean(bad_f) - mean(good_f)
        ex.append(e)
        hits += e < 0
        n_flag += len(bad_f)
    if not ex:
        return None
    return {"months": len(ex), "avg_flagged_minus_rest_12m": round(mean(ex), 4), "flagged_did_worse": round(hits / len(ex), 4),
            "avg_flagged_per_month": round(n_flag / len(ex), 1)}
