"""hf_test - honest monthly tests of each picking model, the verdicts, and the composite.

Pure functions. A panel is {month_end: {key: {"sig": {name: value}, "f1": r, ...}}}.

Each month, for one model: rank the names by the model, hold the top fifth ("picks") for a month and compare with all
names held equally. Over the months: hit rate, average excess, growth of $1, yearly return, volatility, worst fall, and
the same for all names, so a model that only lowers the swings is seen as that.

Verdict (the rule is set before the later years are read):
  edge       the picks beat all names in 1996-2010 with a t-stat of at least 1.5, and still beat them from 2011 on
             (average month and growth of $1 both ahead)
  cut risk   no edge, but from 2011 on the picks fell at least 20% less at their worst (or swung at least 15% less)
             while giving up no more than 1.5 points a year
  none       neither
The composite is the average rank of the models judged "edge" on 1996-2010 alone, so its record from 2011 is out of sample.
"""
from __future__ import annotations

import math
import strict_test as S

SPLIT = "2011-01-01"
TOP = 0.2
T_MIN = 1.5
MIN_NAMES = 40


def mean(xs):
    xs = [x for x in xs if x is not None]
    return sum(xs) / len(xs) if xs else None


def sd(xs):
    xs = [x for x in xs if x is not None]
    if len(xs) < 3:
        return None
    m = sum(xs) / len(xs)
    return math.sqrt(sum((x - m) ** 2 for x in xs) / (len(xs) - 1))


def rankdata(xs):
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


def month_rows(month, name, horizon="f1", sign=1):
    out = []
    for t, row in month.items():
        s = row["sig"].get(name)
        f = row.get(horizon)
        if s is None or f is None:
            continue
        out.append((sign * s, f, t))
    return out


def one_month(rows, min_names=MIN_NAMES, top=TOP):
    if len(rows) < min_names:
        return None
    rows = sorted(rows, key=lambda r: r[0], reverse=True)
    k = max(1, int(round(len(rows) * top)))
    picks = [r[1] for r in rows[:k]]
    allr = [r[1] for r in rows]
    pa, aa = mean(picks), mean(allr)
    return {"pick": pa, "all": aa, "ex": pa - aa, "ic": spearman([r[0] for r in rows], [r[1] for r in rows]), "n": len(rows),
            "names": [r[2] for r in rows[:k]]}


CASH = {}        # {signal month end: the Treasury bill return of the month after it}, set once a run


def path_stats(rs, cash=None):
    """growth, swing, worst fall, and the return over bills for the swing (cash: the bill return of each month in rs)"""
    g, peak, mdd = 1.0, 1.0, 0.0
    for r in rs:
        g *= 1 + r
        peak = max(peak, g)
        mdd = min(mdd, g / peak - 1)
    yrs = len(rs) / 12
    s = sd(rs)
    ex = [r - c for r, c in zip(rs, cash)] if cash else rs
    se = sd(ex)
    return {"cagr": g ** (1 / yrs) - 1 if yrs >= 1 else None, "vol": None if s is None else s * math.sqrt(12),
            "mdd": mdd, "sharpe": None if not se else mean(ex) / se * math.sqrt(12)}


def r4(x):
    return None if x is None else round(x, 4)


def summarize(months, curve=False, funded=True):
    rs = [(d, m) for d, m in months if m]
    if len(rs) < 12:
        return None
    ex = [m["ex"] for _, m in rs]
    pk = [m["pick"] for _, m in rs]
    al = [m["all"] for _, m in rs]
    ics = [m["ic"] for _, m in rs if m["ic"] is not None]
    bills = [CASH.get(d, 0.0) for d, _ in rs] if funded and CASH else None
    sp, sa = path_stats(pk, bills), path_stats(al, bills)
    sde = sd(ex)
    out = {"months": len(rs), "from": rs[0][0], "to": rs[-1][0],
           "hit_rate": r4(sum(1 for x in ex if x > 0) / len(ex)),
           "excess_m": round(mean(ex), 5), "t": None if not sde else round(mean(ex) / sde * math.sqrt(len(ex)), 2),
           "cagr": r4(sp["cagr"]), "cagr_all": r4(sa["cagr"]), "vol": r4(sp["vol"]), "vol_all": r4(sa["vol"]),
           "mdd": r4(sp["mdd"]), "mdd_all": r4(sa["mdd"]), "sharpe": None if sp["sharpe"] is None else round(sp["sharpe"], 3),
           "sharpe_all": None if sa["sharpe"] is None else round(sa["sharpe"], 3),
           "ic": r4(mean(ics)), "worst_m": r4(min(pk))}
    if curve:
        g = ga = 1.0
        c = []
        for d, m in rs:
            g *= 1 + m["pick"]
            ga *= 1 + m["all"]
            c.append([d, round(g, 4), round(ga, 4)])
        out["curve"] = c
    return out


def years_table(months):
    """[[year, picks' return, all names' return]] by calendar year (1-month holding compounded)."""
    by = {}
    for d, m in months:
        if not m:
            continue
        y = d[:4]
        a = by.setdefault(y, [1.0, 1.0, 0])
        a[0] *= 1 + m["pick"]
        a[1] *= 1 + m["all"]
        a[2] += 1
    return [[y, round(v[0] - 1, 4), round(v[1] - 1, 4)] for y, v in sorted(by.items()) if v[2] >= 3]


def split(months, curve=True, funded=True):
    return {"all": summarize(months, curve=curve, funded=funded),
            "early": summarize([(d, m) for d, m in months if d < SPLIT], funded=funded),
            "late": summarize([(d, m) for d, m in months if d >= SPLIT], funded=funded),
            "years": years_table(months)}


def verdict(rec):
    """'edge', 'risk' or 'none' from a split record (see the module note)."""
    e, l = rec.get("early"), rec.get("late")
    if not e or not l:
        return "none"
    if (e["t"] or 0) >= T_MIN and e["excess_m"] > 0 and l["excess_m"] > 0 and (l["cagr"] or 0) > (l["cagr_all"] or 0):
        return "edge"
    mdd_cut = l["mdd"] is not None and l["mdd_all"] and l["mdd"] >= 0.8 * l["mdd_all"]
    vol_cut = l["vol"] is not None and l["vol_all"] and l["vol"] <= 0.85 * l["vol_all"]
    give = (l["cagr"] or 0) - (l["cagr_all"] or 0)
    if (mdd_cut or vol_cut) and give >= -0.015:
        return "risk"
    return "none"


def strict_of(months, kind="stocks", survivor="partly"):
    """the fund risk officer's bar (aws/shared/strict_test.py): costs from the names replaced each month, survivors, luck"""
    rows = [(d, m.get("names"), m["pick"], m["all"]) for d, m in months if m]
    return S.strict_record(rows, kind=kind, survivor=survivor)


def test_model(panel, name, sign=1, min_names=MIN_NAMES, top=TOP, funded=True, kind="stocks", survivor="partly"):
    """funded=False: the returns are already over cash (currency-hedged bonds). kind / survivor: the strict test's cost table
    and how the names were chosen (stocks: S&P 500 members of each month, early years missing part of the leavers)."""
    days = sorted(panel)
    months = [(d, one_month(month_rows(panel[d], name, "f1", sign), min_names, top)) for d in days]
    rec = split(months, funded=funded)
    rec["strict"] = strict_of(months, kind, survivor)
    hz = {}
    for h in ("f3", "f12"):
        ex = []
        for d in days:
            m = one_month(month_rows(panel[d], name, h, sign), min_names, top)
            if m:
                ex.append(m["ex"])
        if ex:
            hz[h] = {"hit_rate": r4(sum(1 for x in ex if x > 0) / len(ex)), "excess": round(mean(ex), 5)}
    rec["horizons"] = hz
    rec["verdict"] = verdict(rec)
    return rec


def composite(month, names):
    """Average percentile rank over the named models (half of them needed): {key: score in (0, 1]}."""
    ranks = {}
    for n in names:
        ks = [k for k, row in month.items() if row["sig"].get(n) is not None]
        if not ks:
            continue
        r = rankdata([month[k]["sig"][n] for k in ks])
        ranks[n] = {k: r[i] / len(ks) for i, k in enumerate(ks)}
    out = {}
    need = max(1, (len(names) + 1) // 2)
    for k in month:
        vals = [ranks[n][k] for n in names if n in ranks and k in ranks[n]]
        if len(vals) >= need:
            out[k] = sum(vals) / len(vals)
    return out


def tail_odds(panel, name, frac=TOP, fall=-0.15):
    """The bottom fifth by `name` each month: how often a name fell `fall` or more the next month against all names, and its
    average excess, for 1996-2010 and from 2011 on."""
    out = {}
    for per, lo, hi in (("early", "1996-01-01", "2010-12-31"), ("late", SPLIT, "2099-12-31")):
        ex, bad, base, n_names = [], [], [], 0
        for d in sorted(panel):
            if not (lo <= d <= hi):
                continue
            rows = sorted((r["sig"].get(name), r.get("f1")) for r in panel[d].values()
                          if r["sig"].get(name) is not None and r.get("f1") is not None)
            if len(rows) < MIN_NAMES:
                continue
            k = max(1, int(len(rows) * frac))
            low = [f for _, f in rows[:k]]
            al = [f for _, f in rows]
            ex.append(sum(low) / k - sum(al) / len(al))
            bad.append(sum(1 for f in low if f <= fall) / k)
            base.append(sum(1 for f in al if f <= fall) / len(al))
            n_names += k
        if not ex:
            out[per] = None
            continue
        m, s_ = mean(ex), sd(ex)
        out[per] = {"months": len(ex), "fall_share": round(mean(bad), 4), "fall_share_all": round(mean(base), 4),
                    "excess_m": round(m, 5), "t": round(m / s_ * math.sqrt(len(ex)), 2) if s_ else None}
    e, l = out.get("early"), out.get("late")
    out["verdict"] = "risk" if e and l and e["fall_share"] >= 1.3 * e["fall_share_all"] and l["fall_share"] >= 1.3 * l["fall_share_all"] else "none"
    out["fall"] = fall
    return out
