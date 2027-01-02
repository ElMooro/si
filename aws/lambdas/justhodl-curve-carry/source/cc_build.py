"""Pure building blocks of Treasury carry and roll-down, the way rates desks rank maturities: if the yield curve stays where it is, a
zero-coupon Treasury of n years held for three months earns its yield and also rolls down the curve to the lower yield of an (n - 0.25)
year bond; less three months' funding at the three-month yield, that is its carry and roll-down. Its breakeven is how far yields can rise
in three months before that is lost. Built on the Federal Reserve Board's fitted zero-coupon curve (Gurkaynak, Sack and Wright, 2007;
Nelson-Siegel-Svensson parameters each day since 1961). Tested: did maturities and months with more carry and roll-down earn more over the
next three months? No network here."""
from __future__ import annotations

import math
import statistics

TENORS = [1, 2, 3, 5, 7, 10, 20, 30]
H = 0.25          # three months
LONG_FROM = "1985-11"   # the Fed fits maturities over 10 years only from late 1985


def zero(p, n):
    """continuously compounded zero-coupon yield (% a year) at maturity n years from the NSS parameters [b0, b1, b2, b3, t1, t2]"""
    b0, b1, b2, b3, t1, t2 = p
    if b0 is None or b1 is None or b2 is None or not t1:
        return None
    x = n / t1
    e = math.exp(-x)
    y = b0 + b1 * (1 - e) / x + b2 * ((1 - e) / x - e)
    if b3 is not None and t2:
        x2 = n / t2
        e2 = math.exp(-x2)
        y += b3 * ((1 - e2) / x2 - e2)
    return y


def carry_roll(p, n):
    """[yield, carry and roll-down % a year over funding, breakeven rise in basis points over three months]"""
    yn, yr, yh = zero(p, n), zero(p, n - H), zero(p, H)
    if None in (yn, yr, yh):
        return None
    cr = (n * yn - (n - H) * yr - H * yh) / H
    be = 100 * cr * H / (n - H)
    return [round(yn, 3), round(cr, 3), round(be, 1)]


def month_ends(days):
    """[[YYYY-MM-DD, params], ...] in order -> {YYYY-MM: params of the month's last day}"""
    out = {}
    for d, p in days:
        out[d[:7]] = p
    return out


def madd(m, k):
    y, mo = int(m[:4]), int(m[5:7]) + k
    while mo > 12:
        y, mo = y + 1, mo - 12
    while mo < 1:
        y, mo = y - 1, mo + 12
    return "%04d-%02d" % (y, mo)


def realised(p0, p1, n):
    """excess return % a year actually earned over three months: bought at n years on p0, sold at n - 0.25 years on p1, funded at the
    three-month yield of p0"""
    yn, yr, yh = zero(p0, n), zero(p1, n - H), zero(p0, H)
    if None in (yn, yr, yh):
        return None
    return (n * yn - (n - H) * yr - H * yh) / H


def ok_tenor(m, n):
    return n <= 10 or m >= LONG_FROM


def test(me, split="2011"):
    """(1) each maturity's carry and roll-down in the top fifth of its own past (from 10 years of history) against the rest: the average
    excess return over the next three months, % a year; (2) each month, the maturity (2 to 10 years) with the most carry and roll-down per
    year of duration against an equal mix, return per year of duration in basis points over three months."""
    ms = sorted(me)
    ts = {n: {"early": {"hi": [], "rest": []}, "late": {"hi": [], "rest": []}} for n in TENORS if n >= 2}
    past = {n: [] for n in TENORS}
    xs = {"early": [], "late": []}
    for m in ms:
        nxt = madd(m, 3)
        if nxt not in me:
            continue
        era = "early" if m[:4] < split else "late"
        p0, p1 = me[m], me[nxt]
        row = []
        for n in TENORS:
            if n < 2 or not ok_tenor(m, n):
                continue
            c = carry_roll(p0, n)
            r = realised(p0, p1, n)
            if c is None or r is None:
                continue
            h = past[n]
            if len(h) >= 120:
                cut = sorted(h)[int(0.8 * len(h))]
                ts[n][era]["hi" if c[1] >= cut else "rest"].append(r)
            h.append(c[1])
            if n <= 10:
                row.append((c[1] / (n - H), 100 * r * H / (n - H)))
        if len(row) >= 4 and m >= "1972":
            best = max(row, key=lambda x: x[0])
            xs[era].append((best[1], statistics.fmean(x[1] for x in row)))
    out = {"maturity": {}, "pick": {}}
    for n, v in ts.items():
        e = {}
        for era in ("early", "late"):
            hi, rest = v[era]["hi"], v[era]["rest"]
            if len(hi) >= 12 and len(rest) >= 12:
                e[era] = {"months_hi": len(hi), "hi": round(statistics.fmean(hi), 2), "rest": round(statistics.fmean(rest), 2)}
        if "early" in e and "late" in e:
            if min(e["early"]["months_hi"], e["late"]["months_hi"]) < 24:
                e["verdict"] = "too few high months to judge"
            else:
                e["verdict"] = "held up in both periods" if all(e[k]["hi"] > e[k]["rest"] for k in ("early", "late")) else "no edge"
        elif "early" in e:
            e["verdict"] = "too few high months since 2011 to judge"
        out["maturity"][str(n)] = e
    for era, v in xs.items():
        if len(v) >= 24:
            out["pick"][era] = {"months": len(v), "best": round(statistics.fmean(x[0] for x in v), 1), "mix": round(statistics.fmean(x[1] for x in v), 1),
                                "won": round(100 * sum(1 for x in v if x[0] > x[1]) / len(v))}
    if "early" in out["pick"] and "late" in out["pick"]:
        out["pick"]["verdict"] = "held up in both periods" if all(out["pick"][k]["best"] > out["pick"][k]["mix"] for k in ("early", "late")) else "no edge"
    held = [n for n, e in out["maturity"].items() if e.get("verdict") == "held up in both periods"]
    out["rule"] = {"horizon_months": 3, "top": "fifth of its own past, from 10 years of history", "split": split, "since": ms[0] if ms else None}
    out["held"] = held
    return out


def build(days, today):
    """days: [[YYYY-MM-DD, [b0, b1, b2, b3, t1, t2]], ...] in order"""
    days = [d for d in days if d[1] and d[1][0] is not None]
    if not days:
        return None
    last_day, lp = days[-1]
    now = []
    for n in TENORS:
        c = carry_roll(lp, n)
        if c:
            now.append({"n": n, "yield": c[0], "carry_roll": c[1], "breakeven_bp": c[2], "per_duration": round(c[1] / (n - H), 3)})
    me = month_ends(days)
    hist = []
    for m in sorted(me):
        if m < "1972":
            continue
        row = [m]
        for n in (2, 10, 30):
            c = carry_roll(me[m], n) if ok_tenor(m, n) else None
            row.append(c[1] if c else None)
        y2, y10 = zero(me[m], 2), zero(me[m], 10)
        row.append(round(y10 - y2, 3) if None not in (y2, y10) else None)
        hist.append(row)
    a_year = next((p for d, p in reversed(days) if d <= "%04d%s" % (int(last_day[:4]) - 1, last_day[4:])), None)
    then = {}
    if a_year:
        for n in TENORS:
            c = carry_roll(a_year, n)
            if c:
                then[str(n)] = c[1]
    t = test(me)
    return {"generated_at": today, "day": last_day, "now": now, "year_ago": then, "hist_cols": ["month", "cr2", "cr10", "cr30", "s2s10"],
            "hist": hist, "test": t, "read": read_line(now, t, then)}


def read_line(now, t, then):
    if not now:
        return ""
    by = {x["n"]: x for x in now}
    best = max((x for x in now if 2 <= x["n"] <= 10), key=lambda x: x["per_duration"], default=None)
    s = ""
    if 10 in by:
        s += "The 10-year Treasury yields %.2f%% and, if the curve holds still, earns %+.2f%% a year more than three-month money from carry and roll-down; yields can rise %.0f basis points in three months before that is lost. " % (by[10]["yield"], by[10]["carry_roll"], by[10]["breakeven_bp"])
    if best:
        s += "Per year of duration the %d-year pays most. " % best["n"]
    ten = ((t or {}).get("maturity") or {}).get("10") or {}
    if ten.get("verdict") == "held up in both periods":
        s += "Months when the 10-year's carry and roll-down was high against its own past were followed by better three months in both periods. "
    elif ten.get("verdict"):
        s += "A high 10-year carry and roll-down: %s. " % ten["verdict"]
    p = (t or {}).get("pick") or {}
    s += "Picking the maturity with the most carry and roll-down " + ("beat an equal mix in both periods." if p.get("verdict") == "held up in both periods" else "did not reliably beat an equal mix.")
    return s
