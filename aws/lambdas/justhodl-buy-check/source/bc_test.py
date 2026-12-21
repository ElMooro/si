"""bc_test - the record of every buy-checklist rule since 1996, judged the same way for each.

Market rules: read every Friday from January 1996 with only what was published by then (bc_macro). After each Friday: the S&P 500's
next 13 and 26 weeks and its worst fall inside the next 13 weeks. Early years 1996-2010 (where the few set numbers were chosen) and
late years 2011 on (never used to choose anything) are kept apart. A rule shows an edge when the S&P 500 did better after it passed
than after it failed in both periods; it cuts risk when the worst fall after a pass was smaller in both periods; otherwise it shows
no edge. The gate (every readable rule passing) is also run as a switch: in the S&P 500 while open, in 3-month bills while closed.

Asset rules: the bar rules (own trend, base, 50% under the high, technicals, 3-month support) read at each month end for every stock
in the test universe, with the next 3 months against the universe's average that month. Sector-fund and ETF-flow rules have no
history to test (the flows are kept only from 2024) and are left out of that test, and the universe is today's companies, so the
test leans on survivors; both are said on the page.
"""
from __future__ import annotations

import math
from datetime import date

import bc_macro as MAC
import bc_rules as R
import bc_tech as T

SPLIT = date(2010, 12, 31).toordinal()


def stats(xs):
    xs = [x for x in xs if x is not None and T.fin(x)]
    if not xs:
        return None
    n = len(xs)
    mu = sum(xs) / n
    return {"n": n, "avg": mu, "up": sum(1 for x in xs if x > 0) / n}


def fwd(closes, i, k):
    return closes[i + k] / closes[i] - 1 if i + k < len(closes) and closes[i] else None


def worst(closes, i, k):
    if i + 1 >= len(closes):
        return None
    w = min(closes[i + 1:i + k + 1])
    return w / closes[i] - 1


def judge(rows):
    """rows: [(ordinal day, ok, f13, f26, dd13)] -> by period {pass, fail, all}, verdict."""
    out = {}
    for per, cond in (("early", lambda d: d <= SPLIT), ("late", lambda d: d > SPLIT)):
        sel = [x for x in rows if cond(x[0])]
        blk = {}
        for tag, pick in (("pass", lambda x: x[1] is True), ("fail", lambda x: x[1] is False), ("all", lambda x: x[1] is not None)):
            s = [x for x in sel if pick(x)]
            st13, st26, sdd = stats([x[2] for x in s]), stats([x[3] for x in s]), stats([x[4] for x in s])
            blk[tag] = {"weeks": len(s), "r13": st13["avg"] if st13 else None, "up13": st13["up"] if st13 else None,
                        "r26": st26["avg"] if st26 else None, "dd13": sdd["avg"] if sdd else None}
        out[per] = blk

    def better(per, key, sign=1):
        p, f = out[per]["pass"].get(key), out[per]["fail"].get(key)
        if p is None or f is None or out[per]["pass"]["weeks"] < 26 or out[per]["fail"]["weeks"] < 26:
            return None
        return sign * (p - f) > 0
    e = [better("early", "r13"), better("late", "r13")]
    k = [better("early", "dd13"), better("late", "dd13")]
    if None in e and None in k:
        v = "untested"
    elif e == [True, True]:
        v = "edge"
    elif k == [True, True]:
        v = "cuts risk"
    elif e[1] is True or k[1] is True:
        v = "late years only"
    else:
        v = "no edge"
    out["verdict"] = v
    return out


def switch(days, closes, opened, bills):
    """weekly: in the S&P 500 while the gate is open (decided on the Friday), in bills otherwise; late years and whole span."""
    res = {}
    for per, cond in (("early", lambda d: d <= SPLIT), ("late", lambda d: d > SPLIT), ("all", lambda d: True)):
        eq_s, eq_h, pk_s, pk_h, dd_s, dd_h, rs, rh, n = 1.0, 1.0, 1.0, 1.0, 0.0, 0.0, [], [], 0
        for i in range(len(days) - 1):
            if not cond(days[i]) or closes[i] is None or closes[i + 1] is None:
                continue
            m = closes[i + 1] / closes[i] - 1
            b = (bills[i] or 0) / 100.0 / 52.0
            s = m if opened[i] else b
            eq_s *= 1 + s
            eq_h *= 1 + m
            pk_s, pk_h = max(pk_s, eq_s), max(pk_h, eq_h)
            dd_s, dd_h = min(dd_s, eq_s / pk_s - 1), min(dd_h, eq_h / pk_h - 1)
            rs.append(s - b)
            rh.append(m - b)
            n += 1
        if n < 52:
            res[per] = None
            continue
        yrs = n / 52.0

        def sharpe(x):
            mu = sum(x) / len(x)
            sd = math.sqrt(sum((v - mu) ** 2 for v in x) / max(1, len(x) - 1))
            return mu / sd * math.sqrt(52) if sd else None
        res[per] = {"years": round(yrs, 1), "gate_cagr": eq_s ** (1 / yrs) - 1, "hold_cagr": eq_h ** (1 / yrs) - 1, "gate_worst": dd_s, "hold_worst": dd_h,
                    "gate_sharpe": sharpe(rs), "hold_sharpe": sharpe(rh), "time_in": sum(1 for i in range(n) if opened[i]) / n}
    return res


def macro_history(M, days, spx_closes, bills):
    """per-rule states every Friday and the record of each rule and the gate."""
    states = {rid: [] for rid in MAC.ORDER}
    gate = []
    for d in days:
        rules = M.all(d.toordinal())
        for rid in MAC.ORDER:
            v = rules[rid]["ok"]
            states[rid].append(None if v is None else (1 if v else 0))
        g = MAC.gate(rules)
        gate.append(1 if g["open"] else 0)
    ords = [d.toordinal() for d in days]
    rec = {}
    for rid in MAC.ORDER + ["gate"]:
        arr = gate if rid == "gate" else states[rid]
        rows = []
        for i, d in enumerate(ords):
            if spx_closes[i] is None:
                continue
            v = arr[i]
            rows.append((d, None if v is None else bool(v), fwd(spx_closes, i, 13), fwd(spx_closes, i, 26), worst(spx_closes, i, 13)))
        rec[rid] = judge(rows)
        first = next((days[i].isoformat() for i, v in enumerate(arr) if v is not None), None)
        rec[rid]["from"] = first
        rec[rid]["pass_share"] = (sum(1 for v in arr if v == 1) / max(1, sum(1 for v in arr if v is not None)))
    rec["gate"]["switch"] = switch(ords, spx_closes, [bool(x) for x in gate], bills)
    return states, gate, rec


def asset_history(universe, month_ends, gate_on, deadline=None, spx=None, themes=None):
    """universe: {sym: daily bars (full)}; month_ends: [ordinal]; gate_on(ordinal) -> bool. Returns the record of the bar rules.
    deadline (epoch seconds): stop reading more symbols after it (the record says how many were read)."""
    import time
    rows = []   # (ordinal, sym, {rule: ok}, fwd3m)
    done = 0
    for sym, bars in universe.items():
        if deadline and time.time() > deadline:
            break
        done += 1
        days = [b["time"] // 86400 + 719163 for b in bars]
        run_hi, hi_at = -math.inf, []
        for b in bars:
            run_hi = max(run_hi, b["high"])
            hi_at.append(run_hi)
        import bisect
        for me in month_ends:
            i = bisect.bisect_right(days, me) - 1
            if i < 300 or i + 63 >= len(bars):
                continue
            d = bars[max(0, i - 819):i + 1]
            tm = (themes or {}).get(sym)
            th_h = tm["heat"].get(date.fromordinal(me).strftime("%Y-%m")) if tm else None
            rules = R.asset_rules(d, {"ath": {"high": hi_at[i], "since": "the first bar"}, "spx": spx or [],
                                      "theme": {"theme_heat": th_h, "theme_name": tm["name"]} if th_h is not None else None})
            ok = {x["id"]: x["ok"] for x in rules}
            rows.append((me, sym, ok, bars[i + 63]["close"] / bars[i]["close"] - 1))
    by_month = {}
    for me, _s, _ok, f in rows:
        by_month.setdefault(me, []).append(f)
    avg = {m: sum(v) / len(v) for m, v in by_month.items() if v}
    rec = {}
    tests = {"own": ["own"], "base": ["base"], "resil": ["resil"], "ath": ["ath"], "tech": ["tech"], "sr3m": ["sr3m"], "theme": ["theme"],
             "bars_all": ["own", "base", "ath", "tech"], "bars_all_gate": ["own", "base", "ath", "tech", "@gate"]}
    for name, need in tests.items():
        out = {}
        for per, cond in (("early", lambda d: d <= SPLIT), ("late", lambda d: d > SPLIT)):
            ex = []
            for me, sym, ok, f in rows:
                if not cond(me) or me not in avg:
                    continue
                if all((gate_on(me) if k == "@gate" else ok.get(k) is True) for k in need):
                    ex.append(f - avg[me])
            st = stats(ex)
            out[per] = {"picks": len(ex), "excess_3m": st["avg"] if st else None, "beat": st["up"] if st else None}
        e = [out[p]["excess_3m"] for p in ("early", "late")]
        n = [out[p]["picks"] for p in ("early", "late")]
        out["verdict"] = "too few picks" if min(n) < 20 else "edge" if all(x is not None and x > 0 for x in e) else \
            "late years only" if e[1] is not None and e[1] > 0 else "no edge"
        rec[name] = out
    rec["universe"] = done
    rec["readings"] = len(rows)
    rec["first"] = date.fromordinal(min(r[0] for r in rows)).isoformat() if rows else None
    rec["last"] = date.fromordinal(max(r[0] for r in rows)).isoformat() if rows else None
    rec["step"] = "quarter end"
    return rec
