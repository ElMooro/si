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


def gap_t(a, b, overlap):
    """t of the difference between two averages of overlapping returns, None under 3 independent readings a side"""
    a, b = [x for x in a if x is not None], [x for x in b if x is not None]
    na, nb = len(a) / overlap, len(b) / overlap
    if min(na, nb) < 3:
        return None
    ma, mb = sum(a) / len(a), sum(b) / len(b)
    va, vb = sum((x - ma) ** 2 for x in a) / (len(a) - 1), sum((x - mb) ** 2 for x in b) / (len(b) - 1)
    return round((ma - mb) / (va / na + vb / nb) ** 0.5, 2) if va + vb > 0 else None


def month_t(pairs):
    """t of an average lead from (month, lead) pairs: one reading a month, and three months of a 3-month lead count as one"""
    by = {}
    for m, x in pairs:
        by.setdefault(m, []).append(x)
    v = [sum(x) / len(x) for x in by.values()]
    if len(v) < 9:
        return None
    m = sum(v) / len(v)
    var = sum((x - m) ** 2 for x in v) / (len(v) - 1)
    return round(m / (var / (len(v) / 3.0)) ** 0.5, 2) if var > 0 else None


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
        # how sure the gap between passing and failing weeks is: 13-week returns taken every week overlap, so 13 weeks count as one
        out[per] = dict(blk, t13=gap_t([x[2] for x in sel if x[1] is True], [x[2] for x in sel if x[1] is False], 13))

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
        eq_s, eq_h, pk_s, pk_h, dd_s, dd_h, rs, rh, n, inside = 1.0, 1.0, 1.0, 1.0, 0.0, 0.0, [], [], 0, 0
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
            inside += bool(opened[i])
        if n < 52:
            res[per] = None
            continue
        yrs = n / 52.0

        def sharpe(x):
            mu = sum(x) / len(x)
            sd = math.sqrt(sum((v - mu) ** 2 for v in x) / max(1, len(x) - 1))
            return mu / sd * math.sqrt(52) if sd else None
        res[per] = {"years": round(yrs, 1), "gate_cagr": eq_s ** (1 / yrs) - 1, "hold_cagr": eq_h ** (1 / yrs) - 1, "gate_worst": dd_s, "hold_worst": dd_h,
                    "gate_sharpe": sharpe(rs), "hold_sharpe": sharpe(rh), "time_in": inside / n}
    return res


LEAN_TH = (40, 50, 60, 70)


def lean_weights(states, ords, spx_closes):
    """the softer market score (Khalid, 2026-12-21 "Add the score"): each market rule weighted by how much better the S&P 500's
    next 13 weeks were after it passed than after it failed, in 1996-2010 only (0 when not better or fewer than 26 weeks
    either way), so 2011 on judges a score nobody tuned on it."""
    w = {}
    for rid, arr in states.items():
        p, f = [], []
        for i, d in enumerate(ords):
            if d > SPLIT or arr[i] is None:
                continue
            r = fwd(spx_closes, i, 13)
            if r is None:
                continue
            (p if arr[i] == 1 else f).append(r)
        if len(p) >= 26 and len(f) >= 26:
            edge = sum(p) / len(p) - sum(f) / len(f)
            w[rid] = edge if edge > 0 else 0.0
        else:
            w[rid] = 0.0
    tot = sum(w.values())
    return {k: (v / tot if tot else 0.0) for k, v in w.items()}


def lean_score(weights, oks):
    """0-100: the weighted share of the scored rules that pass, over the rules readable that day; None when under half of
    the weight can be read. oks: {rule: True/False/None or 1/0/None}."""
    num = den = 0.0
    for k, wt in weights.items():
        v = oks.get(k)
        if wt <= 0 or v is None:
            continue
        den += wt
        num += wt * (1.0 if v else 0.0)
    if den < 0.5 * sum(x for x in weights.values() if x > 0):
        return None
    return 100.0 * num / den


def lean_history(states, ords, spx_closes, bills):
    """weights and the lean line set on 1996-2010, the weekly score since 1996, and its record judged like every rule."""
    W = lean_weights(states, ords, spx_closes)
    rids = list(states)
    score = [lean_score(W, {k: states[k][i] for k in rids}) for i in range(len(ords))]
    best, th = None, LEAN_TH[1]
    for t in LEAN_TH:
        a = [fwd(spx_closes, i, 13) for i, d in enumerate(ords) if d <= SPLIT and score[i] is not None and score[i] >= t]
        b = [fwd(spx_closes, i, 13) for i, d in enumerate(ords) if d <= SPLIT and score[i] is not None and score[i] < t]
        a, b = [x for x in a if x is not None], [x for x in b if x is not None]
        if len(a) < 52 or len(b) < 52:
            continue
        gap = sum(a) / len(a) - sum(b) / len(b)
        if best is None or gap > best:
            best, th = gap, t
    rows = [(d, None if score[i] is None else score[i] >= th, fwd(spx_closes, i, 13), fwd(spx_closes, i, 26), worst(spx_closes, i, 13))
            for i, d in enumerate(ords) if spx_closes[i] is not None]
    rec = judge(rows)
    rec["switch"] = switch(ords, spx_closes, [bool(s_ is not None and s_ >= th) for s_ in score], bills)
    rec["weights"] = {k: round(v, 4) for k, v in W.items() if v > 0}
    rec["threshold"] = th
    rec["pass_share"] = sum(1 for x in score if x is not None and x >= th) / max(1, sum(1 for x in score if x is not None))
    return rec, [None if x is None else round(x, 1) for x in score]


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


def asset_history(universe, month_ends, gate_on, deadline=None, spx=None, themes=None, lean_on=None):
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
            ex, by = [], []
            for me, sym, ok, f in rows:
                if not cond(me) or me not in avg:
                    continue
                if all((gate_on(me) if k == "@gate" else ok.get(k) is True) for k in need):
                    ex.append(f - avg[me])
                    by.append((me, f - avg[me]))
            st = stats(ex)
            out[per] = {"picks": len(ex), "excess_3m": st["avg"] if st else None, "beat": st["up"] if st else None, "t": month_t(by)}
        e = [out[p]["excess_3m"] for p in ("early", "late")]
        n = [out[p]["picks"] for p in ("early", "late")]
        out["verdict"] = "too few picks" if min(n) < 20 else "edge" if all(x is not None and x > 0 for x in e) else \
            "late years only" if e[1] is not None and e[1] > 0 else "no edge"
        rec[name] = out
    # the softer asset read: the asset rules whose picks beat the test stocks in 1996-2010 (20 picks or more), set on those years only;
    # an asset leans good when at least half of those it can be read on pass; judged on 2011 on, alone and with the market lean
    lean_rules = []
    for k in ("own", "base", "resil", "ath", "tech", "sr3m", "theme"):
        x = rec.get(k) or {}
        e = (x.get("early") or {})
        if (e.get("picks") or 0) >= 20 and (e.get("excess_3m") or 0) > 0:
            lean_rules.append(k)
    for name, with_mkt in (("lean", False), ("lean_market", True)):
        out = {}
        for per, cond in (("early", lambda d: d <= SPLIT), ("late", lambda d: d > SPLIT)):
            ex, by = [], []
            for me, sym, ok, f in rows:
                if not cond(me) or me not in avg or not lean_rules:
                    continue
                rd = [ok.get(k) for k in lean_rules if ok.get(k) is not None]
                if not rd or sum(1 for v in rd if v) * 2 < len(rd):
                    continue
                if with_mkt and not (lean_on or (lambda _o: False))(me):
                    continue
                ex.append(f - avg[me])
                by.append((me, f - avg[me]))
            st = stats(ex)
            out[per] = {"picks": len(ex), "excess_3m": st["avg"] if st else None, "beat": st["up"] if st else None, "t": month_t(by)}
        e = [out[p]["excess_3m"] for p in ("early", "late")]
        n = [out[p]["picks"] for p in ("early", "late")]
        out["verdict"] = "too few picks" if min(n) < 20 else "edge" if all(x is not None and x > 0 for x in e) else \
            "late years only" if e[1] is not None and e[1] > 0 else "no edge"
        rec[name] = out
    rec["lean_rules"] = lean_rules
    rec["universe"] = done
    rec["readings"] = len(rows)
    rec["first"] = date.fromordinal(min(r[0] for r in rows)).isoformat() if rows else None
    rec["last"] = date.fromordinal(max(r[0] for r in rows)).isoformat() if rows else None
    rec["step"] = "quarter end"
    return rec
