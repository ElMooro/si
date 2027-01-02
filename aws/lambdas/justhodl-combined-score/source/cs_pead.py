"""justhodl-combined-score: earnings surprise drift (post-earnings announcement drift, Ball and Brown 1968; Bernard and
Thomas 1989). Pure Python, no I/O.

Surprise = reported EPS minus the analysts' estimate (FMP's earnings history, back to 1993), divided by the spread of the
company's own last 8 surprises (standardised unexpected earnings, SUE); at least 4 earlier reports needed. Each month end the
companies that reported that month are ranked by SUE into fifths; each fifth is held for the next 3 months (cohorts
overlap, equal weight) and compared with all reporting companies held the same way. Nothing is fitted: the rule is the
published one, so 1996-2010 and 2011 onward are both out of sample. Prices: the asset picker's monthly dividend-adjusted
closes, which keep companies that later left the S&P 500 (FMP's list of past members sets who is in), so survivorship is
smaller than on the other stock tests, though companies FMP no longer prices drop out."""
from __future__ import annotations

import cs_core as C

HOLD = 3
MIN_PRIOR = 4
LOOKBACK = 8


def sue_events(earn, today=None):
    """earn: {T: [[date, actual, estimate], ...]} -> [(T, date, month, sue, pct surprise)] sorted by date."""
    out = []
    for t, rows in earn.items():
        hist = []
        for row in sorted((r for r in rows if isinstance(r, list) and len(r) >= 3), key=lambda r: r[0]):
            d, a, e = row[0], row[1], row[2]
            if today and d > today:
                continue
            if not (C.finite(a) and C.finite(e)):
                continue
            s = a - e
            prior = hist[-LOOKBACK:]
            if len(prior) >= MIN_PRIOR:
                sd = C.stdev(prior)
                if sd and sd > 1e-6:
                    pct = s / abs(e) if abs(e) > 0.01 else None
                    out.append((t, d[:10], d[:7], max(-10.0, min(10.0, s / sd)), pct))
            hist.append(s)
    out.sort(key=lambda x: x[1])
    return out


def drift_test(events, rets, rf, last_full):
    """calendar-time fifths. rets: {T: {month: return}}. Returns monthly series for each fifth and all reporters."""
    by_m = {}
    for t, d, m, sue, _p in events:
        if t in rets:
            by_m.setdefault(m, []).append((sue, t))
    cohorts = {}
    for m, ev in by_m.items():
        if len(ev) < 25:
            continue
        ev.sort()
        n = len(ev)
        cohorts[m] = {q: [t for _, t in ev[int(q * n / 5):int((q + 1) * n / 5)]] for q in range(5)}
        cohorts[m]["all"] = [t for _, t in ev]
    months = C.month_range("1994-01", last_full)
    series = {q: {} for q in list(range(5)) + ["all"]}
    for i, k in enumerate(months):
        if i < 1:
            continue
        form = [months[j] for j in range(max(0, i - HOLD), i) if months[j] in cohorts]
        if not form:
            continue
        for q in series:
            legs = []
            for fm in form:
                rs = [rets[t][k] for t in cohorts[fm][q] if C.finite(rets[t].get(k))]
                if rs:
                    legs.append(C.mean(rs))
            if legs:
                series[q][k] = C.mean(legs)
    return series, sorted(cohorts)


def record(series, rf, last_full):
    out = {}
    for name, lo, hi in (("train", "1996-01", "2010-12"), ("test", "2011-01", last_full)):
        def perf(q):
            rows = [(series[q][k], rf.get(k) or 0.0) for k in sorted(series[q]) if lo <= k <= hi]
            return C.excess_perf(rows, None)
        spread = [series[4][k] - series[0][k] for k in series[4] if k in series[0] and lo <= k <= hi]
        vs_all = [series[4][k] - series["all"][k] for k in series[4] if k in series["all"] and lo <= k <= hi]
        out[name] = {"top": perf(4), "bottom": perf(0), "all": perf("all"),
                     "fifths_yearly": [round(C.mean([series[q][k] for k in series[q] if lo <= k <= hi]) * 12, 4)
                                       if series[q] else None for q in range(5)],
                     "top_minus_bottom_yearly": round(C.mean(spread) * 12, 4) if spread else None,
                     "top_minus_bottom_t": round(C.tstat(spread), 2) if C.tstat(spread) else None,
                     "top_minus_all_yearly": round(C.mean(vs_all) * 12, 4) if vs_all else None,
                     "top_minus_all_t": round(C.tstat(vs_all), 2) if C.tstat(vs_all) else None,
                     "months": len(spread)}
    te, tr = out["test"], out["train"]
    ok = lambda r: C.finite(r.get("top_minus_all_t")) and r["top_minus_all_t"] >= 2.0  # noqa: E731
    out["verdict"] = "edge" if (ok(te) and ok(tr)) else ("faded" if ok(tr) else "none")
    lv, curve = {q: 1.0 for q in (4, "all")}, []
    for k in sorted(set(series[4]) & set(series["all"])):
        if k < "1996-01" or k > last_full:
            continue
        for q in lv:
            lv[q] *= 1 + series[q][k]
        curve.append([k, round(lv[4], 4), round(lv["all"], 4)])
    out["curve"] = curve
    yrs = {}
    for k in series[4]:
        if "1996-01" <= k <= last_full and k in series["all"]:
            yrs.setdefault(k[:4], [[], []])
            yrs[k[:4]][0].append(series[4][k])
            yrs[k[:4]][1].append(series["all"][k])
    out["years"] = []
    for y, (a, b) in sorted(yrs.items()):
        ga, gb = 1.0, 1.0
        for x in a:
            ga *= 1 + x
        for x in b:
            gb *= 1 + x
        out["years"].append([y, round(ga - 1, 4), round(gb - 1, 4)])
    return out


def recent(events, today, members, names, days=63):
    """reports in the last ~3 months (the drift window still open), strongest surprises first; members only."""
    import datetime as _dt
    cut = (_dt.date.fromisoformat(today) - _dt.timedelta(days=int(days * 1.45))).isoformat()
    rows = [e for e in events if e[1] >= cut and e[0] in members]
    latest = {}
    for e in rows:
        latest[e[0]] = e
    # fifth cut-offs from the last 12 months of all reports
    cut12 = (_dt.date.fromisoformat(today) - _dt.timedelta(days=365)).isoformat()
    ref = sorted(e[3] for e in events if e[1] >= cut12)
    out = []
    for t, d, _m, sue, pct in latest.values():
        p = C.percentile_of(ref, sue) if ref else None
        out.append({"t": t, "n": names.get(t), "date": d, "sue": round(sue, 2),
                    "surprise_pct": round(pct, 4) if C.finite(pct) else None, "pct": p,
                    "fifth": (5 if p is not None and p > 80 else (1 if p is not None and p <= 20 else None))})
    out.sort(key=lambda r: -r["sue"])
    return out


def sue_by_month(events):
    """{T: {month: latest SUE reported within the last 3 months}} for the stock blend."""
    by = {}
    for t, d, m, sue, _p in events:
        by.setdefault(t, []).append((m, sue))
    out = {}
    for t, ev in by.items():
        d = {}
        for m, s in ev:
            k = m
            for _ in range(HOLD):
                d[k] = s
                k = C.next_month(k)
        out[t] = d
    return out
