"""fd_test -- what markets did around past quarter-ends, month-ends and expiries, and which of it is more than luck.

The one that matters is the month's gap. A fund that keeps, say, 60% stocks and 40% bonds has to sell stocks after they beat
bonds and buy after they lag. Harvey, Mazzoleni and Melone (NBER 33554, 2025) found the trades of such funds move prices in
the last five sessions of a month. Here the gap is read five sessions before the month ends, so it uses only prices known at
the time, and is compared with what stocks did against Treasuries in those last five sessions."""
import fd_core as C
import flow_calendar as D
from datetime import date

CUT = 5


def iso(d):
    return d.isoformat()


def ends(days, y0=1985):
    """[(month-end, index)] for every month whose last session is in the record"""
    pos = {d: i for i, d in enumerate(days)}
    out, last = [], date.fromisoformat(days[-1])
    for y in range(max(y0, int(days[0][:4])), last.year + 1):
        for m in range(1, 13):
            d = D.month_end(y, m)
            if d <= last and iso(d) in pos:
                out.append((d, pos[iso(d)]))
    return out


def month_rows(S, B, cut=CUT):
    """one row a month: the gap read `cut` sessions before the end, then the last `cut` sessions and the five after"""
    me, out = ends(S.days), []
    for k in range(1, len(me)):
        (d0, i0), (d1, i1) = me[k - 1], me[k]
        if (d1.year * 12 + d1.month) - (d0.year * 12 + d0.month) != 1:
            continue
        j = i1 - cut
        gap = C.spread(S.ret(i0, j), B.ret(i0, j))
        x = C.spread(S.ret(j, i1), B.ret(j, i1))
        if gap is None or x is None:
            continue
        q0 = me[k - 3][1] if k >= 3 else None
        out.append({"d": iso(d1), "gap": gap, "x": x, "s": S.ret(j, i1), "b": B.ret(j, i1),
                    "after": C.spread(S.ret(i1, i1 + 5), B.ret(i1, i1 + 5)), "s_after": S.ret(i1, i1 + 5),
                    "qgap": C.spread(S.ret(q0, j), B.ret(q0, j)) if q0 is not None else None,
                    "q": d1.month % 3 == 0, "i0": i0, "j": j, "i1": i1, "s_m": S.ret(i0, i1), "b_m": B.ret(i0, i1), "s_g": S.ret(i0, j), "b_g": B.ret(i0, j)})
    return out


def era(rows, name):
    y0, y1 = next((a, b) for n, a, b in C.ERAS if n == name)
    return [q for q in rows if y0 <= int(q["d"][:4]) <= y1]


def gap_stats(rows, cuts=None):
    """the gap against what followed. cuts: the lower and upper third, always taken from 1996-2010"""
    lo, hi = cuts or (C.quantile([q["gap"] for q in rows], 1 / 3), C.quantile([q["gap"] for q in rows], 2 / 3))
    c, t = C.corr([q["gap"] for q in rows], [q["x"] for q in rows])
    ca, ta = C.corr([q["gap"] for q in rows if q["after"] is not None], [q["after"] for q in rows if q["after"] is not None])

    def part(sel):
        v = [q for q in rows if sel(q["gap"])]
        if not v:
            return None
        return {"n": len(v), "spread": C.r(100 * C.mean([q["x"] for q in v])), "s": C.r(100 * C.mean([q["s"] for q in v])), "b": C.r(100 * C.mean([q["b"] for q in v])),
                "win": C.r(100 * sum(q["x"] > 0 for q in v) / len(v), 0), "s_up": C.r(100 * sum(q["s"] > 0 for q in v) / len(v), 0),
                "s_worst": C.r(100 * min(q["s"] for q in v), 1), "after": C.r(100 * C.mean([q["after"] for q in v if q["after"] is not None]))}
    return {"n": len(rows), "corr": C.r(c), "t": C.r(t, 1), "after_corr": C.r(ca), "after_t": C.r(ta, 1), "cuts": [C.r(100 * lo), C.r(100 * hi)],
            "lagged": part(lambda g: g <= lo), "middle": part(lambda g: lo < g < hi), "led": part(lambda g: g >= hi), "all": part(lambda g: True)}


def quarter_adds(rows):
    """does the gap of the whole quarter say anything once the month's own gap is known?"""
    out = {}
    for n, _, _ in C.ERAS:
        v = [q for q in era(rows, n) if q["q"] and q["qgap"] is not None]
        if len(v) < 20:
            out[n] = None
            continue
        f = C.ols([[1.0, q["gap"], q["qgap"]] for q in v], [q["x"] for q in v])
        c, t = C.corr([q["qgap"] for q in v], [q["x"] for q in v])
        out[n] = {"n": len(v), "t_month": C.r(f[1][1], 1), "t_quarter": C.r(f[1][2], 1), "corr_quarter": C.r(c), "corr_quarter_t": C.r(t, 1)}
    return out


def line_of(rows):
    """expected stocks minus Treasuries over the last five sessions for a gap, fitted on 1996-2010 only; robust to a few huge
    months because both sides are pulled in to the 5th-95th percentile first"""
    v = era(rows, "early")
    g, x = [q["gap"] for q in v], [q["x"] for q in v]
    a, b = (C.quantile(g, .05), C.quantile(g, .95)), (C.quantile(x, .05), C.quantile(x, .95))
    clip = lambda z, k: min(max(z, k[0]), k[1])  # noqa: E731
    f = C.ols([[1.0, clip(z, a)] for z in g], [clip(z, b) for z in x])
    return {"a": f[0][0], "b": f[0][1], "lo": a[0], "hi": a[1], "sd": C.sd([q["x"] for q in rows if q["d"] >= "1996"])}


def expect(fit, gap):
    return fit["a"] + fit["b"] * min(max(gap, fit["lo"]), fit["hi"])


def switch_rows(rows, cuts, cost):
    """a 60/40 mix that goes to all stocks for the last five sessions after stocks lagged, and to 20/80 after they led; every
    switch is paid for twice (in and out). -> [(month, net, plain 60/40, share traded, cost)] for strict_test.period"""
    lo, hi = cuts[0] / 100.0, cuts[1] / 100.0
    out = []
    for q in rows:
        w = 1.0 if q["gap"] <= lo else 0.2 if q["gap"] >= hi else 0.6
        plain = (1 + .6 * q["s_g"] + .4 * q["b_g"]) * (1 + .6 * q["s"] + .4 * q["b"]) - 1
        c = 2 * 2 * abs(w - .6) * cost(q["d"])
        net = (1 + .6 * q["s_g"] + .4 * q["b_g"]) * (1 + w * q["s"] + (1 - w) * q["b"] - c) - 1
        out.append((q["d"][:7], net, plain, 2 * abs(w - .6), c))
    return out


def dates_index(days, which):
    pos = {d: i for i, d in enumerate(days)}
    y0, last = int(days[0][:4]), date.fromisoformat(days[-1])
    v = []
    for y in range(y0, last.year + 1):
        for m in range(1, 13):
            q = m % 3 == 0
            d = {"quarter_end": D.month_end(y, m) if q else None, "year_end": D.month_end(y, m) if m == 12 else None, "month_end": D.month_end(y, m) if not q else None,
                 "opex": D.expiry(y, m), "opex_q": D.expiry(y, m) if q else None, "opex_m": D.expiry(y, m) if not q else None, "opex_jan": D.expiry(y, m) if m == 1 else None}[which]
            if d and d <= last and iso(d) in pos:
                v.append(pos[iso(d)])
    return v


WINDOWS = [  # (dates, from, to, words)
    ("quarter_end", -5, 0, "last 5 sessions of a quarter"), ("quarter_end", -1, 0, "last day of a quarter"), ("quarter_end", 0, 5, "first 5 sessions of the next quarter"),
    ("year_end", -5, 0, "last 5 sessions of a year"), ("year_end", 0, 5, "first 5 sessions of a year"),
    ("month_end", -5, 0, "last 5 sessions of other months"), ("month_end", 0, 5, "first 5 sessions after other month-ends"),
    ("opex", -5, 0, "the week into an expiry"), ("opex_m", -1, 0, "a monthly expiry day"), ("opex_q", -1, 0, "a quarterly expiry day"),
    ("opex_m", 0, 5, "the week after a monthly expiry"), ("opex_q", 0, 5, "the week after a quarterly expiry"), ("opex_jan", 0, 5, "the week after the January expiry")]


def calendar_table(lines):
    """lines: [(id, name, Line)]. Every window for every market, in one table"""
    out = []
    days = lines[0][2].days
    idx = {w: dates_index(days, w) for w in {x[0] for x in WINDOWS}}
    for w, a, b, words in WINDOWS:
        for i, n, ln in lines:
            t = C.event_test(ln, idx[w], a, b)
            out.append({"dates": w, "from": a, "to": b, "words": words, "id": i, "name": n, **t})
    return out


def path(line, idx, before=10, after=10):
    """average cumulative move from `before` sessions ahead of the date to `after` behind, one line per stretch"""
    out = {}
    for n, y0, y1 in C.ERAS:
        rows = [i for i in idx if y0 <= int(line.days[i][:4]) <= y1 and i - before >= 0 and i + after < len(line.days) and line.ret(i - before, i + after) is not None]
        out[n] = [C.r(100 * C.mean([line.ret(i - before, i + k) for i in rows])) for k in range(-before, after + 1)] if len(rows) > 7 else None
    return out


def gamma_expiry(S, gex, idx):
    """expiry weeks since 2011 split by how dealers stood five sessions before: does the week move more or less than any other
    week that began with the same dealer position?"""
    days, G = S.days, dict(gex)
    have = [(i, G[d]) for i, d in enumerate(days) if G.get(d) is not None and i + 5 < len(days)]
    if len(have) < 500:
        return None
    cuts = [C.quantile([g for _, g in have], q) for q in (1 / 3, 2 / 3)]
    ex, out = set(idx), {"from": days[have[0][0]], "rows": []}
    for name, sel in (("least dealer support", lambda g: g <= cuts[0]), ("middle", lambda g: cuts[0] < g < cuts[1]), ("most dealer support", lambda g: g >= cuts[1])):
        allw = [abs(S.ret(i, i + 5)) for i, g in have if sel(g) and S.ret(i, i + 5) is not None]
        exw = [(abs(S.ret(i - 5, i)), S.ret(i, i + 5)) for i in ex if i >= 5 and G.get(days[i - 5]) is not None and sel(G[days[i - 5]])]
        nxt = [b for _, b in exw if b is not None]
        out["rows"].append({"name": name, "n": len(exw), "move_expiry_week": C.r(100 * C.mean([a for a, _ in exw])), "move_any_week": C.r(100 * C.mean(allw)),
                            "after": C.r(100 * C.mean(nxt)) if nxt else None, "after_move": C.r(100 * C.mean([abs(b) for b in nxt])) if nxt else None})
    return out


def collar_history(rows, P, last_open=None):
    """each quarter-end hedge of the JPMorgan fund against the S&P 500: where the price stood five sessions before it ended
    and at the end, and whether the last five sessions were rougher than the twenty before them"""
    out = []
    for c in rows:
        i = P.pos.get(c["expires"])
        if i is None or i < 30:
            continue
        s5, s = P.v[i - 5], P.v[i]
        day = lambda a, b: C.mean([abs(P.ret(k - 1, k)) for k in range(a, b)])  # noqa: E731
        out.append({"expires": c["expires"], "put": c["put"], "low_put": c["low_put"], "call": c["call"], "contracts": c["contracts"], "before": C.r(s5, 0), "end": C.r(s, 0),
                    "vs_put_before": C.r(100 * (s5 / c["put"] - 1), 1), "vs_put": C.r(100 * (s / c["put"] - 1), 1), "vs_call_before": C.r(100 * (s5 / c["call"] - 1), 1),
                    "vs_call": C.r(100 * (s / c["call"] - 1), 1), "move_last5": C.r(100 * day(i - 4, i + 1)), "move_before": C.r(100 * day(i - 24, i - 4))})
    near = [q for q in out if abs(q["vs_put_before"]) <= 4]
    calls = [q for q in out if abs(q["vs_call_before"]) <= 2.5]
    f = lambda v, k: {"n": len(v), "above": sum(q[k] >= 0 for q in v), "end_from": min(q[k] for q in v), "end_to": max(q[k] for q in v),  # noqa: E731
                      "move_last5": C.r(C.mean([q["move_last5"] for q in v])), "move_before": C.r(C.mean([q["move_before"] for q in v]))} if v else None
    return {"rows": out, "near_put": f(near, "vs_put"), "near_call": f(calls, "vs_call")}


def funding(sofr, dff, days, y0=1996):
    """jump of the overnight rate on the last day of a month against its level the week before, in hundredths of a point"""
    out = []
    for d, i in ends(days, y0):
        for name, ser in (("SOFR", sofr), ("Fed funds", dff)):
            if name == "Fed funds" and days[i] in sofr:
                continue
            v = [ser[days[k]] for k in range(i - 7, i - 2) if ser.get(days[k]) is not None]
            if len(v) >= 3 and ser.get(days[i]) is not None:
                out.append({"d": days[i], "rate": name, "bp": C.r(100 * (ser[days[i]] - C.median(v)), 0), "q": d.month % 3 == 0, "y": d.month == 12})
    return out
