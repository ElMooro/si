"""is_test - the record of each style beside the S&P 500 and a simple mix. Pure, no I/O.

Verdicts are strict on purpose.  "Beat the market": more than the S&P 500 a year after costs since 2011 AND over the whole record, with
a t of 2 or more on the whole.  "Safer for its return": it did not beat the market, but it earned at least as much for each unit of
risk in both halves and its worst fall was at least a third smaller.  "Weak": anything else.  The rules were fixed before the test."""
import math

SPLIT = "2011-01"


def mean(x):
    return sum(x) / len(x) if x else None


def sd(x):
    if len(x) < 3:
        return None
    m = mean(x)
    return math.sqrt(sum((a - m) ** 2 for a in x) / (len(x) - 1))


def ann(r):
    g = 1.0
    for x in r:
        g *= 1 + x
    return g ** (12.0 / len(r)) - 1 if r and g > 0 else None


def tstat(x):
    s = sd(x)
    return mean(x) / s * math.sqrt(len(x)) if s else None


def monthly(navs, i0, ends):
    """[(month number, return)] of a daily value line that starts on day i0"""
    out, last = [], None
    for m, i in enumerate(ends):
        if i < i0 or i - i0 >= len(navs):
            continue
        v = navs[i - i0]
        if last:
            out.append((m, v / last - 1))
        last = v
    return out


def worst(navs):
    peak, w, at, frm, cur = navs[0], 0.0, 0, 0, 0
    for i, x in enumerate(navs):
        if x > peak:
            peak, cur = x, i
        if x / peak - 1 < w:
            w, at, frm = x / peak - 1, i, cur
    return w, frm, at


def beta(r, b):
    mb, mr = mean(b), mean(r)
    v = sum((x - mb) ** 2 for x in b)
    return sum((x - mb) * (y - mr) for x, y in zip(b, r)) / v if v else None


def corr(a, b):
    sa, sb = sd(a), sd(b)
    if not sa or not sb:
        return None
    ma, mb = mean(a), mean(b)
    return sum((x - ma) * (y - mb) for x, y in zip(a, b)) / (len(a) - 1) / sa / sb


def part(rows, lo, hi):
    """rows: [(month 'YYYY-MM', style, S&P 500, mix, bill)] -> the figures of one stretch"""
    x = [r for r in rows if lo <= r[0] <= hi]
    if len(x) < 24:
        return None
    r, s, b60, c = ([a[k] for a in x] for k in (1, 2, 3, 4))
    ex, exs = [a - d for a, d in zip(r, c)], [a - d for a, d in zip(s, c)]
    sh, shs = (mean(e) / sd(e) * math.sqrt(12) if sd(e) else None for e in (ex, exs))
    wins = {}
    for a in x:
        y = wins.setdefault(a[0][:4], [1.0, 1.0])
        y[0] *= 1 + a[1]
        y[1] *= 1 + a[2]
    return {"from": x[0][0], "to": x[-1][0], "months": len(x), "ann": rd(ann(r)), "sp_ann": rd(ann(s)), "mix_ann": rd(ann(b60)), "bill_ann": rd(ann(c)), "vol": rd(sd(r) * math.sqrt(12)),
            "sp_vol": rd(sd(s) * math.sqrt(12)), "sharpe": rd(sh, 2), "sp_sharpe": rd(shs, 2), "t": rd(tstat([a - d for a, d in zip(r, s)]), 2), "t_cash": rd(tstat(ex), 2), "beta": rd(beta(r, s), 2),
            "years_ahead": sum(1 for y in wins.values() if y[0] > y[1]), "years": len(wins)}


def rd(x, n=4):
    return None if x is None or x != x else round(x, n)


def verdict(whole, early, late, fall, sp_fall):
    if not whole or not late:
        return "untested"
    more = whole["ann"] > whole["sp_ann"] and late["ann"] > late["sp_ann"]
    if more and (whole["t"] or 0) >= 2:
        return "beat"
    fair = all(p is None or (p["sharpe"] is not None and p["sharpe"] >= p["sp_sharpe"]) for p in (early, late))
    if fair and fall >= 0.67 * sp_fall:
        return "safer"
    return "weak"


def by_state(rows, state):
    """the style's months split by the market's state at their start: {state: [months, style a month, S&P a month, t of the difference]}"""
    out = {}
    for r in rows:
        z = state.get(r[0])
        if z:
            out.setdefault(z, []).append((r[1], r[2]))
    return {z: {"months": len(x), "style": rd(mean([a for a, _ in x]), 5), "sp": rd(mean([b for _, b in x]), 5), "t": rd(tstat([a - b for a, b in x]), 2)} for z, x in out.items()}


def trades(book, days):
    """how the finished positions of one style ended: counts and averages only"""
    x = book.trades
    if not x:
        return {"n": 0, "open": len(book.pos)}
    win = [z["result"] for z in x if z["result"] > 0]
    lose = [z["result"] for z in x if z["result"] <= 0]
    how = {}
    for z in x:
        how.setdefault(z["rule_out"], []).append(z["result"])
    held = sorted(z["out"] - z["in"] for z in x)
    return {"n": len(x), "open": len(book.pos), "won": rd(len(win) / len(x)), "avg_win": rd(mean(win)), "avg_loss": rd(mean(lose)), "middle_days": held[len(held) // 2],
            "shorts": sum(1 for z in x if z["side"] == "short"), "short_avg": rd(mean([z["result"] for z in x if z["side"] == "short"])),
            "exits": {k: {"n": len(v), "avg": rd(mean(v)), "won": rd(sum(1 for a in v if a > 0) / len(v))} for k, v in sorted(how.items(), key=lambda q: -len(q[1]))}}
