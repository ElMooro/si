"""Dividend-adjusted closes that count a payout twice.

FMP leaves the payouts before some splits unadjusted, so a fund split in December 2025 (XLU, XLE, XLB, XLK) looks up to three points a year too
good. Each fund's months are held against the private Sharadar bank's (a check only: its figures are never published); where they part, the line is
worked out again from split-adjusted closes, the payout list and the split list, in the three ways those lists can be read, and the way that agrees
is kept. The way was found by the Season page's monthly record (scripts/season/mend.py)."""

WAYS = ("payout as adjusted", "payout by its splits", "adjusted payout by its splits")
FAR = 0.3                     # points in one month


def payouts(dividends, splits, way):
    """{day: payout in today's shares}"""
    out = {}
    for x in dividends:
        d, v = str(x.get("date") or "")[:10], x.get("dividend" if way == WAYS[1] else "adjDividend")
        if len(d) != 10 or not isinstance(v, (int, float)) or v <= 0:
            continue
        if way != WAYS[0]:
            for day, ratio in splits:
                if day > d:
                    v /= ratio
        out[d] = out.get(d, 0.0) + float(v)
    return out


def split_list(rows):
    out = []
    for x in rows:
        a, b, d = x.get("numerator"), x.get("denominator"), str(x.get("date") or "")[:10]
        if isinstance(a, (int, float)) and isinstance(b, (int, float)) and a > 0 and b > 0 and len(d) == 10:
            out.append((d, a / b))
    return out


def line(px, pay):
    """sorted [(day, split-adjusted close)] and {day: payout} -> the same days with payouts put back in, ending on today's price"""
    v, out, prev, due, days, at = 1.0, [], None, 0.0, sorted(pay), 0
    for d, p in px:
        while at < len(days) and days[at] <= d:
            due += pay[days[at]]
            at += 1
        if prev:
            v *= (p + due) / prev
        due = 0.0
        out.append((d, v))
        prev = p
    k = px[-1][1] / v if px else 1.0
    return [(d, x * k) for d, x in out]


def months(rows):
    """[(day, level)] -> {ym: percent over the month}, only for months that follow each other; the first and the running month are left out"""
    last = {}
    for d, c in rows:
        last[d[:7]] = c
    ks = sorted(last)[:-1]
    return {b: 100 * (last[b] / last[a] - 1) for a, b in zip(ks, ks[1:]) if last[a] and nxt(a) == b}


def nxt(ym):
    y, m = int(ym[:4]), int(ym[5:7])
    return "%d-%02d" % ((y, m + 1) if m < 12 else (y + 1, 1))


def judge(q):
    """one name of the private bank, {month end: [close, adjusted close, ...]} -> {ym: percent over the month}"""
    lv = {k[:7]: v[1] for k, v in (q or {}).items() if v and v[1]}
    ks = sorted(lv)
    return {b: 100 * (lv[b] / lv[a] - 1) for a, b in zip(ks, ks[1:]) if nxt(a) == b}


def apart(mine, truth):
    both = [k for k in mine if k in truth]
    return len(both), sum(abs(mine[k] - truth[k]) > FAR for k in both)


def wrong(mine, truth):
    """at least 3 months off, and more than 3 in 100"""
    n, far = apart(mine, truth)
    return far >= 3 and far > .03 * n


def right(rows, truth, light, dividends, splits):
    """rows as read -> (rows worked out again, way) when a way agrees with the bank much better, else (rows, None). The last three are functions, asked only when needed"""
    mine = months(rows)
    if not truth or not wrong(mine, truth):
        return rows, None
    n0, f0 = apart(mine, truth)
    px, dv, sp = light(), dividends(), split_list(splits())
    best = None
    for w in WAYS:
        r = line(px, payouts(dv, sp, w))
        n, f = apart(months(r), truth)
        if n and (best is None or f / n < best[0]):
            best = (f / n, w, r)
    if best and best[0] < .5 * f0 / n0 and len(best[2]) >= .95 * len(rows):
        return best[2], best[1]
    return rows, "none agrees"
