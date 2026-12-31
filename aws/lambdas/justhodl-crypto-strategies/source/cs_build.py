"""cs_build 1.0.0 - the three documents of justhodl-crypto-strategies from its inputs (pure): the tested rules, how coins move together, and
the seasons and halvings of Bitcoin. No reads, no clock but the days it is given."""
import math
import random
from datetime import date, timedelta

import cs_core as C
import cs_picks as P

NAMES = {   # id: (name, group, what it does in plain words)
    "hold": ("Just hold it", "base", "Buy once and never sell."),
    "ma200": ("Above its 200-day average", "trend", "In while the price is above its average of the last 200 days, otherwise in Treasury bills."),
    "band200": ("200-day average with a 5% cushion", "trend", "Buys 5% above the 200-day average and sells 5% under it, so small wiggles don't trade."),
    "ma140": ("Above its 20-week average", "trend", "In while the price is above its average of the last 20 weeks."),
    "ma350": ("Above its 50-week average", "trend", "In while the price is above its average of the last 50 weeks."),
    "cross": ("Golden cross", "trend", "In while the 50-day average is above the 200-day average."),
    "breakout": ("Breakout", "trend", "Buys a new 55-day high and sells a new 20-day low."),
    "mom28": ("Up over 4 weeks", "momentum", "In while the price is higher than 4 weeks ago."),
    "mom91": ("Up over 3 months", "momentum", "In while the price is higher than 3 months ago."),
    "mom365": ("Up over a year", "momentum", "In while the price is higher than a year ago."),
    "three": ("Three speeds", "momentum", "A third in for each of: up over 4 weeks, 3 months, a year."),
    "vol40": ("Hold less when it swings more", "size", "Sized so that the holding swings about 40% a year, never more than all in."),
    "trendvol": ("200-day average, sized by swings", "size", "Above the 200-day average, and sized to swing about 40% a year."),
    "trendvol20": ("200-day average, half those swings", "size", "Above the 200-day average, and sized to swing about 20% a year, close to a stock fund."),
    "threevol": ("Three speeds, sized by swings", "size", "The three speeds, and sized to swing about 40% a year."),
    "mvrv": ("Cheap and dear on what holders paid", "value", "Buys when the price is under what the average coin was last moved at, sells at 3.5 times it (MVRV)."),
    "mvrvrank": ("More when cheap, less when dear", "value", "Holds more the lower MVRV stands in its own past."),
    "mayer": ("Out when overheated", "value", "Sells at 2.4 times the 200-day average, buys back under 1.5 times (Mayer multiple)."),
    "ribbon": ("Miners adding machines", "value", "In while the 30-day hash rate is above the 60-day one (hash ribbons)."),
    "halving": ("Halving calendar", "calendar", "In from a year before each halving to 18 months after it."),
    "fear": ("Buy fear, sell greed", "mood", "Buys at a fear and greed reading of 20 or less, sells at 75 or more."),
    "funding": ("Out when borrowing is hot", "mood", "Out while traders pay more than 30% a year to stay long."),
    "stable": ("Stablecoins growing", "money", "In while there are more dollars in stablecoins than 3 months ago."),
    "stocks": ("Only while stocks rise", "money", "In while the S&P 500 is above its 200-day average."),
    "both": ("Bitcoin and stocks both rising", "money", "In while Bitcoin and the S&P 500 are both above their 200-day averages."),
}
LATER = {"mvrv": "Its levels, 1 and 3.5, were picked by people who had seen the early years.", "halving": "It rests on 4 halvings. Four of anything proves nothing.",
         "mayer": "Its levels were picked by people who had seen the early years.", "fear": "It starts in 2018, so its early years are few.",
         "funding": "It starts in 2020, so its early years are few."}
SPLIT = "2018-01-01"
SPLIT_LATE = {"fear": "2022-01-01", "funding": "2023-01-01", "stable": "2022-01-01"}
TREND_IDS = ("ma200", "band200", "ma140", "ma350", "cross", "breakout", "mom28", "mom91", "mom365", "three", "vol40", "trendvol", "trendvol20", "threevol")
ORDER = {"more": 0, "calmer": 1, "mixed": 2, "new": 3, "no": 4}


def pc(v, n=0):
    return "%s%.*f%%" % ("-" if v < 0 else "", n, abs(v) * 100)


def rules_doc(days, px, x, spy, gold, cash):
    """px: {"BTC": closes, "ETH": closes or None, ...} on `days`"""
    start = days.index("2011-08-01") if "2011-08-01" in days else 0
    ps = px["BTC"]
    R = C.btc_rules(days, ps, x)
    T = C.table({k: v for k, v in R.items() if k not in SPLIT_LATE}, ps, cash, days, SPLIT, start=start)
    for k, sp in SPLIT_LATE.items():
        if k in R:
            T.update(C.table({k: R[k]}, ps, cash, days, sp, start=start))
    rs, cs = C.ret(ps), C.ret(cash)
    curves = {}
    for k, r in T.items():
        i0 = days.index(r["from"])
        g, _, _ = C.play(R[k], rs, cs, days, i0, len(days) - 1)
        curves[k] = C.weekly(g, days, i0)
        r["years"] = C.years(R[k], rs, cs, days, i0)
        pe, pl = (r.get("early") or {}).get("p"), (r.get("late") or {}).get("p")
        r["sure"] = bool(r["verdict"] in ("more", "calmer") and pe is not None and pl is not None and pe <= 0.05 and pl <= 0.05)
        nm = NAMES[k]
        r.update({"id": k, "name": nm[0], "group": nm[1], "what": nm[2]})
        if k in LATER:
            r["note"] = LATER[k]
    ones = [1] * len(days)
    bench = {}
    for k, v, lab in (("spy", spy, "S&P 500 with dividends"), ("gold", gold, "Gold")):
        if not v or v[start] is None:
            continue
        rr = C.ret(v)
        b = {"id": k, "name": lab}
        si, end = days.index(SPLIT), len(days) - 1
        for nm, a, z in (("whole", start, end), ("early", start, si), ("late", si, end)):
            b[nm] = C.stats(C.play(ones, rr, cs, days, a, z, free=True)[0], cs, a)
        g = C.play(ones, rr, cs, days, start, end, free=True)[0]
        curves[k] = C.weekly(g, days, start)
        b["years"] = C.years(ones, rr, cs, days, start)
        bench[k] = b
    rows = sorted((r for k, r in T.items() if k != "hold"), key=lambda r: (ORDER.get(r["verdict"], 9), -(r.get("late") or {}).get("gain_per_fall") if (r.get("late") or {}).get("gain_per_fall") is not None else 99))
    # the plain price rules on the other big coins, over each coin's own days
    other = {}
    for a, q in px.items():
        if a == "BTC" or not q:
            continue
        j = next((i for i, v in enumerate(q) if v), None)
        if j is None or len(q) - j < 1500:
            continue
        d2, q2, c2 = days[j:], q[j:], cash[j:]
        sp = d2[365 + (len(d2) - 365) // 2]
        t = C.table({k: (C.step_week(v) if k in C.SIZED else v) for k, v in C.price_rules(q2).items()}, q2, c2, d2, sp, start=365)
        other[a] = {"from": d2[365], "split": sp, "rules": {k: {"w": v["now"]["w"], "since": v["now"]["since"], "verdict": v["verdict"],
                    "whole": {z: (v.get("whole") or {}).get(z) for z in ("ann", "worst", "sharpe", "gain_per_fall")},
                    "late": {z: (v.get("late") or {}).get(z) for z in ("ann", "worst", "gain_per_fall")}} for k, v in t.items()}}
    mix = C.mixes(spy, ps, gold if gold and gold[start] else None, cash, days, start, R["ma200"], SPLIT) if spy and spy[start] else []
    return {"hold": T["hold"], "rules": rows, "bench": bench, "other": other, "mixes": mix, "split": SPLIT, "from": days[start], "as_of": days[-1], "price": round(ps[-1], 2),
            "tested": len(rows), "sure": [r["id"] for r in rows if r["sure"]]}, curves, R


def vote(doc):
    """what the rules say today: how many are in, by group, and one sentence"""
    rs = [r for r in doc["rules"] if r["group"] in ("trend", "momentum")]
    inn = [r for r in rs if r["now"]["w"] > 0.5]
    good = [r for r in doc["rules"] if r["verdict"] in ("more", "calmer")]
    gin = [r for r in good if r["now"]["w"] > 0.5]
    w = "in" if len(inn) > len(rs) / 2 else "out"
    doc["vote"] = {"trend_in": len(inn), "trend_n": len(rs), "good_in": len(gin), "good_n": len(good), "word": w}
    doc["read"] = "%d of the %d trend and momentum rules are in Bitcoin today; the other %d are in Treasury bills." % (len(inn), len(rs), len(rs) - len(inn)) + (
        " Of the %d rules that did better than holding in both periods, %d are in." % (len(good), len(gin)) if good else "")
    return doc


def picks_doc(bank, skip, btc_full, all_days, log=print):
    B = P.Bank(bank, skip)
    bd = [B.day(i) for i in range(B.n)]
    off = all_days.index(bd[0])
    if all_days[-1] < bd[-1]:
        B.n -= (date.fromisoformat(bd[-1]) - date.fromisoformat(all_days[-1])).days
        bd = bd[:B.n]
    b = btc_full[off:off + B.n]
    ma = C.sma(btc_full, 200)[off:off + B.n]
    brake = [bool(m and p > m) for p, m in zip(b, ma)]
    i0 = next(i for i in range(B.n) if len(B.field(i)) >= 30)
    G = P.run(B, i0, brake)
    sp = bd.index("2023-01-01") - i0
    cs = [0.0] * B.n

    def three(g):
        return {"whole": C.stats(g, cs, 0), "early": C.stats(g[:sp + 1], cs, 0), "late": C.stats([v / g[sp] for v in g[sp:]], cs, 0)}
    base = three([v / b[i0] for v in b[i0:]])
    rows, curves = [], {"btc": C.weekly([v / b[i0] for v in b[i0:]], bd, i0, 14)}
    for r, name, what in P.RULES:
        row = {"id": r, "name": name, "what": what, "plain": three(G[(r, 0)]), "brake": three(G[(r, 1)])}
        beat = [row[q]["early"]["ann"] > base["early"]["ann"] and row[q]["late"]["ann"] > base["late"]["ann"] for q in ("plain", "brake")]
        row["beats_btc"] = "both ways" if all(beat) else "with the brake" if beat[1] else "without the brake" if beat[0] else "no"
        rows.append(row)
        curves[r] = C.weekly(G[(r, 0)], bd, i0, 14)
        curves[r + "+"] = C.weekly(G[(r, 1)], bd, i0, 14)
    rows.sort(key=lambda q: -q["plain"]["late"]["ann"])
    tally, n = P.spread(B, C, None)
    gone = sum(1 for k, x in B.c.items() if x["s"] + len(x["c"]) < B.n - 3)
    alive = [k for k, x in B.c.items() if x["s"] + len(x["c"]) >= B.n - 3]
    since = []
    for k in B.c:
        x = B.c[k]
        if len(x["c"]) > 365:
            since.append(x["c"][-1] / x["c"][0] - 1)
    return {"from": bd[i0], "split": "2023-01-01", "as_of": bd[-1], "coins": len(B.c), "gone": gone, "trading": len(alive), "btc": base, "rules": rows, "today": P.today(B),
            "spread": {"n": n, "rules": tally}, "lost_since_listing": {"n": len(since), "lost": sum(1 for v in since if v < 0), "lost90": sum(1 for v in since if v < -0.9), "middle": round(P.med(since), 4)},
            "brake_on": not brake[-1]}, curves, B, (G, i0)


# ---- how coins move together ----
def corr(a, b):
    p = [(x, y) for x, y in zip(a, b) if x is not None and y is not None]
    n = len(p)
    if n < 30:
        return None, None
    ma, mb = sum(x for x, _ in p) / n, sum(y for _, y in p) / n
    va, vb = sum((x - ma) ** 2 for x, _ in p), sum((y - mb) ** 2 for _, y in p)
    cv = sum((x - ma) * (y - mb) for x, y in p)
    if va <= 0 or vb <= 0:
        return None, None
    return cv / math.sqrt(va * vb), cv / va


def weeks(ps, step=7):
    """moves of whole weeks, newest last: weekends and holidays of stock markets then do no harm"""
    ix = list(range(len(ps) - 1, -1, -step))[::-1]
    v = [ps[i] for i in ix]
    return [None] + [math.log(b / a) if a and b else None for a, b in zip(v, v[1:])], ix


def together_doc(days, assets, coins, B):
    """assets: {id: (name, closes on days)}; coins: today's 25 most traded"""
    W = {k: weeks(v[1]) for k, v in assets.items()}
    ix = W["btc"][1]
    out = {"as_of": days[-1], "assets": []}
    b = W["btc"][0]
    for k, (nm, ps) in assets.items():
        if k == "btc":
            continue
        w = W[k][0]
        hist = []
        for i in range(52, len(ix)):
            c, _ = corr(b[i - 51:i + 1], w[i - 51:i + 1])
            if c is not None:
                hist.append([days[ix[i]], round(c, 3)])
        row = {"id": k, "name": nm, "now": hist[-1][1] if hist else None, "year_ago": hist[-53][1] if len(hist) > 53 else None, "hist": hist[::2] if len(hist) > 400 else hist}
        hs = sorted(h[1] for h in hist)
        row["rank"] = round(sum(1 for h in hs if h <= row["now"]) / len(hs) * 100) if hs else None
        # on the S&P 500's worst weeks, what did it do
        out["assets"].append(row)
    s = W.get("spy")
    if s:
        bad = [(s[0][i], b[i], ix[i]) for i in range(1, len(ix)) if s[0][i] is not None and b[i] is not None]
        bad.sort()
        k = max(10, len(bad) // 20)
        worst = bad[:k]
        out["bad_weeks"] = {"n": k, "spy": round(sum(math.exp(x[0]) - 1 for x in worst) / k, 4), "btc": round(sum(math.exp(x[1]) - 1 for x in worst) / k, 4),
                            "btc_up": sum(1 for x in worst if x[1] > 0), "list": [[days[x[2]], round(math.exp(x[0]) - 1, 4), round(math.exp(x[1]) - 1, 4)] for x in worst[:12]]}
    i = B.n - 1
    rows, series = [], {}
    bt = None
    for k in coins:
        x = B.c[k]
        c = x["c"][-366:]
        series[k] = [None] + [math.log(q / p) for p, q in zip(c, c[1:])]
        if k == "BTC":
            bt = series[k]
    for k in coins:
        a = series[k][-90:]
        y = series[k]
        c90, beta = corr(bt[-90:], a) if len(a) >= 90 else (None, None)
        c = B.c[k]["c"]
        full = c[-365:]
        pk, dd = full[0], 0
        for v in full:
            pk = max(pk, v)
            dd = min(dd, v / pk - 1)
        r = [v for v in a if v is not None]
        m = sum(r) / len(r)
        rows.append({"id": k, "corr": None if c90 is None else round(c90, 2), "beta": None if beta is None else round(beta, 2), "vol": round(math.sqrt(sum((v - m) ** 2 for v in r) / (len(r) - 1) * 365), 3),
                     "worst1y": round(dd, 3), "from_high": round(c[-1] / max(c) - 1, 3), "y1": round(c[-1] / c[-366] - 1, 3) if len(c) > 366 else None, "m3": round(c[-1] / c[-92] - 1, 3) if len(c) > 92 else None})
    out["coins"] = rows
    top = coins[:20]
    out["matrix"] = {"ids": top, "v": [[None if len(series[p]) < 91 or len(series[q]) < 91 else round(corr(series[p][-90:], series[q][-90:])[0] or 0, 2) for q in top] for p in top]}
    v = [m for a, r in enumerate(out["matrix"]["v"]) for z, m in enumerate(r) if z > a and m is not None]
    out["average"] = round(sum(v) / len(v), 2) if v else None
    return out


# ---- seasons, halvings and falls ----
def months_of(days, ps, live=True):
    """{(year, month): move of the month}, the last one unfinished"""
    end = {}
    for d, p in zip(days, ps):
        if p:
            end[d[:7]] = p
    ks = sorted(end)
    out = {}
    for a, b in zip(ks, ks[1:]):
        out[b] = end[b] / end[a] - 1
    return out


def month_table(m, last_day):
    """each calendar month: average, middle, share up, early and recent halves"""
    full = {k: v for k, v in m.items() if k < last_day[:7] or (date.fromisoformat(last_day) + timedelta(1)).day == 1}
    ys = sorted({k[:4] for k in full})
    mid = ys[len(ys) // 2]
    out = []
    for n in range(1, 13):
        xs = [(k[:4], v) for k, v in full.items() if int(k[5:]) == n]
        v = [q for _, q in xs]
        e, l = [q for y, q in xs if y < mid], [q for y, q in xs if y >= mid]
        out.append({"m": n, "n": len(v), "avg": round(sum(v) / len(v), 4), "mid": round(P.med(v), 4), "up": sum(1 for q in v if q > 0),
                    "early": round(P.med(e), 4) if e else None, "late": round(P.med(l), 4) if l else None})
    return out, mid


def season_luck(m, last_day, n=2000, seed=3):
    """are the twelve months further apart than twelve shuffled ones? (years kept whole, months dealt again)"""
    by = {}
    for k, v in m.items():
        if k < last_day[:7]:
            by.setdefault(k[:4], []).append((int(k[5:]), math.log(1 + v)))
    by = {y: v for y, v in by.items() if len(v) == 12}
    if len(by) < 6:
        return None

    def gap(rows):
        s = [0.0] * 13
        for r in rows:
            for a, b in r:
                s[a] += b
        k = s[1:]
        q = sum(k) / 12
        return sum((z - q) ** 2 for z in k)
    real = gap(by.values())
    rng = random.Random(seed)
    hit = 0
    for _ in range(n):
        rows = []
        for r in by.values():
            v = [b for _, b in r]
            rng.shuffle(v)
            rows.append(list(zip(range(1, 13), v)))
        hit += gap(rows) >= real
    return round((hit + 1) / (n + 1), 3)


def seasons_doc(days, assets, btc_from="2011-01"):
    out = {"as_of": days[-1], "assets": {}}
    for k, (nm, ps) in assets.items():
        m = months_of(days, ps)
        if k != "spy" and k != "gold":
            m = {a: b for a, b in m.items()}
        t, mid = month_table(m, days[-1])
        out["assets"][k] = {"name": nm, "months": {a: round(b, 4) for a, b in m.items()}, "table": t, "mid": mid, "p": season_luck(m, days[-1])}
    ps = assets["btc"][1]
    r = C.ret(ps)
    wd = []
    i1 = days.index("2018-01-01")
    for w in range(7):
        a = [r[i] for i in range(1, len(days)) if date.fromisoformat(days[i]).weekday() == w and days[i] >= "2013"]
        e = [r[i] for i in range(1, i1) if date.fromisoformat(days[i]).weekday() == w and days[i] >= "2013"]
        l = [r[i] for i in range(i1, len(days)) if date.fromisoformat(days[i]).weekday() == w]
        sd = math.sqrt(sum((x - sum(a) / len(a)) ** 2 for x in a) / (len(a) - 1))
        wd.append({"d": w, "avg": round(sum(a) / len(a), 5), "t": round(sum(a) / len(a) / sd * math.sqrt(len(a)), 2), "early": round(sum(e) / len(e), 5), "late": round(sum(l) / len(l), 5), "up": round(sum(1 for x in a if x > 0) / len(a), 3)})
    out["weekdays"] = wd
    dom = []
    for q in range(1, 32):
        e = [r[i] for i in range(1, i1) if int(days[i][8:]) == q and days[i] >= "2013"]
        l = [r[i] for i in range(i1, len(days)) if int(days[i][8:]) == q]
        dom.append([q, round(sum(e) / len(e), 5) if e else None, round(sum(l) / len(l), 5) if l else None])
    out["month_days"] = dom
    # halvings
    cyc = []
    hs = C.HALVINGS
    for a, h in enumerate(hs[:4]):
        i = days.index(h)
        end = days.index(hs[a + 1]) if a + 1 < 4 else len(days) - 1
        seg = ps[i:end + 1]
        k = max(range(min(len(seg), 800)), key=lambda q: seg[q])   # the top of the cycle, not the next one's early run
        k2 = min(range(k, len(seg)), key=lambda q: seg[q])
        cyc.append({"halving": h, "price": round(ps[i], 2), "top_day": k, "top": days[i + k], "top_x": round(seg[k] / seg[0], 2), "low_day": k2, "low": days[i + k2], "low_fall": round(seg[k2] / seg[k] - 1, 3),
                    "line": [[q, float("%.4g" % (seg[q] / seg[0]))] for q in range(0, len(seg), 7)], "running": a == 3})
    t = (date.fromisoformat(days[-1]) - date.fromisoformat(hs[3])).days
    out["halvings"] = {"cycles": cyc, "today_day": t, "next": hs[4], "days_left": (date.fromisoformat(hs[4]) - date.fromisoformat(days[-1])).days,
                       "same_day": [{"halving": c["halving"], "x": next((v for q, v in c["line"] if q >= t), None)} for c in cyc]}
    # every fall of 30% or more
    falls, pk, pi, lo, li = [], ps[0], 0, None, None
    for i, v in enumerate(ps):
        if v is None:
            continue
        if v >= pk:
            if lo and lo / pk - 1 <= -0.30:
                falls.append([days[pi], round(pk, 2), days[li], round(lo, 2), round(lo / pk - 1, 3), li - pi, i - li])
            pk, pi, lo, li = v, i, None, None
        elif lo is None or v < lo:
            lo, li = v, i
    if lo and lo / pk - 1 <= -0.30:
        falls.append([days[pi], round(pk, 2), days[li], round(lo, 2), round(lo / pk - 1, 3), li - pi, None])
    out["falls"] = falls
    # what a year bought at each distance from the record high did next
    hi, near = 0, []
    for i, v in enumerate(ps):
        hi = max(hi, v or 0)
        if days[i] >= "2011-08-01" and i + 365 < len(ps):
            near.append((v / hi - 1, ps[i + 365] / v - 1, days[i] < "2018"))
    bins = [(-1, -.7), (-.7, -.5), (-.5, -.3), (-.3, -.1), (-.1, .001)]
    tab = []
    for a, b in bins:
        q = [x for x in near if a < x[0] <= b]
        e, l = [x[1] for x in q if x[2]], [x[1] for x in q if not x[2]]
        tab.append({"from": a, "to": b, "days": len(q), "up": round(sum(1 for x in q if x[1] > 0) / len(q), 3) if q else None, "mid": round(P.med([x[1] for x in q]), 3) if q else None,
                    "early": round(P.med(e), 3) if len(e) > 20 else None, "late": round(P.med(l), 3) if len(l) > 20 else None, "early_n": len(e), "late_n": len(l)})
    top = max(v for v in ps if v)
    out["from_high"] = {"now": round(ps[-1] / top - 1, 3), "high": round(top, 2), "high_day": days[ps.index(top)], "bins": tab}
    return out
