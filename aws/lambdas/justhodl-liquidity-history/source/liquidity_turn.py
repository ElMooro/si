"""Liquidity turn signal: Khalid's own line, 1/FRED:HQMCB10YRP, monthly, in Coppock, and how it did against US liquidity.

Khalid, 2027-01-02 02:48 UTC, with two photos of that chart: "Use this metric to predict us liquidity trend reversal in my system".

THE LINE. One divided by the 10-year par yield of top-quality US corporate bonds (Treasury's HQM curve, monthly since 1984), then his
chart's Coppock (jh-fred-units.js "cop", monthly calendar): change over 14 months plus change over 11 months, averaged over ten months
with the newest counting most. It rises when those yields fall. copp() equals the chart to the last digit (the tests hold them together).

THE RULE. Rising once it stood higher than the month before two months in a row, falling once lower two months in a row. One month the
other way is "turning", not yet a turn. The Treasury's figure for a month comes out early in the next one, so every month counts from the
month after; FRED has never revised one.

US LIQUIDITY, to judge it by. Three published measures, each as its rank in its own record since 1984, averaged: Fed money on a year
(net liquidity = Fed assets less the Treasury's account less reverse repo since December 2003; before that the monetary base, which moved
with it 0.96 of the way), M2 on a year, and how easy money is to get (Chicago Fed financial conditions, turned over). No single one of
them both reaches 1998 and covers what the word means. A turn of liquidity = a swing of 25 of the 100 rank points, dated afterwards.

LUCK. The line's own rising and falling stretches, moved along the calendar by every possible number of months: how well would they have
done at the wrong dates? Nothing here is a forecast; no randomness, no fitted model. build() is pure: no network, no clock."""
from datetime import date, datetime, timedelta, timezone

VERSION = "1.0.0"
CONTRACT = "liquidity-turn.v1"
ENGINE = "justhodl-liquidity-history"
LINE = "1/FRED:HQMCB10YRP"
SID = "HQMCB10YRP"
ROW, AMP, BEFORE, AFTER = 2, 25.0, 12, 9
HELP = ("BAMLC0A2CAAEY", "BAMLC7A0C1015YEY")          # daily yields that follow the monthly one most closely: only for the month not out yet
M0, SPLIT = 1986 * 12 + 3, 2011 * 12
ERAS = (("all", None, None), ("before", None, SPLIT - 1), ("since", SPLIT, None))
WORD = {"r": "rising", "f": "falling"}
MONTHS = ("January", "February", "March", "April", "May", "June", "July", "August", "September", "October", "November", "December")


def mi(d):
    return int(d[:4]) * 12 + int(d[5:7]) - 1


def ym(i):
    return "%04d-%02d" % (i // 12, i % 12 + 1)


def say_month(i):
    return "%s %d" % (MONTHS[i % 12], i // 12)


def by_month(rows, last=False):
    g = {}
    for d, v in rows or []:
        if v is not None:
            g.setdefault(mi(d), []).append(float(v))
    return {m: (v[-1] if last else sum(v) / len(v)) for m, v in g.items()}


def copp(x):
    """{month: value} -> {month: Coppock}, every look back on the calendar, as the chart does for monthly series"""
    s = {m: (x[m] / x[m - 14] - 1) * 100 + (x[m] / x[m - 11] - 1) * 100 for m in x if m - 14 in x and m - 11 in x}
    return {m: sum((10 - j) * s[m - j] for j in range(10)) / 55 for m in sorted(s) if all(m - j in s for j in range(10))}


def states(c, row=ROW):
    """{month: 'r' | 'f'} by the rule, from the first confirmed month on"""
    out, now, run, was, k = {}, None, 0, None, sorted(c)
    for a, b in zip(k, k[1:]):
        q = "r" if c[b] > c[a] else "f"
        run, was = (run + 1 if q == was else 1), q
        if run >= row:
            now = q
        if now:
            out[b] = now
    return out


def flips(s):
    k = sorted(s)
    return [(b, s[b]) for a, b in zip(k, k[1:]) if s[a] != s[b]]


def yoy(x, k=12):
    return {m: (x[m] / x[m - k] - 1) * 100 for m in x if m - k in x and x[m - k]}


def rank(x):
    """each value's place in its own record, 0 to 100 (ties in calendar order)"""
    k = sorted(x, key=lambda m: (x[m], m))
    return {m: (i + 0.5) / len(k) * 100 for i, m in enumerate(k)}


def smooth(x):
    return {m: sum(x[j] for j in (m - 1, m, m + 1) if j in x) / sum(1 for j in (m - 1, m, m + 1) if j in x) for m in x}


def swings(x, amp=AMP):
    """turning points seen afterwards: [(month of the high or low, direction from there on)]"""
    k, out, way = sorted(x), [], 0
    if not k:
        return out
    hi = lo = end = k[0]
    for m in k[1:]:
        if way == 0:
            hi, lo = (m if x[m] > x[hi] else hi), (m if x[m] < x[lo] else lo)
            if x[m] - x[lo] >= amp:
                out.append((lo, "r"))
                way, end = 1, m
            elif x[hi] - x[m] >= amp:
                out.append((hi, "f"))
                way, end = -1, m
        elif (x[m] - x[end]) * way > 0:
            end = m
        elif (x[end] - x[m]) * way >= amp:
            out.append((end, "f" if way > 0 else "r"))
            way, end = -way, m
    return out


def liquidity(fred):
    wal, tga, rrp = by_month(fred.get("WALCL")), by_month(fred.get("WTREGEN")), by_month(fred.get("RRPONTSYD"))
    net = {m: wal[m] / 1e3 - tga[m] / 1e3 - (rrp.get(m, 0.0) if m >= 2013 * 12 + 8 else 0.0) for m in wal if m in tga}
    base, a = yoy(by_month(fred.get("BOGMBASE"))), yoy(net)
    fed = {m: a.get(m, v) for m, v in base.items() if m >= 1984 * 12}
    m2 = {m: v for m, v in yoy(by_month(fred.get("M2SL"))).items() if m >= 1984 * 12}
    easy = {m: -v for m, v in by_month(fred.get("NFCI")).items() if m >= 1984 * 12}
    r = [rank(x) for x in (fed, m2, easy)]
    both = {m: sum(x[m] for x in r) / 3 for m in r[0] if all(m in x for x in r)}
    return {"all": smooth(both), "fed": smooth(r[0]), "m2": smooth(r[1]), "easy": smooth(r[2]), "fed_pct": fed, "m2_pct": m2}


# ------------------------------------------------------------------ the test -------------------------------------------------------
def known(s):
    """a month's state counts from the month after, when its figure is out"""
    return {m + 1: q for m, q in s.items()}


def timing(turns, switches):
    """for each turn of liquidity the nearest turn of the line the same way, from BEFORE months ahead to AFTER months behind: months early"""
    out = []
    for t, w in turns:
        c = [t - m for m, q in switches if q == w and -AFTER <= t - m <= BEFORE]
        out.append((t, w, min(c, key=lambda v: (abs(v), -v)) if c else None))
    return out


def tally(rows):
    lead = sorted(v for _, _, v in rows if v is not None)
    return {"n": len(rows), "early": sum(1 for v in lead if v > 0), "same": sum(1 for v in lead if v == 0), "late": sum(1 for v in lead if v < 0),
            "missed": len(rows) - len(lead), "middle": (lead[len(lead) // 2] if len(lead) % 2 else (lead[len(lead) // 2 - 1] + lead[len(lead) // 2]) / 2) if lead else None}


def moved(s, lo, hi, k):
    """the same stretches k months later, going round"""
    n = hi - lo + 1
    return {lo + (i + k) % n: s[lo + i] for i in range(n) if lo + i in s}


def right(s, x, h, lo, hi):
    """of the months the line pointed up, the share in which x stood higher h months on, and the same for down; the middle of the two.
    What is known of x in a month is the month before."""
    n = {"r": [0, 0], "f": [0, 0]}
    for m in range(lo, hi + 1):
        q, a, b = s.get(m), x.get(m - 1), x.get(m + h)
        if q and a is not None and b is not None and a != b:
            n[q][0] += 1
            n[q][1] += (b > a) == (q == "r")
    return (n["r"][1] / n["r"][0] + n["f"][1] / n["f"][0]) * 50 if n["r"][0] and n["f"][0] else None


def judge(s, L, hi):
    """the line (or a rival) against the three measures together and against Fed money alone, whole record and both halves, with luck"""
    lo, out = M0, {}
    shifts = range(18, hi - lo + 1 - 17)
    alt = [moved(s, lo, hi, k) for k in shifts]
    alt_sw = [flips(a) for a in alt]
    sw = [f for f in flips(s) if lo <= f[0] <= hi]
    for name in ("all", "fed"):
        tn = [t for t in swings(L[name]) if t[0] >= lo]
        for era, a, b in ERAS:
            a, b = a or lo, b or hi
            mine = [t for t in tn if a <= t[0] <= b]
            r = tally(timing(mine, sw))
            r["in_time"] = r["early"] + r["same"]
            luck = [sum(1 for _, _, v in timing(mine, q) if v is not None and v >= 0) for q in alt_sw]
            r["luck"] = round(sum(luck) / len(luck), 1)
            r["luck_as_good"] = round(100 * sum(1 for v in luck if v >= r["in_time"]) / len(luck))
            for h in (6, 12):
                e = b - h - 1 if b == hi else b
                v = right(s, L[name], h, a, e)
                w = [q for q in (right(q, L[name], h, a, e) for q in alt[::4]) if q is not None]
                r["right%d" % h] = None if v is None else round(v)
                r["right%d_luck_as_good" % h] = None if v is None else round(100 * sum(1 for q in w if q >= v) / len(w))
            out["%s_%s" % (name, era)] = r
    return out


def rivals(fred, hq, hi):
    """other ways to read the same yields, all known from the month after"""
    inv = {m: 1 / v for m, v in hq.items()}
    c, out = copp(inv), []
    up = lambda x: {m + 1: "r" if v > 0 else "f" for m, v in x.items()}                                    # noqa: E731
    out.append(("line", "Your line: inverted yield, monthly Coppock", known(states(c))))
    out.append(("fast", "Your line, one month is enough for a turn", known(states(c, 1))))
    out.append(("slow", "Your line, three months in a row for a turn", known(states(c, 3))))
    out.append(("y3", "Yields lower than 3 months ago", up(yoy(inv, 3))))
    out.append(("y6", "Yields lower than 6 months ago", up(yoy(inv, 6))))
    out.append(("y12", "Yields lower than a year ago", up(yoy(inv, 12))))
    g = {m: 1 / v for m, v in by_month(fred.get("GS10")).items() if m >= 1984 * 12 and v}
    if len(g) > 300:
        out.append(("ust", "The same Coppock on the 10-year Treasury", known(states(copp(g)))))
    q = {}
    for m, v in inv.items():
        q.setdefault(m // 3, []).append(v)
    q = {k: sum(v) / 3 for k, v in q.items() if len(v) == 3}
    s = {k: (q[k] / q[k - 5] - 1) * 100 + (q[k] / q[k - 4] - 1) * 100 for k in q if k - 5 in q}
    z = states({k: sum((4 - j) * s[k - j] for j in range(4)) / 10 for k in s if all(k - j in s for j in range(4))}, 1)
    out.append(("quarter", "Your line by quarters instead of months", {m: z[m // 3 - 1] for m in range(M0, hi + 1) if m // 3 - 1 in z}))
    return [(k, n, {m: v for m, v in st.items() if M0 <= m <= hi}) for k, n, st in out]


CRISES = (("1998", "1998 (LTCM)", 1998 * 12 + 6, "the S&P 500's high in July 1998"), ("2008", "2008 (the financial crisis)", 2007 * 12 + 9, "the S&P 500's high in October 2007"),
          ("2019", "September 2019 (repo crunch)", 2019 * 12 + 8, "the repo spike of September 2019"), ("2020", "2020 (Covid crash)", 2020 * 12 + 1, "the S&P 500's high in February 2020"))


def crises(s, L):
    """what the line said at the start of each crisis, in the month it began, from figures already out; what liquidity did next; and how
    many months early the line was for the turn of liquidity nearest to it (at most 14 months away)"""
    sw, out = flips(s), []
    near = timing([t for t in swings(L["all"]) if t[0] >= M0], sw)
    for key, name, m, what in CRISES:
        q = s.get(m)
        last = [a for a, _ in sw if a <= m]
        nxt = [a for a, _ in sw if a > m]
        x = L["all"]
        c = sorted((abs(t - m), -t, t, w, v) for t, w, v in near if abs(t - m) <= 14)
        out.append({"id": key, "liquidity_turn": {"month": ym(c[0][2]), "way": "up" if c[0][3] == "r" else "down", "early": c[0][4]} if c else None, "name": name, "month": ym(m), "what": what, "said": WORD.get(q), "since": ym(last[-1]) if last else None, "months_before": m - last[-1] if last else None,
                    "warned": q == "f", "next_turn": ym(nxt[0]) if nxt else None, "liquidity_before": round(x[m] - x[m - 6]) if m - 6 in x and m in x else None,
                    "liquidity_after": round(x[m + 6] - x[m]) if m + 6 in x and m in x else None, "fed_after": round(L["fed"][m + 6] - L["fed"][m]) if m + 6 in L["fed"] and m in L["fed"] else None})
    return out


def after(s, spx, lo, hi, h):
    """S&P 500 over the next h months (prices, no dividends): every month the line pointed up, and down"""
    g = {"r": [], "f": []}
    for m in range(lo, hi + 1):
        if s.get(m) and m - 1 in spx and m - 1 + h in spx:
            g[s[m]].append((spx[m - 1 + h] / spx[m - 1] - 1) * 100)
    return {k: round(sum(v) / len(v), 1) if v else None for k, v in g.items()}


def stocks(s, spx, hi):
    out = {}
    for era, a, b in ERAS:
        a, b = a or M0, b or hi
        out[era] = {str(h): after(s, spx, a, b, h) for h in (3, 6, 12)}
        v = out[era]["12"]
        gap = v["r"] - v["f"] if None not in v.values() else None
        luck = [q["r"] - q["f"] for q in (after(moved(s, M0, hi, k), spx, a, b, 12) for k in range(18, hi - M0 - 16, 4)) if None not in q.values()]
        out[era]["gap12"] = None if gap is None else round(gap, 1)
        out[era]["luck_as_good"] = None if gap is None or not luck else round(100 * sum(1 for x in luck if x >= gap) / len(luck))
    return out


# ------------------------------------------------------------------ the month not out yet ------------------------------------------
def guess(fred, hq, today):
    """months after the newest published one, worked out from daily yields: [(month, yield, trading days)], and how far such a guess was off"""
    help_ = [by_month(fred.get(k)) for k in HELP]
    days = {}
    for d, _ in fred.get(HELP[0]) or []:
        days[mi(d)] = days.get(mi(d), 0) + 1
    last, out, now = max(hq), [], mi(today)
    for m in range(last + 1, now + 1):
        x = [h[m] - h[last] for h in help_ if m in h and last in h]
        if len(x) == len(help_) and days.get(m, 0) >= 5:
            out.append((m, round(hq[last] + sum(x) / len(x), 2), days[m]))
    miss = []
    for m in sorted(hq)[-120:]:
        x = [h[m] - h[m - 1] for h in help_ if m in h and m - 1 in h]
        if m - 1 in hq and len(x) == len(help_):
            miss.append(abs(hq[m] - hq[m - 1] - sum(x) / len(x)))
    return out, round(sum(miss) / len(miss), 3) if miss else None


# ------------------------------------------------------------------ the document ---------------------------------------------------
def reading(c, s):
    """state now: rising, falling, turning up or turning down; since when; the last high or low"""
    k = sorted(s)
    now, last = s[k[-1]], k[-1]
    start = last
    while start - 1 in s and s[start - 1] == now:
        start -= 1
    prev = start - ROW                                                              # the month before the first month of the move
    end = (max if now == "f" else min)((m for m in c if prev - 2 <= m < start), key=lambda m: c[m])
    step = c[last] - c[last - 1]
    turning = (step > 0) != (now == "r")
    return {"state": ("turning down" if now == "r" else "turning up") if turning else WORD[now], "way": "up" if now == "r" else "down", "since": ym(start), "known": ym(start + 1),
            "end": ym(end), "end_value": round(c[end], 2), "months": last - start + 1}


def build(fred, spx_rows, today, made=None, old=None):
    """fred: {ID: [[day, value]]}; spx_rows: [(day, close)]; old: the last document, whose test is kept while no new month came in"""
    hq = by_month(fred.get(SID))
    if len(hq) < 300:
        raise ValueError("%s has %d months" % (SID, len(hq)))
    inv = {m: 1 / v for m, v in hq.items()}
    c = copp(inv)
    st, L = states(c), liquidity(fred)
    last = max(hq)
    hi = last + 1
    R = reading(c, st)
    spx = by_month(spx_rows, last=True)
    if not (last + 1 in spx and mi(today) > last + 1):                              # a month still running has no closing price yet
        spx = {m: v for m, v in spx.items() if m < mi(today)}
    s = {m: q for m, q in known(st).items() if M0 <= m <= hi}
    sw = flips(s)
    key = [VERSION, ym(last), ym(max(L["all"]))]
    if old and old.get("test_key") == key and old.get("test"):
        test = old["test"]
    else:
        rv = [{"id": k, "name": n, "now": WORD[x[max(x)]], "turns": len(flips(x)), **judge(x, L, hi)} for k, n, x in rivals(fred, hq, hi)]
        test = {"from": ym(M0), "to": ym(hi), "split": ym(SPLIT), "line": rv[0], "rivals": rv[1:], "crises": crises(s, L), "stocks": stocks(s, spx, hi)}
    est, miss = guess(fred, hq, today)
    x = dict(hq)
    ahead = []
    for m, v, n in est:
        x[m] = v
        ce = copp({a: 1 / b for a, b in x.items()})
        ahead.append({"month": ym(m), "yield": v, "copp": round(ce[m], 2), "days": n, "whole": m < mi(today), "way": "up" if ce[m] > ce[m - 1] else "down"})
    k = range(min(c), last + 1)
    f = lambda d, n: [None if m not in d else round(d[m], n) for m in k]                                       # noqa: E731
    allx, trn = L["all"], []
    for m, q in sw:
        a = allx.get(m - 1)
        g = [allx[m + h] - a if m + h in allx and a is not None else None for h in (6, 12)]
        p = [(spx[m - 1 + h] / spx[m - 1] - 1) * 100 if m - 1 in spx and m - 1 + h in spx else None for h in (3, 6, 12)]
        end = (max if q == "f" else min)((j for j in c if m - 1 - ROW - 2 <= j < m - 1), key=lambda j: c[j])
        trn.append({"known": ym(m), "way": "up" if q == "r" else "down", "end": ym(end), "end_value": round(c[end], 1), "liq6": None if g[0] is None else round(g[0]), "liq12": None if g[1] is None else round(g[1]),
                    "right": None if g[1] is None else (g[1] > 0) == (q == "r"), "spx": [None if v is None else round(v, 1) for v in p]})
    done = [t for t in trn if t["right"] is not None]
    lt = [{"month": ym(t), "way": "up" if w == "r" else "down", "early": v} for t, w, v in timing([t for t in swings(allx) if t[0] >= M0], sw)]
    a = test["line"]
    doc = {"contract": CONTRACT, "engine": ENGINE, "version": VERSION, "generated_at": made or datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"), "as_of": ym(last),
           "line": {"symbol": LINE, "name": "10-year top-quality corporate bond yield, turned upside down, monthly, Coppock", "fred": SID, "chart": "/chart.html?s=" + LINE.replace("/", "%2F").replace(":", "%3A") + "&tf=1M"},
           "state": R["state"], "way": R["way"], "since": R["since"], "known": R["known"], "end": R["end"], "end_value": R["end_value"], "months": R["months"],
           "copp": round(c[last], 2), "copp_before": round(c[last - 1], 2), "yield": hq[last], "yield_year_ago": hq.get(last - 12), "inverse": round(inv[last], 4), "copp_year_ago": round(c[last - 12], 2),
           "estimate": ahead, "estimate_off_by": miss,
           "liquidity": {"now": round(allx[max(allx)]), "month": ym(max(allx)), "six_months_ago": round(allx[max(allx) - 6]), "last_turn": lt[-1] if lt else None},
           "use": "information", "weight": 0, "vote": None,
           "rule": {"turn": "Rising once it stood higher than the month before two months in a row, falling once lower two months in a row. A month's figure is out early in the next month and counts from there.",
                    "liquidity": "US liquidity here = the average rank, in their own record since 1984, of Fed money on a year (net liquidity; the monetary base before December 2003), M2 on a year, and easy money (Chicago Fed financial conditions). A turn is a swing of 25 of 100 points, dated afterwards.",
                    "early": "A turn of the line counts for a turn of liquidity the same way from 12 months before it to 9 months after it.",
                    "luck": "Luck = the same rising and falling stretches moved along the calendar by every possible number of months."},
           "right": sum(1 for t in done if t["right"]), "right_of": len(done), "turns": trn, "liquidity_turns": lt, "test_key": key, "test": test,
           "months_from": ym(min(c)), "copp_line": f(c, 2), "yield_line": f(hq, 2), "liq_line": f(allx, 1), "fed_line": f(L["fed"], 1), "spx_line": f(spx, 2)}
    doc["say"] = words(doc, a)
    return doc


def words(d, a):
    """three plain sentences for a page, the phone and other engines"""
    last, t = mi(d["as_of"]), a["all_all"]
    w = {"rising": "The line is rising, which says US liquidity should get easier.", "falling": "The line is falling, which says US liquidity should get tighter.",
         "turning up": "The line went up last month but hasn't turned yet: it needs a second month.", "turning down": "The line went down last month but hasn't turned yet: it needs a second month."}[d["state"]]
    two = "It reads %.2f for %s, from a %s of %.2f in %s." % (d["copp"], say_month(last), "high" if d["way"] == "down" else "low", d["end_value"], say_month(mi(d["end"])))
    three = "It hasn't been a dependable early sign: of %d turns in US liquidity since 1986 it came in time for %d, and a line turning at random dates would have got about %d." % (t["n"], t["in_time"], round(t["luck"]))
    if t["luck_as_good"] <= 5 and a["all_before"]["luck_as_good"] <= 20 and a["all_since"]["luck_as_good"] <= 20:
        three = "It came in time for %d of %d turns in US liquidity since 1986; a line turning at random dates would have got about %d." % (t["in_time"], t["n"], round(t["luck"]))
    return [w, two, three]
