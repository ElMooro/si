"""ideas - the claims Khalid wrote into the names of his lists, each put to the test on the histories the lists already have ("GOLD ALWAYS
BOTTOM MONTHS BEFORE STOCKS", "small caps are the first to show warning cracks", ...). Every answer says how often it held and how often the
same thing happens anyway, so a claim is never confirmed by something that is always true. Nothing here changes a reading."""
from __future__ import annotations

import numpy as np

import grid as G

BIG = -14                                                     # an S&P 500 top counts when the fall after it was this deep, in per cent


class Lab:
    def __init__(s, t, T, rec, events):
        s.t, s.T, s.rec, s.g = t, T, rec, t.g
        s.spx = np.exp(T["spx"])
        s.tops = [s.at(e["d"]) for e in events if e["kind"] == "top" and (e.get("fall") or 0) <= BIG]
        s.lows = sorted({s.trough(s.spx, i, 130) for i in s.tops})
        btc = np.exp(T["btc"])
        s.btops, s.blows = s.turns(btc, 1), s.turns(btc, -1)
        fin = np.isfinite(s.spx)
        calm = [i for i in range(26, s.g.n - 26) if fin[i - 26:i + 27].all() and s.spx[i] >= s.spx[i - 26:i + 1].max() and s.spx[i:i + 27].min() / s.spx[i] - 1 > -.08]
        s.calm = calm[::4]                                      # new highs that no large fall followed

    def at(s, d):
        return int(np.searchsorted(s.g.days, G.dn(d) if isinstance(d, str) else d))

    def x(s, k):
        """A row of his lists as a weekly line, or None when it has no history here."""
        return s.t.get(k) if k in s.t.ix else None

    def trough(s, v, i, w):
        e = min(len(v), i + w)
        up = np.flatnonzero(v[i + 1:e] >= v[i])
        e = i + 1 + up[0] if len(up) else e
        return i + int(np.nanargmin(v[i:e]))

    def turns(s, v, side, w=39):
        """The large turning points of a line: the highest (1) or lowest (-1) week of the 39 on each side."""
        a = v * side
        return [i for i in range(w, len(v) - 13) if np.isfinite(a[i - w:i + 13]).all() and a[i] >= np.nanmax(a[max(0, i - w):i + w + 1])]

    def lead(s, v, side, at, back=39, on=8):
        """Weeks from the line's own turning point to each date in `at`, looked for from `back` weeks before to `on` after."""
        out = []
        for i in at:
            a = v[max(0, i - back):i + on + 1] * side
            if len(a) < back + on or not np.isfinite(a).mean() > .9:
                continue
            out.append(back - int(np.nanargmax(a)))
        return out

    def fell(s, h=26, deep=-.1):
        """Whether the S&P 500 fell by `deep` or more within h weeks."""
        out = np.full(s.g.n, np.nan)
        for i in range(s.g.n - h):
            a = s.spx[i:i + h + 1]
            if np.isfinite(a).all():
                out[i] = a.min() / a[0] - 1 <= deep
        return out


def pct(v):
    return "%d%%" % round(100 * v)


def wk(n):
    n = abs(int(round(n)))
    return "%d week%s" % (n, "" if n == 1 else "s") if n < 9 else "%d months" % round(n / 4.35)


def first(L, v, side, who, does="peaked"):
    """Did it turn before the S&P 500's large tops, more often than before new highs that led to nothing?"""
    if v is None:
        return None
    a, b = L.lead(v, side, L.tops), L.lead(v, side, L.calm)
    if len(a) < 4 or len(b) < 20:
        return None
    k, base = sum(x >= 3 for x in a), float(np.mean([x >= 3 for x in b]))
    m = np.median([x for x in a if x >= 3]) if k else 0
    good = k / len(a) >= .6 and k / len(a) - base >= .15
    txt = "%s %s before %d of the last %d large S&P 500 tops%s. " % (who, does, k, len(a), ", by %s in the middle" % wk(m) if k else "")
    more = k / len(a) - base
    txt += "It also did so before %s of the highs that led to nothing, so %s." % (pct(base), "the warning adds something" if good else "it warns more often than chance, but not every time" if more >= .15 else "on its own it says little")
    # the same question asked of the S&P 500's latest high
    w = L.spx[-53:]
    hi = L.g.n - 53 + int(np.nanargmax(w)) if np.isfinite(w).all() else None
    n = L.lead(v, side, [hi], 39, min(8, L.g.n - 1 - hi)) if hi is not None else []
    if n:
        lit = int(n[0] >= 3)
        txt += " Now: it %s %s the S&P 500's latest high, on %s." % (does, wk(n[0]) + " before" if lit else "had not turned before", day(L.g.dates[hi]))
        return [good, txt.replace("it %s had not" % does, "it had not"), {"lit": lit, "k": k, "n": len(a), "base": round(base, 2), "w": n[0], "who": who, "does": does}]
    return [good, txt]


def day(iso):
    return "%s %d" % (("Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec")[int(iso[5:7]) - 1], int(iso[8:10]))


def bottoms(L, v, at, who, what, n0=3):
    if v is None:
        return None
    a = L.lead(v, -1, at, 52, 13)
    if len(a) < n0:
        return None
    k = sum(x >= 3 for x in a)
    m = np.median([x for x in a if x >= 3]) if k else 0
    always = k == len(a)
    return [k / len(a) >= .7, "%s bottomed before %s at %d of %d large lows%s.%s" % (who, what, k, len(a), ", by %s in the middle" % wk(m) if k else "", " Only %d cases so far." % len(a) if len(a) < 5 else "" if always else " Often, but not always." if k / len(a) >= .6 else " Not a rule the past supports.")]


def after(on, y, usual_mask=None, least=3):
    """(share or mean of y where `on`, of y in any week, separate times)."""
    k = np.isfinite(y) & (np.isfinite(on) if on.dtype != bool else True)
    c = on.astype(bool) & k
    i = np.flatnonzero(c)
    times = int(1 + (np.diff(i) > 13).sum()) if len(i) else 0
    return (float(y[c].mean()), float(y[k].mean()), times) if times >= least else None


def chg(v, h, log=True):
    a = np.log(np.where(v > 0, v, np.nan)) if log else v
    return a - G.shift(a, h)


def ahead(v, h, log=True):
    a = np.log(np.where(v > 0, v, np.nan)) if log else v
    out = np.full(len(a), np.nan)
    out[:-h] = a[h:] - a[:-h]
    return out


def who_leads(a, b, mx=8):
    """The lag with the closest link between weekly moves of a and b: above 0, a moves first. Read on four-week changes."""
    best = []
    for k in range(-mx, mx + 1):
        x, y = (a[:len(a) - k], b[k:]) if k >= 0 else (a[-k:], b[:k])
        ok = np.isfinite(x) & np.isfinite(y)
        if ok.sum() < 200:
            return None
        best.append((float(np.corrcoef(x[ok], y[ok])[0, 1]), k))
    top = max(best, key=lambda q: abs(q[0]))
    f, l = np.mean([abs(c) for c, k in best if k > 0]), np.mean([abs(c) for c, k in best if k < 0])
    return top[1], top[0], f, l


def build(t, T, rec, events):
    """{list tag: [{q: the claim, a: what the past says, ok: 1 it held, 0 it did not}]}"""
    L = Lab(t, T, rec, events)
    X, out = L.x, {}

    def put(tags, q, r):
        if r:
            for k in tags.split():
                out.setdefault(k, []).append({"q": q, "a": r[1], "ok": int(bool(r[0])), **({"now": r[2]} if len(r) > 2 else {})})
    gold, spx, btc = np.exp(T["gold"]), L.spx, np.exp(T["btc"])
    fall = L.fell()
    put("GOLD GBOT", "Gold bottoms before stocks in a crisis", bottoms(L, gold, L.lows, "Gold", "the S&P 500", 5))
    put("BTCL", "Gold always bottoms before Bitcoin", bottoms(L, gold, L.blows, "Gold", "Bitcoin"))
    gdx = X("AMEX:GDX")
    if gdx is not None:
        g13, m13, nx = chg(gold, 13), chg(gdx, 13), ahead(gold, 26) > 0
        nx = np.where(np.isfinite(ahead(gold, 26)), nx, np.nan)
        up = (g13 > .06) & np.isfinite(m13)
        a, b = after(up & (m13 > g13), nx), after(up & (m13 <= g13), nx)
        if a and b:
            put("GOLD", "A real gold pump is confirmed by miners pumping hard", [a[0] - b[0] >= .08, "After gold rose 6%% or more in 13 weeks with miners rising faster, it was higher six months later %s of the time (%d times). Without the miners: %s (%d times)." % (pct(a[0]), a[2], pct(b[0]), b[2])])
    nk, jy = X("TVC:NI225"), np.exp(T["jpy"])
    if nk is not None:
        usd = nk / jy
        for side, at, w in ((1, L.btops, "tops"), (-1, L.blows, "bottoms")):
            d = [abs(x) for x in L.lead(usd, side, at, 26, 26 if side < 0 else 13)]
            r = np.random.default_rng(7).integers(L.at("2015-06-01"), L.g.n - 30, 400)
            base = np.mean([abs(x) <= 6 for x in L.lead(usd, side, r, 26, 26 if side < 0 else 13)])
            if len(d) >= 3:
                k = sum(x <= 6 for x in d)
                put("BTC CRYP", "The Nikkei in dollars marks Bitcoin's %s" % w, [k / len(d) >= .6 and k / len(d) - base > .2, "The Nikkei in dollars turned within six weeks of %d of Bitcoin's %d large %s. By chance it would be about %s of them. Only %d cases so far." % (k, len(d), w, pct(base), len(d))])
    mv, vx = X("TVC:MOVE"), X("TVC:VIX")
    if mv is not None and vx is not None:
        r = who_leads(chg(mv, 4), chg(vx, 4))
        if r:
            put("SPPR", "Volatility begins in bonds, then reaches stocks", [r[2] > r[3] * 1.15, "Since 2002 bond and stock volatility moved most closely %s (link %.2f). Bonds a few weeks ahead: %.2f. Stocks ahead: %.2f." % ("in the same week" if r[0] == 0 else "with %s %s first" % ("bonds" if r[0] > 0 else "stocks", wk(r[0])), abs(r[1]), r[2], r[3])])
    for tags, q, k, side, who, does in (
            ("SMLC MICR", "Small caps are the first to crack", "TVC:RUT", 1, "Small caps", "peaked"), ("BRTH", "Breadth leads the market", "INDEX:S5TH", 1, "The share of S&P 500 stocks above their 200-day average", "peaked"),
            ("GER", "German stocks tell of a turn first", "XETR:DAX", 1, "The DAX", "peaked"), ("KOR", "South Korea warns first", "TVC:KOSPI", 1, "The KOSPI", "peaked"), ("EM GLEM EMLQ", "Emerging markets gauge the world's appetite for risk", "AMEX:EEM", 1, "Emerging-market stocks", "peaked"),
            ("HK", "Hong Kong shows the world's appetite for risk", "TVC:HSI", 1, "The Hang Seng", "peaked"), ("ICE CSPR", "Credit spreads tell first", "FRED:BAMLH0A0HYM2", -1, "Junk bond spreads", "began to widen"), ("JNK HYF", "Junk bonds show the appetite for risk", "AMEX:JNK", 1, "Junk bonds", "peaked"),
            ("BTPB BTPL", "The Italy-Germany spread is a key gauge", "TVC:IT10Y-TVC:DE10Y", -1, "The Italy-Germany spread", "began to widen"), ("LEVR", "Rising leverage is the first warning", "FRED:NFCILEVERAGE", -1, "The Chicago Fed's leverage gauge", "began to rise"), ("BANK KRE", "Banks are a liquidity proxy", "NASDAQ:BKX", 1, "Bank stocks", "peaked"),
            ("BCRP SBND", "Bonds are the best gauge of the stock market's health", "AMEX:LQD", 1, "Company bonds", "peaked"), ("CHIL", "Chile warns first", "BCS:SP_IPSA", 1, "Chile's stock market", "peaked"), ("CHIL PERU", "Copper sees the turn first", "copper", 1, "Copper", "peaked"), ("HYXU", "High yield outside the US tells first", "AMEX:HYXU", 1, "High yield outside the US", "peaked"),
            ("MINV", "Low volatility shows the turn", "AMEX:USMV/AMEX:SPY", -1, "Low volatility stocks", "began to beat the S&P 500")):
        put(tags, q, first(L, np.exp(T[k]) if k in T else X(k), side, who, does))
    lev = X("FRED:NFCILEVERAGE")
    if lev is not None:
        z = lev - G.shift(lev, 13)
        r = after(z > .4, fall)
        if r:
            put("LEVR", "A mega dump always follows", [r[0] > r[1] * 1.5, "After the leverage gauge jumped, a fall of 10%% or more came within six months %s of the time (%d separate times). Usual is %s." % (pct(r[0]), r[2], pct(r[1]))])
    dx = np.exp(T["dxy"])
    r = after(chg(dx, 13) > .04, np.where(np.isfinite(chg(spx, 13)), chg(spx, 13) < 0, np.nan))
    if r:
        put("DXY ED EDPX DXYP", "A pumping dollar means tightening", [r[0] > r[1] * 1.3, "In 13-week stretches when the dollar rose 4%% or more, the S&P 500 fell %s of the time (%d separate times). Usual is %s." % (pct(r[0]), r[2], pct(r[1]))])
    em = np.exp(T["em"])
    r = after(chg(dx, 13) > .04, np.where(np.isfinite(chg(em, 13)), chg(em, 13) < 0, np.nan))
    if r:
        put("EMCR EMLQ", "Dollars flow out of emerging markets when it tightens", [r[0] > r[1] * 1.3, "In 13-week stretches when the dollar rose 4%% or more, emerging-market stocks fell %s of the time (%d separate times). Usual is %s." % (pct(r[0]), r[2], pct(r[1]))])
    au = X("FX:AUDJPY")
    aud = au if au is not None else X("FX_IDC:AUDJPY")
    if aud is not None:
        both = (chg(dx, 13) > .02) & (chg(aud, 13) < -.05)
        r = after(both, np.where(np.isfinite(spx), spx / np.array([np.nanmax(spx[max(0, i - 52):i + 1]) if np.isfinite(spx[max(0, i - 52):i + 1]).any() else np.nan for i in range(len(spx))]) - 1 <= -.1, np.nan))
        if r:
            put("ROFF", "Yen and dollar strong together: a sign of global crisis", [r[0] > r[1] * 1.6, "When both were rising, the S&P 500 stood 10%% or more below its high %s of the time (%d separate times). Usual is %s." % (pct(r[0]), r[2], pct(r[1]))])
        q = who_leads(chg(aud, 4), chg(jy, 4))
        if q:
            put("JPY YEN", "The yen against the Australian dollar turns first", [q[2] > q[3] * 1.15 and q[0] > 0, "It moves most closely with dollar-yen %s. A few weeks ahead the link is %.2f, a few weeks behind %.2f, so it %s." % ("in the same week" if q[0] == 0 else "%s %s" % (wk(q[0]), "ahead" if q[0] > 0 else "behind"), q[2], q[3], "does turn a little earlier" if q[2] > q[3] * 1.15 and q[0] > 0 else "turns at the same time")])
    for tags, q, k, who in (("LEAD", "The single best barometer", "ECONOMICS:USLEI", "The US leading index"), ("MANI", "Manufacturing turns first, then the rest", "FRED:IPMAN", "Factory output"), ("LEAD", "South Korea's leading index sees it first", "ECONOMICS:KRCLI", "South Korea's leading index")):
        v = X(k)
        if v is None:
            continue
        on = np.nan_to_num(rec)
        starts = [i for i in np.flatnonzero(np.diff(np.concatenate([[0], on])) > 0)]
        a = L.lead(v, 1, starts, 104, 8)
        if len(a) >= 3:
            k_ = sum(x >= 8 for x in a)
            put(tags, q, [k_ / len(a) >= .8, "%s peaked at least two months before %d of %d US recessions, by %s in the middle. The dates are as revised, so it looked less clear at the time." % (who, k_, len(a), wk(np.median(a)))])
    yc = X("FRED:T10Y2Y")
    if yc is not None:
        on = np.nan_to_num(rec)
        starts = [i for i in np.flatnonzero(np.diff(np.concatenate([[0], on])) > 0) if np.isfinite(yc[max(0, i - 104):i]).mean() > .9]
        hit = sum(np.nanmin(yc[i - 104:i]) < 0 for i in starts)
        inv = yc < 0
        i = np.flatnonzero(inv)
        runs = [i[0], *i[1:][np.diff(i) > 52]] if len(i) else []
        good = sum(on[j:j + 104].any() for j in runs if j + 104 < L.g.n)
        n = sum(j + 104 < L.g.n for j in runs)
        if starts and n:
            put("YC YCPR USYC YCUR", "Yield curves tell you what happens next", [hit / len(starts) >= .8 and good / n >= .7, "The curve was upside down in the two years before %d of %d US recessions. %d of %d upside-down spells were followed by one within two years." % (hit, len(starts), good, n)])
    ic = X("FRED:ICSA")
    if ic is not None:
        a4 = np.convolve(np.nan_to_num(ic, nan=np.nan), np.ones(4) / 4)[:len(ic)]
        low = np.array([np.nanmin(a4[max(0, i - 52):i + 1]) if np.isfinite(a4[max(0, i - 52):i + 1]).any() else np.nan for i in range(len(a4))])
        r = after(a4 / low > 1.15, np.where(np.isfinite(ahead(a4, 26)), ahead(a4, 26) > .1, np.nan))
        if r:
            put("UPRE", "Layoffs start slowly, then accelerate", [r[0] > r[1] * 1.5, "Once weekly claims stood 15%% above their low of the year, they rose at least another 10%% within six months %s of the time (%d separate times). Usual is %s." % (pct(r[0]), r[2], pct(r[1]))])
    tl = X("AMEX:AGG") if X("AMEX:AGG") is not None else X("AMEX:LQD")
    if tl is not None:
        q = who_leads(chg(tl, 4), chg(spx, 4))
        r = after(chg(tl, 13) < -.03, np.where(np.isfinite(ahead(spx, 13)), ahead(spx, 13) < 0, np.nan))
        if q and r:
            put("WBUY BTRS", "Whatever bonds are doing, stocks will follow", [r[0] > r[1] * 1.3, "After US bonds fell 3%% or more in 13 weeks, the S&P 500 was lower 13 weeks later %s of the time (%d separate times). Usual is %s." % (pct(r[0]), r[2], pct(r[1]))])
    ten = T["us10y"]
    r = after(ten - G.shift(ten, 13) > .6, fall)
    if r:
        put("BSOV BSTR", "Government bonds being dumped is a major warning", [r[0] > r[1] * 1.4, "After the 10-year yield jumped 0.6 points or more in 13 weeks, a fall of 10%% or more in the S&P 500 came within six months %s of the time (%d separate times). Usual is %s." % (pct(r[0]), r[2], pct(r[1]))])
    ji = X("ECONOMICS:JPIRYY")
    if ji is not None:
        r = after(ji - G.shift(ji, 26) > 1, np.where(np.isfinite(ahead(btc, 26)), ahead(btc, 26) < 0, np.nan), least=2)
        if r:
            put("JINF", "A spike in Japan's inflation ends the crypto rally", [r[0] > r[1] * 1.4, "After Japan's inflation rose a point or more in half a year, Bitcoin was lower six months later %s of the time. Usual is %s. That is only %d separate times, so it can't be called a rule." % (pct(r[0]), pct(r[1]), r[2])])
    sec = [X("AMEX:" + k) for k in ("XLK", "XLF", "XLY", "XLI", "XLB", "XLE", "XLV")]
    sec = [x for x in sec if x is not None]
    if len(sec) >= 5 and len(L.btops) >= 3:
        a = [np.median([y for x in sec for y in L.lead(x, 1, [i], 52, 13)] or [np.nan]) for i in L.btops]
        k = sum(x >= 6 for x in a)
        put("SECT", "Sector tops signal that a crypto top is months away", [k / len(a) >= .6, "The middle US sector fund had topped six weeks or more before %d of Bitcoin's %d large tops." % (k, len(a))])
    return out
