"""ways - how money is made with each kind of instrument, learned the only way that counts: each way written as a fixed rule, traded on
paper over JustHodl's own price history with costs, and judged twice, on 1996-2010 and on the years since.

(Khalid, 2026-12-27 17:47 UTC: "how to make money in financial markets through different instruments".)

The rules are the textbook ones, with the textbook's own settings; none was tuned here. What this system has no history for is listed
as such, not guessed. Nothing here places an order: it is a record of what a rule would have done."""
from __future__ import annotations

import numpy as np

import learn as L
import series as Q

FROM, SPLIT = "1996-01-02", 2011
COST = {"stocks": .0003, "sectors": .0005, "bonds": .0004, "commodities": .0008, "currencies": .0005, "crypto": .0020, "options": .0}      # of what is traded, each time
WORKS, SAFER, HINT, NO, SHORT = "works", "safer", "hint", "no", "short"


class Book:
    """closes of every market on the S&P 500's trading days, each known at that day's close."""

    def __init__(self, P):
        t = np.array([Q.dn(d) for d, _ in P["px"]["SPY"]], dtype=np.int64)
        self.t = t[t >= Q.dn(FROM) - 800]
        self.yr = L.years(self.t)
        self.on = self.t >= Q.dn(FROM)
        self.c, self.r, self.P = {}, {}, P
        for a, p in P["px"].items():
            c = Q.Series(a, "", "", "", p).at(self.t, 12)
            self.c[a] = c
            r = np.full(len(c), np.nan)
            r[1:] = c[1:] / c[:-1] - 1
            self.r[a] = r
        bill = P["ser"]["fred:DTB3"].at(self.t, 30) / 100
        self.bill = np.where(np.isfinite(bill), bill, 0) * np.append(0, np.diff(self.t)) / 365
        m = np.array([Q.ds(x)[:7] for x in self.t])
        self.last = np.append(m[1:] != m[:-1], False)                  # last trading day of a finished month
        self.month = np.array([int(x[5:7]) for x in m])
        k, day = 0, np.zeros(len(m), int)
        for i in range(len(m)):
            k = k + 1 if i and m[i] == m[i - 1] else 1
            day[i] = k
        self.day = day

    def ser(self, sid, stale=40):
        s = self.P["ser"].get(sid)
        return np.full(len(self.t), np.nan) if s is None else s.at(self.t, stale)

    def mean(self, x, n):
        ok = np.isfinite(x)
        c, k = np.append(0, np.cumsum(np.where(ok, x, 0))), np.append(0, np.cumsum(ok))
        out = np.full(len(x), np.nan)
        out[n - 1:] = np.where(k[n:] - k[:-n] >= .9 * n, (c[n:] - c[:-n]) / np.maximum(k[n:] - k[:-n], 1), np.nan)
        return out

    def back(self, a, n, skip=0):
        c, out = self.c[a], np.full(len(self.t), np.nan)
        out[n:] = c[n - skip:len(c) - skip] / c[:-n] - 1 if skip else c[n:] / c[:-n] - 1
        return out

    def vol(self, a, n=21):
        return np.sqrt(self.mean(self.r[a] ** 2, n) * 252)

    def monthly(self, w):
        """a choice made at a month's last close is held until the next one."""
        out, cur = np.full(len(w), np.nan), np.nan
        for i in range(len(w)):
            if self.last[i]:
                cur = w[i]
            out[i] = cur
        return out


def flag(c, ok):
    return np.where(ok, c.astype(float), np.nan)


def _above(b, a, n, m=True):
    s = b.mean(b.c[a], n)
    w = flag(b.c[a] > s, np.isfinite(s))
    return b.monthly(w) if m else w


def top(b, ids, score, n):
    """equal parts of the n best scores at each month's end."""
    S = np.stack([score(a) for a in ids])
    W = np.full(S.shape, np.nan)
    for i in np.flatnonzero(b.last):
        ok = np.flatnonzero(np.isfinite(S[:, i]))
        if len(ok) >= n + 2:
            W[:, i] = 0
            W[ok[np.argsort(-S[ok, i], kind="mergesort")[:n]], i] = 1 / n
    for i in range(1, S.shape[1]):
        if not b.last[i] and np.isfinite(W[:, i - 1]).any():
            W[:, i] = W[:, i - 1]
    return {a: W[j] for j, a in enumerate(ids)}


SECTORS = ["XLK", "XLF", "XLV", "XLY", "XLP", "XLI", "XLE", "XLU", "XLB"]
GOODS = ["GOLD", "SILVER", "COPPER", "OIL", "NATGAS"]


def ways(b):
    """[(id, instrument, name, how it makes money, weights {market: weight a day}, what it is measured against {market: weight} or None for cash)]"""
    one = lambda w, a: {a: w}  # noqa: E731
    hold = lambda *x: {a: 1 / len(x) for a in x}  # noqa: E731
    v = b.vol("SPY")
    out = [
        ("stocks_trend", "stocks", "Own the S&P 500 only above its 10-month average", "Long falls start below the average, so standing aside skips part of them.", one(_above(b, "SPY", 210), "SPY"), hold("SPY")),
        ("stocks_steady", "stocks", "Own less of the S&P 500 when it swings more", "Return doesn't rise with swings, so a steady dose of risk earns more for the same danger.", one(np.clip(.15 / np.append(np.nan, v[:-1]), 0, 1.5), "SPY"), hold("SPY")),
        ("stocks_turn", "stocks", "Own the S&P 500 only around the turn of the month", "Pay and pension money arrives then: the last trading day and the first three.", one(flag(b.last | (b.day <= 2), np.ones(len(b.t), bool)), "SPY"), hold("SPY")),
        ("stocks_winter", "stocks", "Own the S&P 500 only from November to April", "Summers have paid less than winters.", one(b.monthly(flag(np.isin(b.month, (10, 11, 12, 1, 2, 3)), np.ones(len(b.t), bool))), "SPY"), hold("SPY")),
        ("stocks_dip", "stocks", "Buy the S&P 500 after a 5% fall in a week, hold a month", "Sellers in a hurry push prices too low.", one(_held(b.back("SPY", 5) <= -.05, 21), "SPY"), hold("SPY")),
        ("stocks_calmcurve", "options", "Own the S&P 500 only while the VIX is below the 3-month VIX", "When near fear costs more than later fear, trouble is already here.", one(flag(b.ser("gap:vix_term") < 0, np.isfinite(b.ser("gap:vix_term"))), "SPY"), hold("SPY")),
        ("sectors_momentum", "sectors", "Own the three sectors that rose most over a year", "Money follows winners slowly.", top(b, SECTORS, lambda a: b.back(a, 252, 21), 3), hold(*SECTORS)),
        ("sectors_calm", "sectors", "Own the three calmest sectors", "Dull shares are left cheap by people chasing big gains.", top(b, SECTORS, lambda a: -b.vol(a, 252), 3), hold(*SECTORS)),
        ("funds_rotation", "ETFs", "Own whichever rose most over a year: US stocks, world stocks, bonds or gold", "Trends between asset classes last for months.", top(b, ["SPY", "EFA", "EEM", "IEF", "GOLD"], lambda a: b.back(a, 252, 21), 1), hold("SPY", "EFA", "EEM", "IEF", "GOLD")),
        ("funds_balance", "ETFs", "Stocks, bonds and gold, sized so each risks the same", "They rarely fall together, so the mix falls less than its parts.", _parity(b, ["SPY", "IEF", "GOLD"]), hold("SPY")),
        ("bonds_trend", "bonds", "Own long Treasuries only above their 10-month average", "Rate cycles run for years.", one(_above(b, "TLT", 210), "TLT"), hold("TLT")),
        ("bonds_steep", "bonds", "Own 7-10 year Treasuries only while they yield 1 point more than bills", "The extra yield is pay for waiting.", one(b.monthly(flag(b.ser("gap:10y3m") > 1, np.isfinite(b.ser("gap:10y3m")))), "IEF"), hold("IEF")),
        ("credit_trend", "bonds", "Own high yield bonds only while their spread is below its one-year average", "Lenders pull back together, and slowly.", one(b.monthly(flag(b.ser("ice:BAMLH0A0HYM2") < b.mean(b.ser("ice:BAMLH0A0HYM2"), 252), np.isfinite(b.mean(b.ser("ice:BAMLH0A0HYM2"), 252)))), "HYG"), hold("HYG")),
        ("dollar_trend", "currencies", "Follow the dollar: long above its 10-month average, short below", "Interest rate gaps move currencies for years.", one(2 * _above(b, "DXY", 210) - 1, "DXY"), None),
        ("gold_trend", "commodities", "Own gold only above its 10-month average", "Gold moves in long waves.", one(_above(b, "GOLD", 210), "GOLD"), hold("GOLD")),
        ("goods_trend", "commodities", "Gold, silver, copper, oil and gas: long the rising ones, short the falling ones", "Mines and wells answer prices slowly, so shortages and gluts last.", {a: b.monthly(np.sign(b.back(a, 252))) / len(GOODS) for a in GOODS}, None),
        ("oil_trend", "commodities", "Own oil only above its 10-month average", "Gluts end slowly.", one(_above(b, "OIL", 210), "OIL"), hold("OIL")),
        ("bitcoin_trend", "crypto", "Own Bitcoin only above its 20-week average", "Crowds come and go together.", one(_above(b, "BTC", 100, False), "BTC"), hold("BTC")),
        ("coins_strong", "crypto", "Own whichever of Bitcoin and Ether rose more over three months", "The leading coin tends to keep leading.", _pair(b, "BTC", "ETH", 63), hold("BTC", "ETH"))]
    return out


def _held(sig, n):
    out, left = np.zeros(len(sig)), 0
    for i, s in enumerate(sig):
        left = n if s else max(0, left - 1)
        out[i] = float(left > 0)
    return out


def _parity(b, ids):
    V = np.stack([np.append(np.nan, b.vol(a, 63)[:-1]) for a in ids])
    w = (1 / V) / (1 / V).sum(0)
    return {a: b.monthly(w[j]) for j, a in enumerate(ids)}


def _pair(b, x, y, n):
    d = b.back(x, n) - b.back(y, n)
    w = b.monthly(flag(d > 0, np.isfinite(d)))
    return {x: w, y: 1 - w}


def run(b, weights, cost):
    """daily return over bills of holding `weights` from each close to the next, after costs. nan until every part has a history."""
    n = len(b.t)
    tot, ok, turn = np.zeros(n), np.ones(n, bool), np.zeros(n)
    for a, w in weights.items():
        w = np.full(n, float(w)) if np.isscalar(w) else np.asarray(w, float)
        p = np.append(np.nan, w[:-1])                                     # yesterday's choice earns today's move
        ok &= np.isfinite(p) & np.isfinite(b.r[a])
        q = np.nan_to_num(p)
        tot += q * np.nan_to_num(b.r[a]) - q * b.bill
        turn += np.abs(np.diff(q, prepend=q[0]))
    return np.where(ok & b.on, tot - cost * turn, np.nan)


def insurance(b):
    """selling S&P 500 insurance for a month: paid the VIX's guess of the swings, paying out what the swings turned out to be, sized to
    a fifth of the money. Worked out from the VIX, not from option prices, so real fills would earn less."""
    vix, r = b.ser("fred:VIXCLS", 12) / 100, np.nan_to_num(b.r["SPY"])
    k, n = np.append(vix[1:], np.nan), len(b.t)                             # the VIX of the day itself: its reading is published a day later
    out = np.full(n, np.nan)
    for j in range(22, n):
        w = k[j - 21:j]                                                     # the 21 policies still running, one sold each day
        w = w[np.isfinite(w)]
        if len(w) > 15:
            out[j] = float(np.mean((w ** 2 / 252 - r[j] ** 2) * 12 / (2 * w))) * .2
    return np.where(b.on, out, np.nan)


def stats(x):
    x = x[np.isfinite(x)]
    if len(x) < 400:
        return None
    c = np.cumprod(1 + x)
    sd = x.std() * np.sqrt(252)
    return {"y": float(c[-1] ** (252 / len(x)) - 1), "sd": float(sd), "sharpe": float(x.mean() * 252 / max(sd, 1e-9)), "worst": float((c / np.maximum.accumulate(np.append(1, c))[1:] - 1).min()), "years": round(len(x) / 252, 1)}


def judge(b, x, ref, tries):
    """(verdict, {early, late: both sides}, chance the late lead is luck). Against cash when ref is None."""
    out = {}
    z = np.zeros(len(x)) if ref is None else ref
    both = np.isfinite(x) & np.isfinite(z)
    for lab, m in (("early", b.yr < SPLIT), ("late", b.yr >= SPLIT)):
        a, r = np.where(both & m, x, np.nan), np.where(both & m, z, np.nan)
        out[lab] = {"way": stats(a), "ref": None if ref is None else stats(r)}
    e, l = out["early"], out["late"]
    if not l["way"]:
        return SHORT, out, None
    lead = lambda p: p["way"]["sharpe"] - (p["ref"]["sharpe"] if p["ref"] else 0) if p["way"] else None  # noqa: E731
    m = both & (b.yr >= SPLIT)
    g = x[m] if ref is None else x[m] * (z[m].std() / max(x[m].std(), 1e-12)) - z[m]              # brought to the same swings before comparing
    luck = L.boot(g, 42)
    a, c = lead(e), lead(l)
    if a is None:
        return (HINT if c > 0 and luck is not None and luck < .05 else SHORT if c > 0 else NO), out, luck
    if a > 0 and c > 0 and luck is not None and luck < .05 / tries:
        return WORKS, out, luck
    if ref is not None and all(p["way"]["worst"] > .75 * p["ref"]["worst"] for p in (e, l)) and a > -.05 and c > -.05:
        return SAFER, out, luck
    return (HINT if a > 0 and c > 0 else NO), out, luck


CANT = [("Options on single stocks and covered calls", "options", "no history of option prices in the system"), ("Selling puts, spreads and same-day options", "options", "no history of option prices in the system"),
        ("Betting on mergers going through", "stocks", "the deal history in the system starts too late to judge"), ("New listings", "stocks", "nobody can say afterwards who would have been given shares"),
        ("Currency carry with emerging markets", "currencies", "no history of what it costs to borrow each currency overnight"), ("Lending coins and staking", "crypto", "the danger is the borrower failing, and prices don't show it"),
        ("Municipal bonds and closed-end fund discounts", "bonds", "no history of discounts in the system")]


def learn(P):
    """every way, tested today -> list for the page."""
    b = Book(P)
    W = ways(b)
    n, out = len(W) + 1, []

    def add(wid, kind, name, how, x, ref, now, note=None):
        v, st, luck = judge(b, x, ref, n)
        r4 = lambda s: None if not s else {k: round(a, 4) for k, a in s.items()}  # noqa: E731
        ok = np.flatnonzero(np.isfinite(x))
        out.append({"id": wid, "kind": kind, "name": name, "how": how, "verdict": v, "luck": None if luck is None else round(luck, 4), "early": {k: r4(s) for k, s in st["early"].items()}, "late": {k: r4(s) for k, s in st["late"].items()},
                    "from": Q.ds(b.t[ok[0]]) if len(ok) else None, "now": now, "cash": ref is None, "last_year": r4_year(x), "note": note})
    for wid, kind, name, how, w, ref in W:
        c = COST.get({"ETFs": "sectors"}.get(kind, kind), .0005)
        now = [[a, round(float(z[-1]), 3)] for a, z in w.items() if np.isfinite(z[-1]) and abs(z[-1]) > .001]
        add(wid, kind, name, how, run(b, w, c), None if ref is None else run(b, ref, 0), sorted(now, key=lambda z: -abs(z[1])))
    add("options_insurance", "options", "Sell S&P 500 insurance for a month", "People pay more for protection than falls have cost, most of the time; when they don't, the loss is large.", insurance(b), None, [["SPY insurance", -1.0]], "worked out from the VIX, not from option prices; real fills would earn less")
    order = {WORKS: 0, SAFER: 1, HINT: 2, SHORT: 3, NO: 4}
    return sorted(out, key=lambda r: (order[r["verdict"]], -(r["late"]["way"] or {"sharpe": -9})["sharpe"]))


def r4_year(x):
    y = x[np.isfinite(x)][-252:]
    return round(float(np.prod(1 + y) - 1), 4) if len(y) == 252 else None
