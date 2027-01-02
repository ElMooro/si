"""The sums: what the Fed's holdings say it is doing, the signs that came before QE and QT, and how each did. Pure: no network, no clock.

Every sign is a plain rule with a round number, set once and for all. It is read with what had been published by that day (the lag is in SIGNS). With
four QE programs and Twist in all of history nothing is fitted to them; each sign is counted instead: how often it came first, and how often it cried
wolf. A sign stays lit for six months after it was last true, because the Fed has taken weeks to months to act on what it saw."""
import bisect
import datetime as dt
import math
from collections import deque

import qq_facts as F

HOLD, YEAR, GAP = 126, 252, 60           # trading days: a sign stays lit half a year, a start counts for a year, two lights closer than a quarter are one
DUMP_DAYS, DUMP_Z = 40, 1.5              # Khalid's sign: eight weeks, one and a half times a normal eight-week move
RATE_LOW, INFL_LOW = 1.25, 2.25


def day(s):
    return dt.date.fromisoformat(s)


def shift(s, n):
    return (day(s) + dt.timedelta(days=n)).isoformat()


# ------------------------------------------------------------------ lines on one calendar --------------------------------------------
def lay(rows, cal, lag=0, most=15):
    """what had been published by each day of cal: the newest figure at least `lag` days old, None when it is older than `most` days more"""
    k, out, j = sorted(rows), [], -1
    for c in cal:
        q = shift(c, -lag) if lag else c
        while j + 1 < len(k) and k[j + 1] <= q:
            j += 1
        out.append(rows[k[j]] if j >= 0 and (day(q) - day(k[j])).days <= most else None)
    return out


def edge(x, w, sign):
    """the highest (sign 1) or lowest (-1) of the last w days, today included"""
    q, out, seen = deque(), [], 0
    for i, v in enumerate(x):
        if v is not None:
            seen += 1
            while q and sign * x[q[-1]] <= sign * v:
                q.pop()
            q.append(i)
        while q and q[0] < i - w:
            q.popleft()
        out.append(x[q[0]] if q and seen > w * .4 else None)
    return out


def middle(x, w):
    s, q, out = [], deque(), []
    for v in x:
        q.append(v)
        if v is not None:
            bisect.insort(s, v)
        if len(q) > w:
            o = q.popleft()
            if o is not None:
                s.pop(bisect.bisect_left(s, o))
        out.append(s[len(s) // 2] if len(s) > w * .4 else None)
    return out


def count(x, w):
    """how many of the last w readings were true"""
    out, n, k = [], 0, 0
    for i, v in enumerate(x):
        n, k = n + bool(v), k + (v is not None)
        if i >= w:
            n, k = n - bool(x[i - w]), k - (x[i - w] is not None)
        out.append(n if k > w * .6 else None)
    return out


def rule(f, *xs):
    return [None if any(v is None for v in t) else bool(f(*t)) for t in zip(*xs)]


def minus(a, b):
    return [None if p is None or q is None else p - q for p, q in zip(a, b)]


def back(x, n):
    return [None] * n + x[:-n]


def spells(x, gap=GAP):
    out = []
    for i, v in enumerate(x):
        if v:
            if out and i - out[-1][1] <= gap:
                out[-1][1] = i
            else:
                out.append([i, i])
    return out


def held(x, n=HOLD):
    """lit for n days after it was last true; None before the series starts"""
    out, last, seen = [], -10 ** 9, False
    for i, v in enumerate(x):
        seen = seen or v is not None
        if v:
            last = i
        out.append(i - last <= n if seen else None)
    return out


# ------------------------------------------------------------------ the 30-year yield ------------------------------------------------
def long_yield(y30, y20):
    """the 30-year Treasury yield; the 20-year stands in before 1977 and while no 30-year was sold (March 2002 to early 2006)"""
    a, b = max(d for d in y30 if d < "2002-03"), min(d for d in y30 if d > "2003")
    out = {d: v for d, v in y20.items() if d < min(y30) or a < d < b}
    out.update(y30)
    return out, (min(y30), a, b)


def dumps(y, w=DUMP_DAYS, look=1260):
    """each day's eight-week change, how many normal eight-week moves that is, and the normal move, taken from the five years before those eight weeks"""
    d = sorted(y)
    v = [y[x] for x in d]
    s = [0.0]
    for i in range(len(v)):
        s.append(s[-1] + (v[i] - v[i - 1]) ** 2 if i else 0.0)
    ch, z, nm = {}, {}, {}
    for i in range(w + look // 2, len(v)):
        a, b = max(1, i - w - look), i - w + 1
        sd = math.sqrt((s[b] - s[a]) / (b - a) * w)
        ch[d[i]], z[d[i]], nm[d[i]] = v[i] - v[i - w], (v[i] - v[i - w]) / sd if sd else 0.0, sd
    return ch, z, nm


# ------------------------------------------------------------------ what the holdings say --------------------------------------------
LONG = ("WSHONBNL", "WSHONBIIL", "WSHOMCB", "WSHOFADSL")


def holdings(got):
    """weekly, billions: [(day, {bills, notes, tips, mbs, agency, all, total})]; total = everything on the Fed's books"""
    k = {"bills": ("WSHOBL",), "notes": ("WSHONBNL",), "tips": ("WSHONBIIL", "WSHOICL"), "mbs": ("WSHOMCB",), "agency": ("WSHOFADSL",), "all": ("WSHOSHO",), "total": ("WALCL",)}
    days = sorted(got["WSHOSHO"])
    return [(d, {n: round(sum(got[s].get(d, 0) for s in ss) / 1000, 3) for n, ss in k.items()}) for d in days]


def state(rows, i, reserve=False):
    """what 13 weeks of holdings say, per month: long bonds growing = QE, everything shrinking = QT, only bills growing = reserve purchases"""
    if i < 13:
        return None, None, None
    (_, n), (_, o) = rows[i], rows[i - 13]
    m = 13 / 4.345
    long = (sum(n[k] - o[k] for k in ("notes", "tips", "mbs", "agency"))) / m
    alls = (n["all"] - o["all"]) / m
    if long >= 20:
        k = "QE"
    elif alls <= -8:
        k = "QT"
    elif reserve or (alls >= 8 and n["bills"] - o["bills"] >= 20):
        k = "RES"
    else:
        k = "STEADY"
    return k, long, alls


def phase(d):
    """the program of a day, from the Fed's own dates"""
    for p in reversed(F.PROGRAMS):
        if p["a"] <= d and (p["b"] is None or d <= p["b"]):
            return p["k"], p
    return "STEADY", None


# ------------------------------------------------------------------ the signs ---------------------------------------------------------
# id: (group, name, rule in words, unit, decimals)
SIGNS = {
    "y30": ("yours", "30-year yield dumping hard", "Down over eight weeks by at least one and a half normal eight-week moves", "pts", 2),
    "rate": ("room", "The Fed's rate near zero", "Top of the Fed's range at 1.25% or lower: no room left to cut", "%", 2),
    "infl": ("room", "Inflation low enough", "Core PCE inflation at 2.25% or lower", "%", 1),
    "vix": ("market", "VIX at 30 or more", "Fear in S&P 500 options", "", 1),
    "spx": ("market", "S&P 500 down 10%", "At least 10% under its high of a year", "%", 1),
    "banks": ("market", "Bank stocks down 20%", "KBW bank index at least 20% under its high of a year", "%", 1),
    "hy": ("market", "Junk bond spread jumping", "Up 1.5 points or more from its low of six months", "pts", 2),
    "ccc": ("market", "CCC spread jumping", "Up 3 points or more from its low of six months", "pts", 2),
    "ig": ("market", "Company bond spread jumping", "Up half a point or more from its low of six months", "pts", 2),
    "move": ("market", "Treasury market shaking (MOVE)", "At least 1.4 times its middle of a year", "x", 2),
    "mtg": ("market", "Mortgage rates pulling away", "30-year mortgage over the 10-year yield, up 0.4 points from its low of six months", "pts", 2),
    "auct": ("market", "Weak long Treasury auctions", "Bids at the last six 10- and 30-year auctions 10% under their usual", "%", 1),
    "be": ("economy", "Inflation expectations sliding", "10-year breakeven down 0.4 points or more from its high of six months", "pts", 2),
    "claims": ("economy", "Jobless claims climbing", "Four-week average 10% or more over its low of a year", "%", 1),
    "sahm": ("economy", "Sahm recession rule", "Unemployment half a point over its low of a year", "pts", 2),
    "cut": ("fed", "The Fed already cutting", "Rate lower than six months ago", "pts", 2),
    "tone": ("fed", "Fed speeches turning soft", "Tone of Fed speeches over three months at -0.25 or lower", "", 2),
    "repo": ("cash", "Repo over the Fed's range", "Overnight repo above the top of the range on 3 of the last 20 days", "days", 0),
    "res": ("cash", "Bank reserves running low", "Under 12% of all bank assets", "%", 1),
    "rrp": ("cash", "Reverse repo drained", "Under $100B parked at the Fed: the cushion is gone", "$bn", 0),
    "tga": ("cash", "Treasury pulling in cash", "Its account at the Fed up $200B or more in 13 weeks", "$bn", 0),
    "srf": ("cash", "Banks using the Fed's repo", "$10B or more out on loan", "$bn", 1),
    "win": ("cash", "Discount window filling", "Up $5B and doubled within 13 weeks", "$bn", 1),
    "swap": ("cash", "Dollar swap lines in use", "$10B or more lent to central banks abroad", "$bn", 1)}
MARKET = ("vix", "spx", "banks", "hy", "ccc", "ig", "move")
CASH = ("repo", "res", "rrp", "srf")      # three of these four lit = banks are running short of cash


def yoy(m):
    k = sorted(m)
    return {k[i]: 100 * (m[k[i]] / m[k[i - 12]] - 1) for i in range(12, len(k))}


def four(w):
    k = sorted(w)
    return {k[i]: sum(w[k[j]] for j in range(i - 3, i + 1)) / 4 for i in range(3, len(k))}


def covers(a):
    """bids at 10- and 30-year auctions: the last six against the 24 before, per cent"""
    b = a["buckets"]
    want = {i for i, n in enumerate(b) if n in ("10-Year", "30-Year")}
    c, by = a["cols"], {}
    for d, k, q, v in zip(c["d"], c["b"], c["k"], c["cov"]):
        if k in want and q == "C" and v:
            by.setdefault(d, []).append(v)
    k = sorted(by)
    v = [sum(by[x]) / len(by[x]) for x in k]
    return {k[i]: 100 * ((sum(v[i - 5:i + 1]) / 6) / (sum(v[i - 29:i - 5]) / 24) - 1) for i in range(29, len(k))}


def read(got):
    """every sign on the trading days since 1970: {id: {"x": value, "on": [True / False / None]}}"""
    cal = sorted(got["spx"])
    L = lambda k, lag=0, most=15, r=None: lay(r if r is not None else got.get(k) or {}, cal, lag, most)  # noqa: E731
    y, cut = long_yield(got["DGS30"], got["DGS20"])
    if got.get("y30now"):                                              # the newest close, a day before the Treasury's own file is on FRED
        q = max(y)
        y.update({d: v for d, v in got["y30now"].items() if d > q and abs(v - y[q]) < 1})
    ch, z, nm = dumps(y)
    S = {}
    add = lambda k, x, on: S.__setitem__(k, {"x": x, "on": on})  # noqa: E731
    ZZ, CH = L("", 0, 7, z), L("", 0, 7, ch)
    add("y30", CH, rule(lambda a: a <= -DUMP_Z, ZZ))
    top, low = {**got["DFEDTAR"], **got["DFEDTARU"]}, {**got["DFEDTAR"], **got["DFEDTARL"]}
    T, B = L("", 0, 20, top), L("", 0, 20, low)
    add("rate", T, rule(lambda a: a <= RATE_LOW, T))
    P = L("", 58, 75, yoy(got["PCEPILFE"]))
    add("infl", P, rule(lambda a: a <= INFL_LOW, P))
    vix = L("VIXCLS")
    add("vix", vix, rule(lambda a: a >= 30, vix))
    for k, lim in (("spx", -10), ("banks", -20)):
        x = L(k)
        dd = [None if a is None or b is None else 100 * (a / b - 1) for a, b in zip(x, edge(x, YEAR, 1))]
        add(k, dd, rule(lambda a, lim=lim: a <= lim, dd))
    for k, lim in (("hy", 1.5), ("ccc", 3), ("ig", .5)):
        x = L(k, 1)
        u = minus(x, edge(x, HOLD, -1))
        add(k, u, rule(lambda a, lim=lim: a >= lim, u))
    x = L("move")
    u = [None if a is None or not b else a / b for a, b in zip(x, middle(x, YEAR))]
    add("move", u, rule(lambda a: a >= 1.4, u))
    x = minus(L("MORTGAGE30US", 0, 10), L("DGS10"))
    u = minus(x, edge(x, HOLD, -1))
    add("mtg", u, rule(lambda a: a >= .4, u))
    u = L("", 0, 75, covers(got["auctions"])) if got.get("auctions") else [None] * len(cal)
    add("auct", u, rule(lambda a: a <= -10, u))
    x = L("T10YIE")
    u = minus(x, edge(x, HOLD, 1))
    add("be", u, rule(lambda a: a <= -.4, u))
    x = L("", 5, 14, four(got["ICSA"]))
    u = [None if a is None or b is None else 100 * (a / b - 1) for a, b in zip(x, edge(x, YEAR, -1))]
    add("claims", u, rule(lambda a: a >= 10, u))
    x = L("SAHMREALTIME", 35, 75)
    add("sahm", x, rule(lambda a: a >= .5, x))
    u = minus(T, edge(T, HOLD, 1))
    add("cut", u, rule(lambda a: a <= -.2, u))
    tone = {}
    if got.get("tone"):
        m0, v = got["tone"]["hist"]["FED"]
        y0 = int(m0[:4]) * 12 + int(m0[5:7]) - 1
        for i in range(2, len(v)):
            w = [q for q in v[i - 2:i + 1] if q is not None]
            if w:
                tone["%d-%02d-28" % ((y0 + i) // 12, (y0 + i) % 12 + 1)] = sum(w) / len(w)
    x = L("", 10, 100, tone)
    add("tone", x, rule(lambda a: a <= -.25, x))
    gc, first = got.get("gc") or {"dates": [], "values": []}, min(got["SOFR"])
    repo = {d: v for d, v in zip(gc["dates"], gc["values"]) if v is not None and d < first}
    repo.update(got["SOFR"])
    over = rule(lambda a, b: a > b, L("", 1, 7, repo), T)
    n20 = count(over, 20)
    add("repo", n20, rule(lambda a: a >= 3, n20))
    res, bank = L("WRESBAL", 1, 14), L("TLAACBW027SBOG", 9, 20)
    u = [None if a is None or b is None or c < "2009-06" else a / 10 / b for c, a, b in zip(cal, res, bank)]
    add("res", u, rule(lambda a: a < 12, u))
    x = [v if c >= "2014-06" else None for c, v in zip(cal, L("RRPONTSYD", 0, 7))]
    add("rrp", x, rule(lambda a: a < 100, x))
    x = [None if v is None else v / 1000 for v in L("WTREGEN", 1, 14)]
    u = minus(x, back(x, 65))
    add("tga", u, rule(lambda a: a >= 200, u))
    h = got.get("buyhist") or {"d": [], "repo": []}
    x = L("", 0, 14, {d: v for d, v in zip(h["d"], h["repo"]) if v is not None and d >= "2009-06"})
    add("srf", x, rule(lambda a: a >= 10, x))
    x = [None if v is None else v / 1000 for v in L("WLCFLPCL", 1, 14)]
    m = edge(x, 65, -1)
    add("win", x, rule(lambda a, b: a - b >= 5 and a >= 2 * b, x, m))
    x = [None if v is None else v / 1000 for v in L("SWPT", 1, 14)]
    add("swap", x, rule(lambda a: a >= 10, x))
    for k in S:
        S[k]["lit"] = held(S[k]["on"]) if k not in ("rate", "infl", "res", "rrp") else S[k]["on"]     # a level holds only while it holds
    return cal, S, {"y": y, "z": z, "ch": ch, "nm": nm, "cut": cut, "top": T, "un": L("UNRATE", 35, 75), "zz": ZZ}


# ------------------------------------------------------------------ the test ------------------------------------------------------------
class Test:
    def __init__(self, cal):
        self.cal, self.n = cal, len(cal)
        self.at = lambda d: bisect.bisect_left(cal, d)
        self.qe = [(self.at(p["a"]), self.at(p["b"]) if p["b"] else self.n) for p in F.PROGRAMS if p["k"] == "QE"]
        self.starts = [(n, self.at(d), k) for n, d, k in F.STARTS]
        self.busy = [False] * self.n                                      # QE is already running: no sign can announce it
        for a, b in self.qe:
            for i in range(a, min(b + 1, self.n)):
                self.busy[i] = True

    def next(self, i, kinds, h=YEAR):
        return next(((n, a) for n, a, k in sorted(self.starts, key=lambda q: q[1]) if k in kinds and 0 < a - i <= h), None)

    def days(self, x, since="2008-01-01"):
        """days that count: after 2008 began, no QE running, the year after is over (or a start already came)"""
        return [i for i in range(self.at(since), self.n) if not self.busy[i] and x[i] is not None and (i + YEAR < self.n or self.next(i, ("QE",)))]

    def share(self, lit, on=True, kinds=("QE",)):
        q = [i for i in self.days(lit) if lit[i] == on]
        return (len(q), round(100 * sum(1 for i in q if self.next(i, kinds)) / len(q)) if q else None)

    def early(self, x, a, far=HOLD):
        """weeks from the light that was on, or had been within six months, to the start. None = no data, 0 = it stayed dark"""
        if sum(1 for v in x[max(0, a - YEAR):a] if v is not None) < 60:
            return None
        s = [p for p in spells(x[:a]) if p[1] >= a - far]
        return max(1, round((a - s[-1][0]) / 5)) if s else 0

    def lights(self, x, since="2008-01-01"):
        """every fresh light with no QE running, and what came within a year"""
        out = []
        for a, b in spells(x):
            if self.cal[a] < since or self.busy[a]:
                continue
            q, r = self.next(a, ("QE", "TW")), self.next(a, ("RES",))
            out.append({"a": self.cal[a], "b": self.cal[b], "to": (q or r or (None,))[0], "kind": "QE" if q else "RES" if r else "open" if a + YEAR >= self.n else "none", "wk": round(((q or r)[1] - a) / 5) if q or r else None})
        return out

    def grade(self, k, s):
        lit, st = s["lit"], [(n, self.early(s["on"], a), kd) for n, a, kd in self.starts]
        base = self.days(lit)
        n1, p1 = self.share(lit)
        n0, p0 = self.share(lit, False)
        allp = round(100 * sum(1 for i in base if self.next(i, ("QE",))) / len(base)) if base else None
        q = [v for _, v, kd in st if kd != "RES" and v is not None]
        r = [v for _, v, kd in st if kd == "RES" and v is not None]
        li = self.lights(s["on"])
        led, led2, none = (sum(1 for z in li if z["kind"] == w) for w in ("QE", "RES", "none"))
        hit, hit2 = sum(1 for v in q if v), sum(1 for v in r if v)
        if k in CASH and len(r) >= 2 and hit2 >= 2:
            v = "cash"                                                    # it comes before reserve purchases
        elif len(q) >= 3 and hit >= 3 and p1 is not None and allp is not None and p1 >= allp + 10:
            v = "helps"
        elif len(q) >= 3 and hit >= 3:
            v = "always"
        elif len(q) < 3:
            v = "few"
        else:
            v = "no"
        return {"weeks": {n: w for n, w, _ in st}, "hit": hit, "of": len(q), "hit_res": hit2, "of_res": len(r), "lit_days": n1, "p_lit": p1, "p_dark": p0, "p_any": allp, "fresh": len(li), "led": led, "led_res": led2, "false": none, "w": v}


LEVELS = ("Not in sight", "First signs", "QE likely")


def levels(S):
    """day by day. 2: the 30-year yield dumped within six months and inflation is low. 1: it dumped but inflation is too high for QE, or inflation is
    low and three of the seven market signs are lit. 0: neither"""
    out = []
    for i, y in enumerate(S["y30"]["lit"]):
        low = S["infl"]["on"][i]
        m = sum(bool(S[k]["lit"][i]) for k in MARKET)
        out.append(None if y is None or low is None else 2 if y and low else 1 if y or (low and m >= 3) else 0)
    return out


def level_test(T, lv):
    """of the days at each level since 2008 with no QE running, how many had a QE start within a year"""
    days = T.days(lv)
    rows = []
    for v in (0, 1, 2):
        q = [i for i in days if lv[i] == v]
        rows.append({"v": v, "days": len(q), "qe": round(100 * sum(1 for i in q if T.next(i, ("QE",))) / len(q)) if q else None, "res": round(100 * sum(1 for i in q if T.next(i, ("RES",))) / len(q)) if q else None})
    return rows


def luck(T, lit, draws=1000):
    """how often the same lights, moved to random dates, would have done as well, per cent"""
    import random
    days, a = T.days(lit), T.at("2008-01-01")
    w, good, rnd = [bool(v) for v in lit[a:]], {i for i in T.days(lit) if T.next(i, ("QE",))}, random.Random(7)
    q = [i for i in days if lit[i]]
    real, more = sum(i in good for i in q) / len(q), 0
    for _ in range(draws):
        k = rnd.randrange(60, len(w) - 60)
        q = [i for i in days if w[(i - a + k) % len(w)]]
        more += bool(q) and sum(i in good for i in q) / len(q) >= real
    return round(100 * more / draws, 1)


def old_cuts(got, cal, on, since=None, until="2007-12-31"):
    """before QE existed: after each dump, did the Fed's rate stand at least a quarter point lower half a year later? and on any day at all"""
    pol = lay({**{d: v for d, v in got["DFF"].items() if d < "1982-09-27"}, **got["DFEDTAR"], **got["DFEDTARU"]}, cal, 0, 20)

    def cut(i):
        a, b = [q for q in pol[max(0, i - 10):i + 1] if q is not None], [q for q in pol[i + 116:i + 127] if q is not None]
        return None if not a or not b else sum(b) / len(b) <= sum(a) / len(a) - .25
    e = bisect.bisect_left(cal, until)
    d = [a for a, _ in spells(on) if a < e]
    al = [x for x in (cut(i) for i in range(20, e)) if x is not None]
    return {"n": len(d), "cut": sum(bool(cut(i)) for i in d), "any": round(100 * sum(al) / len(al)), "from": cal[d[0]][:4], "rows": [[cal[i], bool(cut(i))] for i in d]}
