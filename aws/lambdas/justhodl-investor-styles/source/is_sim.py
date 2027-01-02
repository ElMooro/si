"""is_sim - one book per investor style, run a market day at a time. Pure, no I/O.

The same code runs the test on the past and the live books, so what is shown was decided by what was tested.  A decision is made on
a day's close and carried out at the next day's close.  Every purchase and sale pays a cost.  Money not in use earns the three-month
Treasury bill.  Nothing is borrowed: longs and shorts together never pass the money in the book."""
F0 = 1e-9
COST_STOCK = (("2000-12-31", 0.0035), ("2010-12-31", 0.0015), ("9999", 0.0008))      # a side, the 1,500 largest companies: wider than the S&P 500 members' table in strict_test
COST_FUND = (("2000-12-31", 0.0010), ("2010-12-31", 0.0005), ("9999", 0.0003))
COST_COIN = (("2017-12-31", 0.0050), ("9999", 0.0025))
BORROW = 0.005                                                                       # a year, on a fund sold short


def cost(kind, day):
    for z, x in COST_COIN if kind == "coin" else COST_FUND if kind == "fund" else COST_STOCK:
        if day <= z:
            return x


class Book:
    """positions: {t: {u units (below zero: sold short), paid, first, adds, why, meta, peak}}"""

    def __init__(self, style, keep=True):
        self.id, self.style, self.cash, self.pos, self.pend, self.trades, self.mem, self.keep = style.id, style, 1.0, {}, [], [], {}, keep
        self.nav, self.navs, self.reserve, self.start = 1.0, [], 0.0, None

    # ---- what a style may ask for
    def buy(self, t, w, rule, facts, meta=None, add=False):
        self.pend.append(["buy", t, w, rule, facts, meta or {}, add])

    def short(self, t, w, rule, facts, meta=None, add=False):
        self.pend.append(["short", t, w, rule, facts, meta or {}, add])

    def sell(self, t, rule, facts, part=1.0):
        if t in self.pos and not any(p[0] == "sell" and p[1] == t for p in self.pend):
            self.pend.append(["sell", t, part, rule, facts, {}, False])

    def held(self, t):
        return t in self.pos

    def coming(self, t):
        return any(p[1] == t and p[0] != "sell" for p in self.pend)

    def leaving(self, t):
        return any(p[1] == t and p[0] == "sell" for p in self.pend)

    def weight(self, w, i, t):
        p, s = self.pos[t], w.get(t)
        k = s.at(min(i, s.last))
        return p["u"] * s.a[k] / self.nav

    def gain(self, w, i, t):
        """the position's result so far against what was paid"""
        p, s = self.pos[t], w.get(t)
        x = p["u"] * s.a[s.at(min(i, s.last))]
        return (x / p["paid"] - 1) if p["u"] > 0 else (1 - x / p["paid"])

    def slots(self):
        """positions held and on order, less the ones on their way out"""
        return len(self.pos) + sum(1 for p in self.pend if p[0] != "sell" and p[1] not in self.pos) - sum(1 for p in self.pend if p[0] == "sell" and p[2] >= 1)

    # ---- the day
    def value(self, w, i):
        x = self.cash
        for t, p in self.pos.items():
            s = w.get(t)
            x += p["u"] * s.a[s.at(min(i, s.last))]
        return x

    def carry_out(self, w, i):
        """yesterday's decisions at today's close: sales first"""
        day, todo, self.pend = w.days[i], sorted(self.pend, key=lambda p: p[0] != "sell"), []
        nav = self.value(w, i)
        for kind, t, x, rule, facts, meta, add in todo:
            s = w.get(t)
            k = s.at(i)
            if kind == "sell":
                if t in self.pos:
                    self._close(w, i, t, x, rule, facts, s.at(min(i, s.last)))
                continue
            if k is None or not s.a[k] > 0 or (add and t not in self.pos) or (not add and t in self.pos):
                continue
            used = sum(abs(p["u"]) * w.get(q).a[w.get(q).at(min(i, w.get(q).last))] for q, p in self.pos.items())
            room = max(0.0, nav - self.reserve - used)
            amt = min(x * max(F0, nav - self.reserve), room)
            if amt < 0.3 * x * nav or amt < 0.004 * nav:                  # no room for a purchase worth making
                continue
            c = cost(w.kind(t), day)
            sign = 1 if kind == "buy" else -1
            u = sign * amt / s.a[k]
            self.cash -= sign * amt + c * amt
            p = self.pos.get(t)
            if p is None:
                p = self.pos[t] = {"u": 0.0, "paid": 0.0, "first": i, "adds": [], "rule": rule, "facts": facts, "meta": dict(meta), "px": s.c[k], "size": amt / nav, "got": 0.0, "peak": s.c[k], "cost": 0.0, "spent": 0.0}
            else:
                p["adds"].append([i, s.c[k], amt / nav, rule, facts])
                p["meta"].update(meta)
            p["u"] += u
            p["paid"] += u * s.a[k]
            p["cost"] += c * amt
            p["spent"] += amt
            p["last_px"] = s.c[k]
        self.nav = self.value(w, i)

    def _close(self, w, i, t, part, rule, facts, k):
        p, s, day = self.pos[t], w.get(t), w.days[i]
        amt = p["u"] * part * s.a[k]
        c = cost(w.kind(t), day) * abs(amt)
        self.cash += amt - c
        p["got"] += abs(amt)
        p["cost"] += c
        if part < 0.999:
            p["u"] *= 1 - part
            p["paid"] *= 1 - part
            p["cuts"] = p.get("cuts", []) + [[i, s.c[k], part, rule, facts]]
            return
        res = ((p["got"] - p["spent"]) if p["u"] > 0 else (p["spent"] - p["got"])) - p["cost"]
        row = {"t": t, "side": "long" if p["u"] > 0 else "short", "in": p["first"], "out": i, "px_in": p["px"], "px_out": s.c[k], "result": res / p["spent"], "rule_in": p["rule"],
               "facts_in": p["facts"], "rule_out": rule, "facts_out": facts, "adds": p["adds"], "size": p["size"], "meta": p["meta"]}
        self.trades.append(row if self.keep else {n: row[n] for n in ("t", "side", "in", "out", "result", "rule_out", "size")})
        del self.pos[t]
        self.style.closed(w, self, i, row)

    def step(self, w, i, month):
        """one market day: orders, interest, value, then today's decisions"""
        if self.start is None:
            self.start = i
        self.cash += self.cash * w.bill(i) / 252 - sum(-p["u"] * w.get(t).a[w.get(t).at(min(i, w.get(t).last))] for t, p in self.pos.items() if p["u"] < 0) * BORROW / 252
        self.carry_out(w, i)
        for t in [t for t in self.pos if w.get(t).last < i and not w.open_end(t)]:       # left the exchange: taken over, merged or failed
            self._close(w, i, t, 1.0, "left the exchange", {}, w.get(t).n - 1)
        self.nav = self.value(w, i)
        self.navs.append(self.nav)
        for t, p in self.pos.items():
            s = w.get(t)
            k = s.at(i)
            if k is not None:
                p["peak"] = max(p["peak"], s.c[k]) if p["u"] > 0 else min(p["peak"], s.c[k])
        self.style.daily(w, self, i)
        if month is not None:
            self.style.monthly(w, self, i, month)


class World:
    """what a style may look at. Built by is_world for the test and for the live run alike."""

    def __init__(self, days, stocks, assets, months, rows, info, bench, lines, live=False):
        self.days, self.S, self.A, self.months, self.rows, self.info, self.bench, self.lines, self.live = days, stocks, assets, months, rows, info, bench, lines, live
        self.ev = {}                                          # {"pivot" | "breakout" | "strength": {day: [(ticker, facts)]}}
        self.rank = []                                        # per month {"rs": {t: pct}, "ind": {industry: pct}, "ev": {t: pct in sector}, "magic": [t...]}
        self.market = None                                    # O'Neil's market state per day, distribution days per day

    def get(self, t):
        return self.A.get(t) or self.S[t]

    def kind(self, t):
        return "coin" if t in ("BTCUSD", "ETHUSD") else "fund" if t in self.A else "stock"

    def open_end(self, t):
        """an instrument whose file simply ends today has not left the exchange"""
        return t in self.A

    def bill(self, i):
        return self.lines["bill"][i]

    def month_of(self, i):
        """the number of the last finished month row on or before day i"""
        from bisect import bisect_right
        return bisect_right(self.months, i) - 1


def run(world, styles, i0, i1, keep=True):
    ends = {d: m for m, d in enumerate(world.months)}
    books = [Book(s, keep) for s in styles]
    for i in range(i0, i1 + 1):
        m = ends.get(i)
        for b in books:
            b.step(world, i, m)
    return books
