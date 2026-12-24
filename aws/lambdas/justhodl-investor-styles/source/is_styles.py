"""is_styles - thirteen famous investors' published rules as code. Pure, no I/O.

Each class is a STYLE taken from what the investor wrote or said; none of it is the investor's own pick or endorsement.  The words, the
sources and what is our own translation of a loose idea stand in is_rules.py under the same rule names used here.  The figures were
fixed before the first test was run and are not tuned to it."""
from is_facts import FINANCIAL, PROPERTY, UTILITY
from is_series import ok, selling_tests, wyckoff_tests

EQUITY = ("SPY", "QQQ", "IWM", "EFA", "EEM")
COUNTRIES = ("EWJ", "EWG", "EWU", "EWC", "EWA", "EWZ", "EWY", "FXI", "INDA")
SECTORS = ("XLK", "XLF", "XLV", "XLE", "XLI", "XLY", "XLP", "XLU", "XLB", "XLRE", "XLC")
CURRENCIES = ("UUP", "FXE", "FXY", "FXB", "FXA", "FXF")


def pick(d, *keys):
    return {k: d[k] for k in keys if d.get(k) is not None}


class Style:
    id = ""
    needs = "stocks"

    def daily(self, w, b, i):
        pass

    def monthly(self, w, b, i, m):
        pass

    def closed(self, w, b, i, trade):
        pass

    def note(self, b, **kw):
        """what the style saw today, for the page"""
        b.mem.setdefault("note", {}).update(kw)


def good(w, m, t):
    """a company one can really trade: a price of five dollars, a million dollars a day"""
    return (w.f(m, t, "px") or 0) >= 5 and (w.f(m, t, "dvol") or 0) >= 1e6


# ================================================================================================= owners of businesses
class Buffett(Style):
    id = "buffett"
    MOST, SIZE = 10, 0.10

    def tests(self, w, m, t):
        g = lambda n: w.f(m, t, n)  # noqa: E731
        fin = w.info[t][1] == FINANCIAL
        sane = (g("eq_ta") or 0) >= 0.08 if fin else (g("debt_cap") if g("debt_cap") is not None else 1) <= 0.5
        keep = g("retained_test")
        quality = (g("roe_n") or 0) >= 5 and (g("roe_min") or 0) >= 0.15 and (g("roe_avg") or 0) >= 0.20 and sane and (g("ni_ttm") or 0) >= 50e6 and (keep is None or keep >= 1)
        return quality, g("value_ratio")

    def facts(self, w, m, t):
        return w.take(m, t, "roe_avg", "roe_min", "roe_n", "debt_cap", "eq_ta", "oe_yield", "value_ratio", "g_dcf", "retained_test")

    def monthly(self, w, b, i, m):
        for t in list(b.pos):
            r2, v, d = w.f(m, t, "roe2"), w.f(m, t, "value_ratio"), w.f(m, t, "debt_cap")
            if r2 is not None and r2 < 0.12:
                b.sell(t, "business weakened", w.take(m, t, "roe2"))
            elif d is not None and d > 0.70 and w.info[t][1] != FINANCIAL:
                b.sell(t, "too much debt", w.take(m, t, "debt_cap"))
            elif v is not None and v > 1.30:
                b.sell(t, "price far above value", w.take(m, t, "value_ratio", "oe_yield"))
        good_co, cheap = 0, []
        for t in w.rows[m]:
            q, v = self.tests(w, m, t)
            if q and good(w, m, t):
                good_co += 1
                if v is not None and v <= 0.75:
                    cheap.append((v, t))
        cheap.sort()
        for v, t in cheap:
            if b.held(t):
                if not b.leaving(t) and b.gain(w, i, t) <= -0.20 and b.weight(w, i, t) < 0.12 and len(b.pos[t]["adds"]) < 2:
                    b.buy(t, 0.05, "cheaper still", dict(self.facts(w, m, t), fell=b.gain(w, i, t)), add=True)
            elif b.slots() < self.MOST:
                b.buy(t, self.SIZE, "good business, fair price", self.facts(w, m, t))
        self.note(b, passed=good_co, cheap=len(cheap))


class Graham(Style):
    id = "graham"
    MOST = 30

    def monthly(self, w, b, i, m):
        aaa = w.lines["aaa"][i]
        cap = max(7.0, min(10.0, 100 / (2 * aaa))) if ok(aaa) and aaa > 0 else 7.0
        found = []
        for t in w.rows[m]:
            pe, eq = w.f(m, t, "pe"), w.f(m, t, "eq_ta")
            if pe is not None and eq is not None and pe <= cap and eq >= 0.5 and good(w, m, t):
                found.append((pe, t))
        found.sort()
        year = int(w.days[i][:4])
        for t in list(b.pos):
            if t == "IEF":
                continue
            if year >= int(w.days[b.pos[t]["first"]][:4]) + 3 or (year == int(w.days[b.pos[t]["first"]][:4]) + 2 and w.days[i][5:7] == "12"):
                b.sell(t, "two years are up", {"held_days": i - b.pos[t]["first"], "result": b.gain(w, i, t)})
        share = 0.25 + 0.50 * min(1.0, len(found) / 60.0)               # his 25 to 75 percent; how many bargains there are decides
        for pe, t in found:
            if b.slots() - (1 if b.held("IEF") or b.coming("IEF") else 0) >= self.MOST:
                break
            if not b.held(t):
                b.buy(t, share / self.MOST, "cheap and half its own money", dict(w.take(m, t, "pe", "eq_ta"), cap=cap, aaa=aaa))
        want = 1 - share
        have = b.weight(w, i, "IEF") if b.held("IEF") else 0.0
        if have - want > 0.05:
            b.sell("IEF", "back to the mix", {"want": want}, part=min(0.99, 1 - want / have))
        elif want - have > 0.05:
            b.buy("IEF", want - have, "never under a quarter in bonds", {"share": want, "found": len(found)}, add=b.held("IEF"))
        self.note(b, found=len(found), cap=cap, share=share)

    def daily(self, w, b, i):
        for t in list(b.pos):
            if t != "IEF" and b.gain(w, i, t) >= 0.50:
                b.sell(t, "up by half", {"result": b.gain(w, i, t)})


class Lynch(Style):
    id = "lynch"
    MOST, SIZE = 10, 0.10

    def monthly(self, w, b, i, m):
        for t in list(b.pos):
            g, pe, e, gap = (w.f(m, t, n) for n in ("g_long", "pe", "eps_ttm_yoy", "inv_gap"))
            if e is not None and e < -0.10:
                b.sell(t, "the story broke", w.take(m, t, "eps_ttm_yoy"))
            elif gap is not None and gap > 0.20:
                b.sell(t, "goods pile up", w.take(m, t, "inv_gap", "revq"))
            elif g is not None and pe is not None and pe > 2 * max(5.0, 100 * g):
                b.sell(t, "price ran ahead of earnings", w.take(m, t, "pe", "g_long"))
        found = []
        for t in w.rows[m]:
            g, pe, d, e, gap = (w.f(m, t, n) for n in ("g_long", "pe", "debt_cap", "eps_ttm_yoy", "inv_gap"))
            if g is None or pe is None or (w.f(m, t, "g_years") or 0) < 3 or not 0.10 <= g <= 0.30 or w.info[t][1] == FINANCIAL:
                continue
            if d is None or d > 0.35 or e is None or e < 0.05 or (gap is not None and gap > 0.05) or not good(w, m, t):
                continue
            s = (100 * g + 100 * (w.f(m, t, "dy") or 0)) / pe
            if s >= 1.5:
                found.append((-s, t))
        found.sort()
        for s, t in found:
            f = dict(w.take(m, t, "g_long", "g_years", "pe", "dy", "debt_cap", "eps_ttm_yoy", "inv_gap"), score=-s)
            if b.held(t):
                if not b.leaving(t) and b.gain(w, i, t) <= -0.25 and not b.pos[t]["adds"]:
                    b.buy(t, 0.05, "down a quarter, story whole", dict(f, fell=b.gain(w, i, t)), add=True)
            elif b.slots() < self.MOST:
                b.buy(t, self.SIZE, "growth at half its price", f)
        self.note(b, found=len(found))


class Greenblatt(Style):
    id = "greenblatt"
    MOST = 30

    def monthly(self, w, b, i, m):
        for t in list(b.pos):
            if i - b.pos[t]["first"] >= 245:
                b.sell(t, "the year is up", {"held_days": i - b.pos[t]["first"], "result": b.gain(w, i, t)})
        n = 0
        for place, t in enumerate(w.rank[m]["magic"][:60]):
            if n >= 3 or b.slots() >= self.MOST:
                break
            if not b.held(t):
                b.buy(t, 1.0 / self.MOST, "good and cheap on both ranks", dict(w.take(m, t, "ebit_ev", "roc"), place=place + 1, of=w.rank[m]["magic_n"]))
                n += 1
        self.note(b, ranked=w.rank[m]["magic_n"])


class Burry(Style):
    id = "burry"
    MOST = 15

    def monthly(self, w, b, i, m):
        for t in list(b.pos):
            p = w.rank[m]["ev"].get(t)
            if i - b.pos[t]["first"] >= 504:
                b.sell(t, "two years without it working", {"result": b.gain(w, i, t)})
            elif p is not None and p > 0.5 and b.gain(w, i, t) > 0:
                b.sell(t, "polished up", dict(w.take(m, t, "ev_ebitda"), cheaper_than=1 - p))
        found = []
        for t, p in w.rank[m]["ev"].items():
            if p > 0.20 or not good(w, m, t):
                continue
            f, d, off, age, r = (w.f(m, t, n) for n in ("fcf_ev", "debt_ebitda", "off_lo", "lo_age", "r252"))
            if f is None or f <= 0 or d is None or d > 2 or off is None or off > 0.15 or age < 20 or r is None or r >= 0:
                continue
            found.append((-f, t))
        found.sort()
        for f, t in found:
            if b.slots() >= self.MOST:
                break
            if not b.held(t):
                s = w.get(t)
                b.buy(t, 1.0 / self.MOST, "cheap, hated, holding its low", dict(w.take(m, t, "ev_ebitda", "fcf_ev", "debt_ebitda", "off_lo", "lo_age", "r252"), cheaper_than=1 - w.rank[m]["ev"][t]), {"low": s.lo[s.at(i)]})
        self.note(b, found=len(found))

    def daily(self, w, b, i):
        for t, p in list(b.pos.items()):
            s = w.get(t)
            k = s.at(i)
            if k is None:
                continue
            if s.c[k] < p["meta"]["low"]:
                b.sell(t, "broke to a new low", {"low": p["meta"]["low"], "px": s.c[k]})
            elif i - p["first"] <= 126 and b.gain(w, i, t) >= 0.50:
                b.sell(t, "a quick half", {"result": b.gain(w, i, t), "held_days": i - p["first"]})


# ================================================================================================= readers of the tape
class Livermore(Style):
    id = "livermore"
    MOST, LOT, LOTS = 5, 0.04, 5

    def up(self, w, i):
        k = w.bench.at(i)
        return ok(w.bench.m200[k]) and w.bench.c[k] > w.bench.m200[k]

    def daily(self, w, b, i):
        s0, up = w.bench, self.up(w, i)
        k0 = s0.at(i)
        for t, p in list(b.pos.items()):
            s = w.get(t)
            k = s.at(i)
            if k is None or b.leaving(t):
                continue
            x, r, g = s.c[k], s.atr[k], b.gain(w, i, t)
            if p["u"] < 0:
                if g <= -0.10:
                    b.sell(t, "ten percent against it", {"result": g})
                elif x > max(s.c[k - 20:k]):
                    b.sell(t, "the fall is over", {"px": x})
                elif len(p["adds"]) < self.LOTS - 1 and x < p["last_px"] * (1 - r):
                    b.short(t, 0.06, "add only when it pays", {"px": x, "lot": len(p["adds"]) + 2}, add=True)
                continue
            if g <= -0.10:
                b.sell(t, "ten percent against it", {"result": g})
            elif x < p["meta"]["pivot"] * (1 - r) and not p["meta"].get("away"):
                b.sell(t, "the pivot failed", {"pivot": p["meta"]["pivot"], "px": x})
            elif k and x / s.c[k - 1] - 1 <= -2 * s.atr[k - 1] and x < 0.97 * p["peak"]:
                b.sell(t, "danger signal", {"day": x / s.c[k - 1] - 1, "range": s.atr[k - 1]})
            elif x < min(s.c[max(0, k - 21):k - 1]) * (1 - r):
                b.sell(t, "last reaction broken", {"px": x, "low": min(s.c[max(0, k - 21):k - 1])})
            else:
                if x > p["meta"]["pivot"] * (1 + 3 * r):
                    p["meta"]["away"] = 1
                if len(p["adds"]) < self.LOTS - 1 and x > p["last_px"] * (1 + r) and not b.coming(t):
                    b.buy(t, self.LOT, "add only when it pays", {"px": x, "lot": len(p["adds"]) + 2, "last": p["last_px"]}, add=True)
        if up:
            m = w.month_of(i)
            todo = []
            for t, f in w.ev["pivot"].get(i, ()):
                if m < 0 or t not in w.rows[m] or not good(w, m, t) or b.held(t):
                    continue
                rs, ind = w.rank[m]["rs"].get(t), w.info[t][2]
                gr = w.rank[m]["ind"].get(ind)
                if rs is None or rs < 0.90 or gr is None or gr < 0.80:
                    continue
                pal = next((q for q in w.rank[m]["ind_names"][ind] if q != t and w.get(q).at(i) is not None and w.get(q).c[w.get(q).at(i)] >= 0.97 * w.get(q).hi[w.get(q).at(i)]), None)
                if pal:
                    todo.append((-rs, t, dict(f, rs=rs, group=ind, group_rank=gr, partner=pal)))
            for _, t, f in sorted(todo, key=lambda x: x[:2]):
                if b.slots() < self.MOST:
                    b.buy(t, self.LOT, "leader through its pivot", f, {"pivot": f["pivot"]})
        elif k0 > 260 and not b.held("SPY") and not b.coming("SPY") and s0.c[k0] < min(s0.c[k0 - 63:k0]) * 1.0 and s0.m50[k0] < s0.m200[k0]:
            b.short("SPY", 0.06, "market through its low", {"px": s0.c[k0], "low": min(s0.c[k0 - 63:k0])})
        self.note(b, market="up" if up else "down", events=len(w.ev["pivot"].get(i, ())))

    def closed(self, w, b, i, trade):
        if trade["result"] > 0:                                          # half of a finished win goes to the reserve and stays there
            b.reserve = min(0.5 * b.nav, b.reserve + 0.5 * trade["result"] * trade["size"] * (1 + len(trade.get("adds") or [])) * b.nav)


class Wyckoff(Style):
    id = "wyckoff"
    MOST, SIZE = 10, 0.05

    def daily(self, w, b, i):
        s0 = w.bench
        k0 = s0.at(i)
        up = ok(s0.m200[k0]) and (s0.c[k0] > s0.m200[k0] or s0.m50[k0] > s0.m50[k0 - 20])
        for t, p in list(b.pos.items()):
            s = w.get(t)
            k = s.at(i)
            if k is None or b.leaving(t):
                continue
            x, y = s.c[k], p["meta"]
            if x < y["stop"]:
                b.sell(t, "under the stop", {"stop": y["stop"], "px": x, "result": b.gain(w, i, t)})
                continue
            risk = p["px"] - y["stop0"]
            if x > p["px"] + 2 * risk:                                   # the stop follows the last point of support
                y["stop"] = max(y["stop"], min(s.c[k - 20:k]) * (1 - s.atr[k]))
            if (i - p["first"]) % 5 == 0 and i - p["first"] >= 20:
                bad = selling_tests(s, k, s0)
                if x >= y["target"] and len(bad) >= 2:
                    b.sell(t, "target met, supply appears", {"target": y["target"], "tests": bad})
                elif len(bad) >= 4:
                    b.sell(t, "selling tests", {"tests": bad})
            if not p["adds"] and not b.coming(t) and not b.leaving(t) and 5 <= i - p["first"] <= 60 and x > s.c[k - 1] and s.v[k - 1] < 0.8 * s.v50[k] and x <= p["px"] * 1.03 and x > y["stop0"] * 1.02:
                b.buy(t, self.SIZE, "last point of support", {"px": x, "volume": s.v[k - 1] / s.v50[k]}, add=True)
        if up:
            m = w.month_of(i)
            for t, f in sorted(w.ev["strength"].get(i, ()), key=lambda z: (-z[1]["passed"], -(z[1]["reward"] or 0))):
                if m >= 0 and t in w.rows[m] and good(w, m, t) and not b.held(t) and b.slots() < self.MOST:
                    b.buy(t, self.SIZE, "leaves its base with strength", f, {"stop": f["stop"], "stop0": f["stop"], "target": f["target"]})
        self.note(b, market="up" if up else "down", events=len(w.ev["strength"].get(i, ())))


class ONeil(Style):
    id = "oneil"
    MOST, SIZE = 5, 0.20

    def daily(self, w, b, i):
        state, dd = w.market[0][i], w.market[1][i]
        for t, p in list(b.pos.items()):
            s = w.get(t)
            k = s.at(i)
            if k is None or b.leaving(t):
                continue
            g, age = b.gain(w, i, t), i - p["first"]
            if g <= -0.08:
                b.sell(t, "eight percent loss", {"result": g})
            elif g >= 0.20 and age <= 15:
                p["meta"]["hold"] = 1
            elif p["meta"].get("hold"):
                if age >= 40 and s.c[k] < s.m50[k]:
                    b.sell(t, "leader loses its 50-day line", {"result": g})
            elif g >= 0.25:
                b.sell(t, "a quarter up", {"result": g, "held_days": age})
            elif state == "correction" and s.c[k] < s.m50[k]:
                b.sell(t, "market turned", {"distribution": dd, "result": g})
        if state == "up":
            m = w.month_of(i)
            todo = []
            for t, f in w.ev["breakout"].get(i, ()):
                if m < 0 or t not in w.rows[m] or not good(w, m, t) or b.held(t):
                    continue
                g = lambda n: w.f(m, t, n)  # noqa: E731, B023
                rs = w.rank[m]["rs"].get(t) or 0
                if rs < 0.80 or (g("epsq") or 0) < 0.25 or not ((g("revq") or 0) >= 0.25 or ((g("revq") or 0) > (g("revq_was") or 9) and (g("revq") or 0) >= 0.10)):
                    continue
                if (g("eps_up3") or 0) < 1 or (g("eps_cagr3") or 0) < 0.25 or (g("roe_ttm") or 0) < 0.17:
                    continue
                todo.append((-rs, t, dict(f, rs=rs, **w.take(m, t, "epsq", "revq", "eps_cagr3", "roe_ttm"))))
            for _, t, f in sorted(todo, key=lambda x: x[:2]):
                if b.slots() < self.MOST:
                    b.buy(t, self.SIZE, "CAN SLIM breakout", f)
        self.note(b, market=state, distribution=dd, events=len(w.ev["breakout"].get(i, ())))

    def monthly(self, w, b, i, m):
        for t in list(b.pos):
            rs = w.rank[m]["rs"].get(t)
            if rs is not None and rs < 0.70 and not b.leaving(t):
                b.sell(t, "no longer a leader", {"rs": rs})


# ================================================================================================= every market
class Druckenmiller(Style):
    id = "druckenmiller"
    needs = "all"

    def score(self, w, i):
        """four yes-or-no readings of money getting easier"""
        ln, j = w.lines, i - 126
        r = {"two-year yield falling": ln["y2"][i] - ln["y2"][j], "Fed rate below a year ago": ln["ff"][i] - ln["ff"][max(0, i - 252)],
             "credit spread narrowing": ln["baa"][i] - ln["baa"][j]}
        yes = [n for n, x in r.items() if ok(x) and x < -0.05]
        x = ln["fed"][i] / ln["fed"][i - 63] - 1 if ok(ln["fed"][i - 63]) else None
        r["money growing"] = x
        if x is not None and x > 0.005:
            yes.append("money growing")
        return len(yes), yes, r

    def monthly(self, w, b, i, m):
        if i < 260:
            return
        n, yes, r = self.score(w, i)
        s0, k0 = w.bench, w.bench.at(i)
        up = s0.c[k0] > s0.m200[k0]
        easy = n >= 3 or (n == 2 and up)
        year = next((q for q in range(i, -1, -1) if w.days[q][:4] != w.days[i][:4]), None)
        base = b.navs[year - b.start] if year is not None and year >= b.start else b.navs[0]
        press = 1.25 if b.nav / base - 1 > 0.10 else 1.0                 # bigger only with a cushion earned this year
        fact = {"score": n, "yes": yes, "trend": "up" if up else "down"}
        rs = w.rank[m]["rs"]
        for t, p in list(b.pos.items()):
            grow, was = w.f(m, t, "rev_ttm_yoy"), p["facts"].get("rev_ttm_yoy")
            if w.kind(t) == "stock":
                if not easy:
                    b.sell(t, "liquidity turned", fact)
                elif grow is not None and was is not None and (grow < 0.10 or grow < was - 0.10):
                    b.sell(t, "the reason changed", {"rev_ttm_yoy": grow, "was": was})
                elif rs.get(t) is not None and rs[t] < 0.60:
                    b.sell(t, "leadership lost", {"rs": rs[t]})
            elif p["u"] < 0:
                if easy or up:
                    b.sell(t, "the reason changed", fact)
            elif (p["rule"] == "ride the easing") != easy:
                b.sell(t, "liquidity turned" if not easy else "the reason changed", fact)
            else:
                s = w.get(t)
                k = s.at(i)
                if s.c[k] < s.m200[k]:
                    b.sell(t, "leadership lost", {"px": s.c[k], "m200": s.m200[k]})
        if easy:
            stocks = []
            for t in w.rows[m]:
                g = lambda q: w.f(m, t, q)  # noqa: E731, B023
                a, z = g("rev_ttm_yoy"), g("rev_ttm_was")
                if a is not None and z is not None and a >= 0.15 and a > z and (rs.get(t) or 0) >= 0.85 and w.big(m, t) <= 500 and good(w, m, t) and g("above200") == 1:
                    stocks.append((-rs[t], t))
            for _, t in sorted(stocks):
                if sum(1 for q in b.pos if w.kind(q) == "stock" and not b.leaving(q)) + sum(1 for o in b.pend if o[0] == "buy" and w.kind(o[1]) == "stock") >= 4:
                    break
                if not b.held(t):
                    b.buy(t, 0.125 * press, "growth speeding up, money easy", dict(fact, rs=rs[t], **w.take(m, t, "rev_ttm_yoy", "rev_ttm_was")))
            funds = sorted((-(w.r(q, i, 126) or -9), q) for q in SECTORS + EQUITY + ("SMH",) if w.above(q, i) and w.r(q, i, 126) is not None)
            for r6, q in funds[:2]:
                if not b.held(q) and sum(1 for z in b.pos if z in w.A and not b.leaving(z)) + sum(1 for o in b.pend if o[0] == "buy" and o[1] in w.A) < 2:
                    b.buy(q, 0.20 * press, "ride the easing", dict(fact, r126=-r6))
        else:
            safe = sorted((-(w.r(q, i, 126) or -9), q) for q in ("TLT", "GLD", "UUP", "DBC", "FXY") if w.above(q, i) and (w.r(q, i, 126) or -1) > 0)
            for r6, q in safe[:2]:
                if not b.held(q) and sum(1 for z in b.pos if z in w.A and b.pos[z]["u"] > 0 and not b.leaving(z)) + sum(1 for o in b.pend if o[0] == "buy") < 2:
                    b.buy(q, 0.30, "where the money hides", dict(fact, r126=-r6))
            if not up and n <= 1 and not b.held("SPY"):
                b.short("SPY", 0.25, "against the market", fact)
        self.note(b, score=n, yes=yes, readings=r, easy=easy)


class Soros(Style):
    id = "soros"
    needs = "assets"
    THEMES = SECTORS + ("SMH",) + EQUITY[1:] + COUNTRIES + CURRENCIES + ("GLD", "SLV", "USO", "TLT", "BTCUSD")

    def stage(self, w, t, i):
        s = w.A.get(t)
        k = s.at(i) if s else None
        if k is None or k < 380:
            return None
        c, v = s.c, s.vol(k, 126) or 0.2
        r12, r6, r6was, r3 = s.ret(k, 252), s.ret(k, 126), (s.a[k - 126] / s.a[k - 252] - 1), s.ret(k, 63)
        fall, top = 0.0, c[k - 252]                                      # the deepest setback of the year that was then made good
        for j in range(k - 252, k + 1):
            top = max(top, c[j])
            fall = min(fall, c[j] / top - 1)
        fresh = k - s.hi_day(k, 252) <= 21
        tested = fall <= -0.5 * v and fresh
        best = max(c[j] / c[j - 252] - 1 for j in range(max(252, k - 126), k + 1, 5))
        d = {"r252": r12, "r126": r6, "was": r6was, "r63": r3, "vol": v, "setback": fall, "best": best}
        if r12 > 0.5 * v and tested and r6 >= r6was:
            return "boom", d
        if r12 > 0 and (r3 < 0 or c[k] < s.m200[k]):
            return "twilight", d
        if best > 1.5 * v and best > 0.25 and c[k] < s.m200[k] and r3 < -0.5 * v * 0.5:
            return "bust", d
        return "none", d

    def monthly(self, w, b, i, m):
        st = {t: self.stage(w, t, i) for t in self.THEMES}
        debt = w.rank[m]["debt"]
        for t, p in list(b.pos.items()):
            z, d = st.get(t) or ("none", {})
            if p["u"] > 0:
                s = w.get(t)
                k = s.at(i)
                if d.get("r63", 0) < 0 or s.c[k] < s.m200[k]:
                    b.sell(t, "twilight", d)
                elif z == "boom" and len(p["adds"]) < 2 and b.gain(w, i, t) > 0:
                    b.buy(t, 0.5 * p["size"], "it keeps proving itself", dict(d, result=b.gain(w, i, t)), add=True)
            elif i - p["first"] >= 126 or d.get("r63", 0) > 0:
                b.sell(t, "the bust has run", d)
        booms = sorted((-(x[1]["r252"] / x[1]["vol"]), t) for t, x in st.items() if x and x[0] == "boom")
        for q, t in booms:
            if b.slots() >= 5 or b.held(t):
                continue
            d = dict(st[t][1])
            link = debt.get(t)
            if link is not None:
                d["debt_growth"] = link
            size = min(0.30, 0.05 / d["vol"]) * (1.25 if link is not None and link > 0.08 else 1.0)      # sized by its swings: his own lesson of 2008
            b.buy(t, size, "boom that passed its test", d)
        for t, x in st.items():
            if x and x[0] == "bust" and not b.held(t) and b.slots() < 5 and t not in CURRENCIES:
                b.short(t, min(0.15, 0.025 / x[1]["vol"]), "the bubble breaks", x[1])
        self.note(b, booms=[t for _, t in booms], busts=[t for t, x in st.items() if x and x[0] == "bust"], twilight=[t for t, x in st.items() if x and x[0] == "twilight"])


class Dalio(Style):
    id = "dalio"
    needs = "assets"
    BOXES = (("growth rises", ("SPY", "DBC", "LQD", "EMB")), ("growth falls", ("IEF", "TLT", "TIP")), ("inflation rises", ("GLD", "DBC", "TIP")), ("inflation falls", ("SPY", "IEF", "TLT")))

    def targets(self, w, i):
        vol = {}
        for t in {x for _, ts in self.BOXES for x in ts}:
            s = w.A.get(t)
            k = s.at(i) if s else None
            v = s.vol(k, 252) if k is not None and k >= 252 else None
            if v:
                vol[t] = max(v, 0.03)
        out = {}
        for _, ts in self.BOXES:
            have = [t for t in ts if t in vol]
            for t in have:
                out[t] = out.get(t, 0) + 0.25 / len(have) / vol[t]
        z = sum(out.values())
        return {t: x / z for t, x in out.items()}, vol

    def monthly(self, w, b, i, m):
        want, vol = self.targets(w, i)
        if not want:
            return
        for t in list(b.pos):
            have, x = b.weight(w, i, t), want.get(t, 0)
            if have > x * 1.15:
                b.sell(t, "back to even risk", {"want": x, "have": have}, part=min(1.0, 1 - x / have) if x else 1.0)
        for t, x in sorted(want.items(), key=lambda z: -z[1]):
            have = b.weight(w, i, t) if b.held(t) else 0
            if have < x * 0.87:
                b.buy(t, x - have, "even risk in every weather", {"want": x, "vol": vol[t], "boxes": [n for n, ts in self.BOXES if t in ts]}, add=b.held(t))
        self.note(b, want=want)


class Jones(Style):
    id = "jones"
    needs = "assets"
    LIST = EQUITY + ("TLT", "GLD", "SLV", "USO", "DBC", "UUP", "FXE", "FXY", "BTCUSD")
    MOST = 6

    def daily(self, w, b, i):
        for t, p in list(b.pos.items()):
            s = w.get(t)
            k = s.at(i)
            if k is None or b.leaving(t):
                continue
            g = b.gain(w, i, t)
            if s.c[k] < s.m200[k]:
                b.sell(t, "under the 200-day line", {"px": s.c[k], "m200": s.m200[k], "result": g})
            elif 20 <= i - p["first"] <= 25 and g < 0.5 * p["meta"]["risk"]:
                b.sell(t, "time stop", {"held_days": i - p["first"], "result": g})
        for t in self.LIST:
            s = w.A.get(t)
            k = s.at(i) if s else None
            if k is None or k < 260 or b.held(t) or b.coming(t) or b.slots() >= self.MOST:
                continue
            x, a = s.c[k], s.m200[k]
            if not (x > a and s.c[k - 1] <= s.m200[k - 1]) or min(s.c[k - 20:k]) > min(s.m200[k - 20:k]):
                continue
            stop = a * (1 - s.atr[k])
            risk = x / stop - 1
            gain = max(s.hi[k] / x - 1, (s.vol(k, 252) or 0))            # back to the year's high, or a year's ordinary swing
            if risk <= 0 or gain / risk < 5:
                continue
            half = 0.5 if len(b.trades) >= 3 and all(z["result"] < 0 for z in b.trades[-3:]) else 1.0
            b.buy(t, min(0.25, 0.01 / risk) * half, "turn with five to one", {"px": x, "m200": a, "risk": risk, "reward": gain / risk, "half": half < 1}, {"risk": risk})
        self.note(b, above=[t for t in self.LIST if w.above(t, i)])


class Turtles(Style):
    id = "turtles"
    needs = "assets"
    GROUPS = {"SPY": "stocks", "QQQ": "stocks", "IWM": "stocks", "EFA": "stocks", "EEM": "stocks", "EWJ": "stocks", "TLT": "bonds", "IEF": "bonds", "GLD": "metals", "SLV": "metals", "CPER": "metals", "USO": "energy", "UNG": "energy",
              "DBA": "farm", "FXE": "money", "FXY": "money", "FXB": "money", "FXA": "money", "FXF": "money", "BTCUSD": "coins"}
    UNIT = 0.002                                                         # of the book for one N; the Turtles used 1% on borrowed futures money

    def daily(self, w, b, i):
        look = b.mem.setdefault("last", {})
        peak = b.mem["peak"] = max(b.mem.get("peak", 1.0), b.nav)
        size = 0.8 ** int((1 - b.nav / peak) / 0.10 + 1e-9)              # each tenth lost: trade as if a fifth smaller
        for t, p in list(b.pos.items()):
            s = w.get(t)
            k = s.at(i)
            if k is None or b.leaving(t):
                continue
            x, y, long = s.c[k], p["meta"], p["u"] > 0
            n = y["exit"]
            if (x <= y["stop"]) if long else (x >= y["stop"]):
                b.sell(t, "two N against it", {"stop": y["stop"], "px": x, "result": b.gain(w, i, t)})
            elif (x < min(s.c[k - n:k])) if long else (x > max(s.c[k - n:k])):
                b.sell(t, "opposite breakout", {"days": n, "px": x, "result": b.gain(w, i, t)})
            elif len(p["adds"]) < 3 and not b.coming(t) and ((x >= p["last_px"] * (1 + 0.5 * y["n"])) if long else (x <= p["last_px"] * (1 - 0.5 * y["n"]))) and self.room(b, t, long):
                stop = x * (1 - 2 * y["n"]) if long else x * (1 + 2 * y["n"])
                f = {"px": x, "unit": len(p["adds"]) + 2, "stop": stop}
                (b.buy if long else b.short)(t, y["w"], "half an N further", f, {"stop": max(y["stop"], stop) if long else min(y["stop"], stop)}, add=True)
        for t in self.GROUPS:
            s = w.A.get(t)
            k = s.at(i) if s else None
            if k is None or k < 60:
                continue
            x, n = s.c[k], max(s.atr[k], 0.002)
            hi20, lo20 = max(s.c[k - 20:k]), min(s.c[k - 20:k])
            z = look.setdefault(t, {"won": False})
            if z.get("side"):                                            # how the last 20-day breakout would have ended, taken or not
                e = (x - z["px"]) / z["px"] * z["side"]
                if e <= -2 * z["n"]:
                    look[t] = z = {"won": False}
                elif (x < min(s.c[k - 10:k])) if z["side"] > 0 else (x > max(s.c[k - 10:k])):
                    look[t] = z = {"won": e > 0}
            side = 1 if x > hi20 else -1 if x < lo20 else 0
            if side and not z.get("side"):
                skip = z["won"]
                z.update(side=side, px=x, n=n)
            else:
                skip = True
            far = side and k >= 56 and ((x > max(s.c[k - 55:k])) if side > 0 else (x < min(s.c[k - 55:k])))
            if not side or b.held(t) or b.coming(t) or (skip and not far) or not self.room(b, t, side > 0):
                continue
            wt = min(0.20, self.UNIT * size / n)
            f = {"px": x, "days": 55 if far else 20, "n": n, "stop": x * (1 - 2 * n * side)}
            (b.buy if side > 0 else b.short)(t, wt, "55-day breakout" if far else "20-day breakout", f, {"stop": f["stop"], "exit": 20 if far else 10, "n": n, "w": wt})
        self.note(b, long=[t for t in b.pos if b.pos[t]["u"] > 0], short=[t for t in b.pos if b.pos[t]["u"] < 0])

    def room(self, b, t, long):
        """units held and on order: six in one group, twelve one way"""
        units = {}
        for q, p in b.pos.items():
            units[q] = (1 + len(p["adds"])) * (1 if p["u"] > 0 else -1)
        for o in b.pend:
            if o[0] != "sell":
                units[o[1]] = units.get(o[1], 0) + (1 if o[0] == "buy" else -1)
        mine = [x for x in units.values() if (x > 0) == long]
        group = [x for q, x in units.items() if (x > 0) == long and self.GROUPS.get(q) == self.GROUPS[t]]
        return abs(sum(mine)) < 12 and abs(sum(group)) < 6


STYLES = (Buffett, Druckenmiller, Soros, Livermore, Wyckoff, Burry, Graham, Lynch, Greenblatt, ONeil, Dalio, Jones, Turtles)
ORDER = tuple(s.id for s in STYLES)
NON_MAGIC = (FINANCIAL, UTILITY, PROPERTY)
__all__ = ["STYLES", "ORDER", "NON_MAGIC", "wyckoff_tests"]
