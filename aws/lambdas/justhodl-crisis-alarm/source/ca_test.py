"""What the alarm would have said since 1996, with only what was known on each day, and what obeying it cost and saved. Pure.

Khalid's standing rule for every history test (2027-01-01): "when i see history always they must have sustained 1998 crisis, 2008, 2019 crisis":
1998, 2008, September 2019 and the Covid crash of 2020 are shown one by one.
Orders are filled at the close of the day the level is known. In the market = the S&P 500 with dividends; in cash = 3-month Treasury bills."""
import bisect
import random

import ca_core as C

FALLS = [("1998", "Russia and LTCM", "1998-07-17", "1998-08-31", True), ("2000", "The dot-com bust", "2000-03-24", "2002-10-09", False),
         ("2008", "The financial crisis", "2007-10-09", "2009-03-09", True), ("2011", "US downgrade and the euro", "2011-04-29", "2011-10-03", False),
         ("2015", "China and oil", "2015-07-20", "2016-02-11", False), ("2018", "Late 2018", "2018-09-20", "2018-12-24", False),
         ("2019", "The repo crunch", "2019-09-12", "2019-10-02", True), ("2020", "The Covid crash", "2020-02-19", "2020-03-23", True),
         ("2022", "Inflation and rate rises", "2022-01-03", "2022-10-12", False), ("2025", "The tariff shock", "2025-02-19", "2025-04-08", False)]
COST = .0002                               # a switch costs two hundredths of a percent


def r1(x):
    return None if x is None else round(x, 1)


class Market:
    def __init__(self, spx, total, bills):
        """[(day, close)] each; bills in % a year"""
        self.px, self.tr = dict(spx), dict(total)
        self.days = [d for d, _ in spx]
        self.both = [d for d in self.days if d in self.tr]
        self.bd, self.bv = [d for d, _ in bills], [v for _, v in bills]

    def bill(self, d):
        i = bisect.bisect_right(self.bd, d) - 1
        return self.bv[i] / 100 if i >= 0 else 0.0

    def obey(self, out, a, b=None):
        """out = {day: True while out of the market}"""
        ds = [d for d in self.both if d >= a and (b is None or d <= b)]
        v = h = vp = hp = 1.0
        vm = hm = 0.0
        inn, sw, away = True, 0, 0
        for p, d in zip(ds, ds[1:]):
            off = out.get(p, False)
            if off == inn:
                inn, sw, v = not off, sw + 1, v * (1 - COST)
            r = self.tr[d] / self.tr[p]
            v *= 1 + self.bill(p) * (d - p) / 360 if off else r
            h, away = h * r, away + off
            vp, hp = max(vp, v), max(hp, h)
            vm, hm = min(vm, v / vp - 1), min(hm, h / hp - 1)
        y = (ds[-1] - ds[0]) / 365.25
        return {"ret": r1(100 * (v ** (1 / y) - 1)), "worst": r1(100 * vm), "hold": r1(100 * (h ** (1 / y) - 1)), "hold_worst": r1(100 * hm),
                "away": round(100 * away / (len(ds) - 1)), "switches": sw}

    def saver(self, out, a):
        """$100 on the first trading day of each month; while buys are closed it waits in bills. -> [put in, ended with, ended with by buying every month]"""
        ds = [d for d in self.both if d >= a]
        sh = al = cash = 0.0
        n, last = 0, None
        for i, d in enumerate(ds):
            if i:
                cash *= 1 + self.bill(ds[i - 1]) * (d - ds[i - 1]) / 360
            m = C.ISO(d)[:7]
            if m != last:
                last, n, cash, al = m, n + 1, cash + 100, al + 100 / self.tr[d]
            if cash and not out.get(d, False):
                sh, cash = sh + cash / self.tr[d], 0.0
        end = self.tr[ds[-1]]
        return [100 * n, round(sh * end + cash), round(al * end)]

    def worst_after(self, d, span):
        """the S&P 500's lowest close within `span` days of day d, against that day's close, %; None when the time isn't over and no such fall yet"""
        i = bisect.bisect_left(self.days, d)
        seen = [self.px[x] for x in self.days[i:] if x <= d + span]
        m = 100 * (min(seen) / seen[0] - 1)
        return m, self.days[-1] >= d + span


def starts(p, level):
    out, was = [], False
    for d, v in p:
        if v >= level and not was:
            out.append(d)
        was = v >= level
    return out


def ends_after(p, level, d):
    return next((x for x, v in p if x > d and v < level), None)


def record(mk, p, level, luck=0):
    out = {d: v >= level for d, v in p}
    a = p[0][0]
    rows, hit6, hit12, n6, n12 = [], 0, 0, 0, 0
    for s in starts(p, level):
        w6, over6 = mk.worst_after(s, 182)
        w12, over12 = mk.worst_after(s, 365)
        e = ends_after(p, level, s)
        rows.append({"from": C.ISO(s), "to": C.ISO(e) if e else None, "low6": r1(w6), "low12": r1(w12), "over": over12, "fell": w12 <= -10})
        if over6 or w6 <= -10:
            n6, hit6 = n6 + 1, hit6 + (w6 <= -10)
        if over12 or w12 <= -10:
            n12, hit12 = n12 + 1, hit12 + (w12 <= -10)
    cut = C.DN("2010-12-31")
    doc = {"level": level, "starts": rows, "n6": n6, "right6": hit6, "n12": n12, "right12": hit12, "all": mk.obey(out, a), "early": mk.obey(out, a, cut),
           "late": mk.obey(out, cut + 1), "saver": mk.saver(out, a)}
    if luck:
        rnd, lv, n, better = random.Random(7), [v for _, v in p], len(p), 0
        for _ in range(luck):
            k = rnd.randrange(250, n - 250)
            q = mk.obey({d: lv[(i + k) % n] >= level for i, (d, _) in enumerate(p)}, a)
            better += q["ret"] >= doc["all"]["ret"] and q["worst"] >= doc["all"]["worst"]
        doc["luck"] = round(100 * better / luck)
        ret = doc["all"]["ret"]
        rnd = random.Random(7)
        doc["luck_ret"] = round(100 * sum(mk.obey({d: lv[(i + k) % n] >= level for i, (d, _) in enumerate(p)}, a)["ret"] >= ret for k in (rnd.randrange(250, n - 250) for _ in range(luck))) / luck)
    return doc


def usual(mk, a):
    """how often the S&P 500 fell 10% within half a year and a year of any day at all"""
    ds = [d for d in mk.days if d >= a]
    o = {}
    for name, span in (("m6", 182), ("m12", 365)):
        k = [mk.worst_after(d, span) for d in ds[::5]]
        k = [x for x, over in k if over]
        o[name] = round(100 * sum(x <= -10 for x in k) / len(k))
    return o


def sell_and_wait(mk, p, spx_turns):
    """out on red, back in only when the S&P 500's own Copp rises, as his first rule asks of every buy"""
    o, out = False, {}
    for d, v in p:
        if v >= 3:
            o = True
        elif o and C.known(spx_turns, d) == "r":
            o = False
        out[d] = o
    a, cut = p[0][0], C.DN("2010-12-31")
    return {**mk.obey(out, a), "early": mk.obey(out, a, cut)["ret"], "late": mk.obey(out, cut + 1)["ret"]}


def crises(mk, p, repo, turns):
    lv, out = dict(p), []
    for key, name, a, b, his in FALLS:
        a, b = C.DN(a), C.DN(b)
        ten = next((d for d in mk.days if a <= d <= b and mk.px[d] <= .9 * mk.px[a]), None)
        inside = [lv[d] for d in mk.days if a <= d <= b and d in lv]
        near = [[C.ISO(x), C.ISO(y) if y else None, v] for x, y, v in C.spells(p) if v and x <= b and (y is None or y > a - 92)]

        def kept(level):
            ds, v = [d for d in mk.both if a <= d <= b], 1.0
            for x, d in zip(ds, ds[1:]):
                v *= 1 + mk.bill(x) * (d - x) / 360 if lv.get(x, 0) >= level else mk.tr[d] / mk.tr[x]
            return r1(100 * (v - 1))
        sp = [s for s in C.spikes([x for x in repo if x["d"] <= b]) if C.DN(s["from"]) >= a - 31]
        out.append({"id": key, "name": name, "his": his, "high": C.ISO(a), "low": C.ISO(b), "fall": r1(100 * (mk.px[b] / mk.px[a] - 1)), "at_high": lv.get(a), "ten": C.ISO(ten) if ten else None,
                    "at_ten": lv.get(ten) if ten else None, "at_low": lv.get(b), "most": max(inside), "spells": near, "dollar": C.known(turns["dollar"], a), "ccc": C.known(turns["ccc"], a),
                    "repo": [{"d": s["from"], "most": s["most"]} for s in sp][:4], "hold": kept(9), "obey1": kept(1), "obey3": kept(3)})
    return out


def against(mk, p):
    """the three levels' days: what the next half year brought"""
    lv, ds = dict(p), [d for d, _ in p]
    out = []
    for level in range(4):
        z = [d for i, d in enumerate(ds[:-126]) if lv[d] == level]
        if len(z) < 60:
            continue
        idx = {d: i for i, d in enumerate(ds)}
        f = [mk.px[ds[idx[d] + 126]] / mk.px[d] - 1 for d in z]
        out.append({"level": level, "days": len(z), "next6": r1(100 * sum(f) / len(f)), "up": round(100 * sum(x > 0 for x in f) / len(f))})
    return out
