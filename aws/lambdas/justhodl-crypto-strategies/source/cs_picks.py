"""cs_picks 1.0.0 - do the ways people pick coins work? Every coin Binance ever listed against the dollar is in, the 200-odd that died too.

Every 28 days the 100 most traded coins with four months of history and $1 million of trading a day are ranked by a rule and the ten best
are held in equal parts; four start days a week apart run side by side so the result does not hang on one lucky day. Costs from
strict_test's crypto table (0.25% a side since 2018) on what changes hands. A coin that is taken off the exchange is sold at its last
close. Each rule also runs with a brake: in dollars while Bitcoin is under its 200-day average. Pure Python, no reads."""
import math
from datetime import date, timedelta

TOP, HOLD, FIELD, AGE, MIN_V = 10, 28, 100, 120, 1000   # MIN_V in thousands of dollars a day
SIDE = 0.0025
RULES = [
    ("field", "All of them", "The 100 most traded coins in equal parts"),
    ("big", "The ten most traded", "Highest dollar volume over 30 days"),
    ("mom28", "Biggest gainers, 4 weeks", "Highest move over the last 28 days"),
    ("mom91", "Biggest gainers, 3 months", "Highest move over the last 91 days"),
    ("smooth", "Steadiest climbers", "Highest 3-month move for its daily swings"),
    ("high", "Closest to their year high", "Price against the highest close of the last year"),
    ("calm", "Calmest", "Smallest daily swings over 60 days"),
    ("dip7", "Biggest fallers, 1 week", "Lowest move over the last 7 days, hoping for a bounce"),
    ("beaten", "Most beaten down", "Price furthest under the highest close of the last year"),
    ("surge", "Volume surge", "Dollar volume of the last week against the last 3 months"),
    ("new", "Newest listings", "Coins listed 120 to 365 days ago, newest first"),
    ("strongbig", "Strong and big", "Of the 30 most traded, the ten with the best 3 months"),
]


def med(xs):
    xs = sorted(xs)
    n = len(xs)
    return (xs[n // 2] + xs[(n - 1) // 2]) / 2 if n else 0


class Bank:
    def __init__(self, bank, skip=()):
        self.d0 = date.fromisoformat(bank["d0"])
        self.n = (date.fromisoformat(bank["last"]) - self.d0).days + 1
        self.c = {k: v for k, v in bank["coins"].items() if k not in skip}

    def px(self, k, i):
        x = self.c[k]
        j = i - x["s"]
        return x["c"][j] if 0 <= j < len(x["c"]) else None

    def day(self, i):
        return (self.d0 + timedelta(i)).isoformat()

    def field(self, i, size=FIELD):
        """the most traded coins of day i that still trade that day: [(coin, middle dollar volume of 30 days)]"""
        out = []
        for k, x in self.c.items():
            j = i - x["s"]
            if j < AGE or j >= len(x["c"]) or not x["v"][j]:
                continue
            v = med(x["v"][j - 29:j + 1])
            if v >= MIN_V:
                out.append((v, k))
        out.sort(reverse=True)
        return [(k, v) for v, k in out[:size]]

    def facts(self, k, i):
        x = self.c[k]
        j = i - x["s"]
        c, v = x["c"], x["v"]
        w = c[max(0, j - 60):j + 1]
        r = [b / a - 1 for a, b in zip(w, w[1:])]
        m = sum(r) / len(r)
        sd = math.sqrt(sum((q - m) ** 2 for q in r) / (len(r) - 1)) or 1e-9
        hi = max(c[max(0, j - 364):j + 1])
        q = c[j] / c[j - 91] - 1
        return {"m7": c[j] / c[j - 7] - 1, "m28": c[j] / c[j - 28] - 1, "m91": q, "sd": sd, "hi": c[j] / hi - 1,
                "surge": (sum(v[j - 6:j + 1]) / 7) / ((sum(v[j - 90:j + 1]) / 91) or 1e-9), "age": j}


def choose(rule, field, F):
    ks = [k for k, _ in field]
    if rule == "field":
        return ks
    if rule == "big":
        return ks[:TOP]
    if rule == "new":
        young = [k for k in ks if F[k]["age"] <= 365]
        return sorted(young, key=lambda k: F[k]["age"])[:TOP]
    if rule == "strongbig":
        return sorted(ks[:30], key=lambda k: -F[k]["m91"])[:TOP]
    key = {"mom28": lambda f: -f["m28"], "mom91": lambda f: -f["m91"], "smooth": lambda f: -f["m91"] / f["sd"], "high": lambda f: -f["hi"],
           "calm": lambda f: f["sd"], "dip7": lambda f: f["m7"], "beaten": lambda f: f["hi"], "surge": lambda f: -f["surge"]}[rule]
    return sorted(ks, key=lambda k: key(F[k]))[:TOP]


def run(B, i0, brake, log=lambda *_: None):
    """{rule: [growth a day from i0]} and the same with the brake; the four start days averaged"""
    n = B.n
    names = [r[0] for r in RULES]
    legs = {(r, b): [] for r in names for b in (0, 1)}
    held = {r: 0 for r in names}
    for off in (0, 7, 14, 21):
        g = {k: [0.25] * (off + 1) for k in legs}
        prev = {k: {} for k in legs}
        i = i0 + off
        while i < n - 1:
            j = min(n - 1, i + HOLD)
            fld = B.field(i)
            F = {k: B.facts(k, i) for k, _ in fld}
            for r in names:
                p = choose(r, fld, F) if len(fld) >= 20 else []
                if off == 0:
                    held[r] += 1
                paths = []
                for k in p:
                    a = B.px(k, i)
                    last, row = 1.0, []
                    for q in range(i + 1, j + 1):
                        x = B.px(k, q)
                        if x is not None:
                            last = x / a
                        row.append(last)
                    paths.append(row)
                for b in (0, 1):
                    key = (r, b)
                    off_now = bool(b and not brake[i])
                    w = {} if off_now or not p else {k: 1.0 / len(p) for k in p}
                    old = prev[key]
                    turn = sum(abs(w.get(k, 0) - old.get(k, 0)) for k in set(w) | set(old))
                    v = g[key][-1] * (1 - SIDE * turn)
                    if not w:
                        g[key] += [v] * (j - i)
                        prev[key] = {}
                        continue
                    # the brake is read every day: under the average, out until the next choosing day
                    out_at = None
                    for q in range(j - i):
                        if b and out_at is None and q and not brake[i + q]:
                            out_at = v * sum(x[q - 1] for x in paths) / len(paths) * (1 - SIDE)
                        g[key].append(out_at if out_at is not None else v * sum(x[q] for x in paths) / len(paths))
                    if out_at is not None:
                        prev[key] = {}
                    else:
                        tot = sum(x[-1] for x in paths)
                        prev[key] = {k: x[-1] / tot for k, x in zip(p, paths)}
            i = j
        for k in legs:
            legs[k].append(g[k])
    out = {}
    for k, gs in legs.items():
        out[k] = [sum(q) for q in zip(*gs)]
    return out


def today(B):
    i = B.n - 1
    fld = B.field(i)
    F = {k: B.facts(k, i) for k, _ in fld}
    return {r: [[k, round(F[k]["m28"], 4), round(F[k]["m91"], 4), round(F[k]["hi"], 4), round(F[k]["sd"] * math.sqrt(365), 3)] for k in choose(r, fld, F)[:TOP]] for r, _, _ in RULES if r != "field"}


def spread(B, C, cash_of, least=1095):
    """the plain price rules on every coin with three years of history, the dead ones too: in how many did the rule make the fall
    smaller, and in how many did it also earn more than holding"""
    tally, n = {}, 0
    for k, x in B.c.items():
        ps = x["c"]
        if len(ps) < least or sum(x["v"][-365:]) <= 0 and max(ps) <= 0:
            continue
        n += 1
        days = [B.day(x["s"] + i) for i in range(len(ps))]
        cs = [0.0] * len(ps)
        rs = C.ret(ps)
        R = C.price_rules(ps)
        i0 = 365
        h = C.stats(C.play(R["hold"], rs, cs, days, i0, len(ps) - 1)[0], cs, i0)
        if not h:
            continue
        for q, ws in R.items():
            if q == "hold":
                continue
            if q in C.SIZED:
                ws = C.step_week(ws)
            s = C.stats(C.play(ws, rs, cs, days, i0, len(ps) - 1)[0], cs, i0)
            t = tally.setdefault(q, {"n": 0, "less_fall": 0, "more_gain": 0, "both": 0, "ann": [], "hold": [], "worst": []})
            t["n"] += 1
            a, b = s["worst"] > h["worst"], s["ann"] > h["ann"]
            t["less_fall"] += a
            t["more_gain"] += b
            t["both"] += a and b
            t["ann"].append(s["ann"])
            t["hold"].append(h["ann"])
            t["worst"].append(s["worst"])
    for t in tally.values():
        for q in ("ann", "hold", "worst"):
            t[q] = round(med(t[q]), 4)
    return tally, n
