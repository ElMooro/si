"""propose - the AI's own indicators, written from nothing but his notes.

His ideas, once they are rules (the brain check's 446 in our own words, and every rule the market AI finds in newer notes), are
taken apart into genes: one reading, looked at one way, that he says speaks for one thing (stocks falling, the dollar rising ...).
How often he comes back to a gene is its weight. New indicators are bred from genes that he uses for the same thing: drawn by
weight, crossed, changed one part at a time, and kept when they put the days of 1996-2010 in the right order in both halves of
that period. Only the few best and unlike the ones already tried go to the unseen years, once each, and each one counts as a
try. Nothing in here reads or writes a note's text."""
from __future__ import annotations

import re

import numpy as np

import atoms as A
import trial as T

# the brain check's monthly names -> ours
NAMES = {"netliq": "netliq", "spx": "spx", "spy": "spx", "ndx": "ndx", "rut": "small", "iwm": "small", "eem": "eem", "hsi": "hsi", "nikkei": "nikkei", "xlf": "banks", "kre": "banks", "xlp": "staples", "xly": "cyclical", "xli": "industry",
         "xlu": "utilities", "sox": "semis", "xle": "energy", "xhb": "homes", "efa": "abroad", "dji": "spx", "ci_loans": "business", "xlk": "tech", "xlv": "health", "xlb": "materials", "hyg": "junk", "lqd": "corporate", "natgas": "gas", "dax": "dax", "eur": "eur", "gbp": "gbp", "mort30": "mortgage", "sloos": "lending", "ief": "bond", "tlt": "longbond", "gold": "gold", "silver": "silver", "copper": "copper", "oil": "oil", "btc": "btc", "dxy": "dxy", "broad": "dxy",
         "jpy": "jpy", "aud": "aud", "krw": "krw", "cny": "cny", "chf": "chf", "tb3": "y3m", "dgs3mo": "y3m", "dgs2": "y2", "dgs5": "y5", "dgs10": "y10", "dgs30": "y30", "dff": "fed", "effr": "fed", "real10": "real10",
         "bei10": "hopes", "hy": "hy", "ccc": "ccc", "ig": "ig", "vix": "vix", "move": "bondvol", "walcl": "fedassets", "tga": "tga", "rrp": "rrp", "reserves": "reserves", "claims": "claims", "loans": "credit",
         "t10y2y": "y10-y2", "t10y3m": "y10-y3m", "ted": "cp",
         "margin": "margin", "cape": "cape", "jgb10": "jgb", "bund": "bund", "btp": "btp", "swaplines": "swap", "discount": "window", "moneyfunds": "hideout", "deposits": "deposits", "mxn": "mxn", "foreign_ust": "custody",
         "sloos": "lending", "mort30": "mortgage", "eth": "eth"}
YEARLY = {"cpi": "cpi", "core_cpi": "corecpi", "permit": "permits", "houst": "starts", "indpro": "output", "neworder": "orders", "retail": "sales", "m2": "m2", "umcsent": "mood", "unrate": "jobless", "payems": "jobs"}
CLAIMS = {
    "dip": {"of": "spx", "what": "fall5", "n": 63, "dir": 1},
    "fall": {"of": "spx", "what": "fall10", "n": 126, "dir": 1}, "rise": {"of": "spx", "what": "up", "n": 252, "dir": 1},
    "dollar": {"of": "dxy", "what": "up", "n": 126, "dir": 1}, "gold": {"of": "gold", "what": "up", "n": 252, "dir": 1},
    "tech": {"of": "ndx/spx", "what": "up", "n": 252, "dir": 1}, "yields": {"of": "y10", "what": "yield", "n": 126, "dir": 1}}
WORLD = ("spx", "small", "dax", "nikkei", "hsi")      # what warns for the S&P 500 only is more likely luck: breeding asks five markets, the test only the one named
N = r"([a-z][a-z0-9_]*(?:\s*[/-]\s*[a-z][a-z0-9_]*)?)"
FORMS = [(re.compile(r"\b(pct|chg|from_hi|from_lo)\(\s*" + N + r"\s*,\s*(\d+)\s*\)\s*(>=|<=|>|<)\s*(-?[\d.]+)"), "f"), (re.compile(r"\byoy\(\s*" + N + r"\s*\)\s*(>=|<=|>|<)\s*(-?[\d.]+)"), "y"),
         (re.compile(r"\b" + N + r"\s*(>=|<=|>|<)\s*(avg|hi|lo)\(\s*" + N + r"\s*,\s*(\d+)\s*\)"), "a"), (re.compile(r"(?<![\w(,])\(?\s*" + N + r"\s*(>=|<=|>|<)\s*(-?[\d.]+)"), "l")]


def side(target, d):
    """which claim a rule's target speaks for, and whether it speaks for it (+1) or against (-1)."""
    t = target.split("_")[0]
    if t in ("spx", "efa", "eem") and "_vs_" not in target:
        return ("fall", 1) if "_dd" in target else ("fall", 1) if d < 0 else ("rise", 1)
    if t in ("rec12", "rec18", "unrate", "hy"):
        return "fall", d
    return {"dollar": ("dollar", d), "eur": ("dollar", -d), "gold": ("gold", d), "n:dollar": ("dollar", d), "n:sp500": ("fall", 1) if d < 0 else ("rise", 1), "n:yield": ("yields", d), "ndx": ("tech", d), "dgs10": ("yields", d), "tlt": ("yields", -d)}.get(t, (None, 0))


NETLIQ = "walcl-tga-rrp*1000"


def ours(x):
    x = x.replace(" ", "").strip("()")
    if x == NETLIQ:
        return "netliq"
    for s in "/-":
        if s in x:
            a, b = x.split(s, 1)
            a, b = NAMES.get(a), NAMES.get(b)
            return a + s + b if a and b and not set("/-") & set(a + b) else None
    return NAMES.get(x) or YEARLY.get(x)


def snap(months):
    d = max(5, int(months) * 21)
    return min(A.SPAN, key=lambda s: abs(s - d))


def parts_of(expr):
    """a rule -> the conditions in it that we can measure, as parts."""
    out, e = [], expr.replace("ratio(", "(")
    e = re.sub(r"\(\s*walcl\s*-\s*tga\s*-\s*rrp\s*\*\s*1000\s*\)", "netliq", e)
    e = re.sub(r"\(\s*1\s*/\s*([a-z]+)\s*\)", r"1/\1", e)
    e = re.sub(r"\b(pct|chg|from_hi|from_lo|rank)\(\s*\(\s*([a-z][a-z0-9_]*\s*[/-]\s*[a-z][a-z0-9_]*)\s*\)", r"\1(\2", e)
    for m in re.finditer(r"\brank\(\s*1/(jpy|cny|krw|chf|mxn)\s*,\s*\d+\s*\)\s*(>=|<=|>|<)", e):
        out.append({"x": NAMES[m.group(1)], "op": "vs_avg", "n": 504, "want": -1 if m.group(2)[0] == ">" else 1})
    for m in re.finditer(r"\bfrom_hi\(\s*1/(jpy|cny|krw|chf|mxn)\s*,\s*(\d+)\s*\)\s*>", e):
        out.append({"x": NAMES[m.group(1)], "op": "off_low", "n": 504, "want": -1})
    for m in re.finditer(r"\bchg\(\s*yoy\(\s*" + N + r"\s*\)\s*,\s*(\d+)\s*\)\s*(>=|<=|>|<)", e):            # growth picking up or slowing
        x = YEARLY.get(m.group(1)) or NAMES.get(m.group(1))
        p = {"x": x, "op": "chg" if x in YEARLY.values() else "pct", "n": snap(m.group(2)), "want": 1 if m.group(3)[0] == ">" else -1}
        out += [p] if x and A.good(p) else []
    e = re.sub(r"\bchg\(\s*yoy\([^()]*\)\s*,\s*\d+\s*\)", "0", e)
    for m in re.finditer(r"\brank\(\s*(?:yoy\(\s*)?\(?" + N + r"\)?\s*\)?\s*,\s*\d+\s*\)\s*(>=|<=|>|<)", e):           # among its highest or lowest of five years
        x, w = ours(m.group(1)), 1 if m.group(2)[0] == ">" else -1
        p = None if not x else {"x": x, "op": "level", "want": w} if A.unit(x) == "rate" else {"x": x, "op": "vs_avg", "n": 504, "want": w}
        out += [p] if p and A.good(p) else []
    e = re.sub(r"\brank\([^<>]*?,\s*\d+\s*\)", "0", e)
    for m in re.finditer(r"\bpct\(\s*\(?\s*1\s*/\s*(jpy|cny|krw|chf|mxn)\s*\)?\s*,\s*(\d+)\s*\)\s*(>=|<=|>|<)", e):          # a currency against the dollar, turned round
        out.append({"x": NAMES[m.group(1)], "op": "pct", "n": snap(m.group(2)), "want": -1 if m.group(3)[0] == ">" else 1})
    for rx, how in FORMS:
        for m in rx.finditer(e):
            z = m.groups()
            if how == "f":
                x, n, up = ours(z[1]), snap(z[2]), z[3][0] == ">"
                if not x:
                    continue
                base = x if x in A.ATOMS else A.split(x)[0]
                if x in YEARLY.values():
                    p = {"x": x, "op": "level" if z[0] in ("pct", "chg") else "vs_avg", "want": 1 if up else -1}
                    if p["op"] != "level":
                        p["n"] = n
                else:
                    op = {"from_hi": "off_high", "from_lo": "off_low"}.get(z[0]) or ("pct" if A.unit(x) == "price" else "chg")
                    p = {"x": x, "op": op, "n": n, "want": 1 if up else -1}
                del base
            elif how == "y":
                x = z[0].strip()
                x = YEARLY.get(x) or NAMES.get(x)
                if not x:
                    continue
                p = {"x": x, "op": "level", "want": 1 if z[1][0] == ">" else -1} if x in YEARLY.values() else {"x": x, "op": "pct" if A.unit(x) == "price" else "chg", "n": 252, "want": 1 if z[1][0] == ">" else -1}
            elif how == "a":
                x, y = ours(z[0]), ours(z[3])
                if not x or x != y:
                    continue
                p = {"x": x, "op": {"avg": "vs_avg", "hi": "off_high", "lo": "off_low"}[z[2]], "n": snap(z[4]), "want": 1 if z[1][0] == ">" else -1}
            else:
                x = ours(z[0])
                if not x or A.unit(x) == "price":
                    continue
                p = {"x": x, "op": "level", "want": 1 if z[1][0] == ">" else -1}
            if A.good(p) and A.key(p) not in {A.key(q) for q in out}:
                out.append(p)
    return out


def genes(rules):
    """[{expr, target, dir, key, n}] -> {claim: {part key: {part, w, from}}}. A thing said against a claim counts turned round."""
    G = {c: {} for c in CLAIMS}
    for r in rules:
        c, d = side(r["target"], int(r["dir"]))
        if not c:
            continue
        for p in parts_of(r["expr"]):
            p = dict(p, want=p["want"] * d)
            z = G[c].setdefault(A.key(p), {"part": p, "w": 0.0, "from": []})
            z["w"] += float(r.get("n") or 1) ** .5
            if r.get("key") and r["key"] not in z["from"]:
                z["from"].append(r["key"])
    G["dip"] = {k: dict(v) for k, v in G["fall"].items()}      # the same warnings asked about a smaller, sooner fall
    for c in G:                                         # said both ways: the side he takes more often stays, with what is left of its weight
        for k in list(G[c]):
            o = k[:-2] + ("-1" if k.endswith("+1") else "+1")
            if k in G[c] and o in G[c]:
                a, b = G[c][k], G[c][o]
                win, lose = (k, o) if a["w"] >= b["w"] else (o, k)
                G[c][win]["w"] -= G[c][lose]["w"]
                del G[c][lose]
                if G[c][win]["w"] <= 0:
                    del G[c][win]
    return G


class Breeder:
    """breeds indicators for one claim on 1996-2010 only: it is given nothing later."""

    def __init__(self, desk, claim, pool, start, split, seed):
        self.D, self.claim, self.rng = desk, claim, np.random.default_rng(seed)
        end = split - claim["n"] * 7 // 5
        self.k = np.flatnonzero((desk.days < end))
        ys = [T.outcome(desk.raw(a), claim)[self.k] for a in (WORLD if claim["of"] == "spx" else (claim["of"],))]
        y = ys[0]
        d = desk.days[self.k]
        mid = (start + end) // 2
        self.halves = [np.flatnonzero((d >= a) & (d < b) & np.isfinite(y)) for a, b in ((start, mid), (mid, end))]
        self.ys, self.binary = ys, claim["what"].startswith("fall")
        self.pool, self.PL = [], []
        for g in pool:
            v = desk.place(g["part"])[self.k]
            if np.isfinite(v[self.halves[0]]).mean() > .3 and np.isfinite(v[self.halves[1]]).mean() > .9:
                self.pool.append(g)
                self.PL.append(v)
        self.PL = np.array(self.PL)
        w = np.array([g["w"] for g in self.pool])
        self.w = w / w.sum() if len(w) else w
        self.seen = {}

    def fits(self, c):
        xs = [set(re.split("[/-]", self.pool[i]["part"]["x"])) for i in c]
        return all(not (a & b) for n, a in enumerate(xs) for b in xs[n + 1:])

    def draw(self, n):
        for _ in range(50):
            c = tuple(sorted(int(i) for i in self.rng.choice(len(self.pool), n, replace=False, p=self.w)))
            if self.fits(c):
                return (self.rng.random() < .4 and "all" or "avg",) + c
        return None

    def fitness(self, c):
        """c: (how, gene, gene ...). The weaker half's score, less a point for every part beyond two: plain and steady beats clever."""
        if c not in self.seen:
            how, c, whole = c[0], c[1:], c
            P = self.PL[list(c)]
            import warnings
            with warnings.catch_warnings():
                warnings.simplefilter("ignore")
                g = np.nanmin(P, 0) if how == "all" else np.nanmean(P, 0)
            g[np.isfinite(P).sum(0) < max(2, int(np.ceil(len(c) * (1 if how == "all" else 2 / 3))))] = np.nan
            o = []
            for h in self.halves:
                a = []
                for z in self.ys:
                    q = h[np.isfinite(g[h]) & np.isfinite(z[h])]
                    y = z[q]
                    a.append(np.nan if len(q) < 400 or (self.binary and (y.sum() < 20 or (1 - y).sum() < 20)) else T.order(g[q] * self.claim["dir"], y, self.binary))
                o.append((a[0] + float(np.mean(a))) / 2)
            c, n = whole, len(c)
            self.seen[c] = -1.0 if not np.isfinite(o).all() else min(o) - (n - 2)
        return self.seen[c]

    def breed(self, size=60, rounds=25):
        if len(self.pool) < 4:
            return []
        pop = [c for c in (self.draw(int(self.rng.integers(2, 5))) for _ in range(size * 3)) if c]
        for _ in range(rounds):
            pop = sorted(set(pop), key=self.fitness, reverse=True)[:size // 2]
            kids = []
            for _ in range(size):
                how, *a = pop[int(self.rng.integers(len(pop)))]
                m = self.rng.random()
                if m < .4:
                    a[int(self.rng.integers(len(a)))] = int(self.rng.choice(len(self.pool), p=self.w))
                elif m < .6 and len(a) > 2:
                    a.pop(int(self.rng.integers(len(a))))
                elif m < .8 and len(a) < 4:
                    a.append(int(self.rng.choice(len(self.pool), p=self.w)))
                else:
                    b = pop[int(self.rng.integers(len(pop)))]
                    a = list(self.rng.choice(sorted(set(a) | set(b[1:])), min(4, max(2, len(a))), replace=False))
                a = tuple(sorted(set(int(i) for i in a)))
                if 2 <= len(a) <= 4 and self.fits(a):
                    kids.append((how if self.rng.random() < .85 else {"avg": "all", "all": "avg"}[how],) + a)
            pop += kids
        return sorted(set(pop), key=self.fitness, reverse=True)

    def recipe(self, c):
        g = [self.pool[i] for i in c[1:]]
        return {"how": c[0], "claim": self.claim, "parts": [x["part"] for x in g], "from": sorted({k for x in g for k in x["from"]})[:12], "fit": round(self.fitness(c), 1)}
