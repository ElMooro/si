"""Does Khalid's best setup pay?  Every base, breakout and held retest in every US stock since the record starts, the companies that are gone
included, with only what could be known that day, against similar stocks and the S&P 500 (khalid-bases-record.yml, once a month).

Similar = the same month, the same third by dollars traded, by swings and by the last year's change (27 groups).  Bought at the next month's open.
A stock that stopped trading keeps its last price, less 30% when it went bankrupt or was thrown off its exchange.  Takeover bids are left out the day
they can be told.  t = how sure the gap is, with months that overlap counted once a half-year: 2 or more would be proof.
Reads the private khalid-base-bank/v1/, writes data/khalid-bases/record.json: counts and averages only."""
import os
import sys
import time

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
sys.path[:0] = [os.path.dirname(os.path.abspath(__file__)), os.path.join(ROOT, "aws", "shared")]
import numpy as np  # noqa: E402

import copp_gate as G  # noqa: E402
import kb_cond as Q  # noqa: E402
import kb_core as K  # noqa: E402
from kb_store import BANK, DATA, Store  # noqa: E402

AHEAD, CUT, CAP = (6, 12, 24, 36), .7, 20.0
W = np.lib.stride_tricks.sliding_window_view
VARIANTS = [("As used", {}), ("Flatter base", {"q": .85}), ("Looser base", {"q": 1.2}), ("Range under 2.5 to 1", {"ratio": 2.5}), ("Range up to 4 to 1", {"ratio": 4.0}), ("Bands in tightest tenth", {"tight": .10}),
            ("No band rule", {"tight": 1.0}), ("Softer force", {"force": 1.5}), ("Harder force", {"force": 2.5}), ("Volume 1.5 times", {"vol": 1.5}), ("Volume 3 times", {"vol": 3.0}), ("Retest within 5%", {"touch": 1.05})]


def floor(months):
    return np.array([25e3 * 1.06 ** (int(m[:4]) - 2026) for m in months])


def forward(D, bad):
    """what a buyer at the next month's open had after 6 ... 36 months, the best close in 36 and the worst in 12"""
    a, (n, t) = D["a"], D["a"].shape
    last, col = D["i0"] + D["cnt"] - 1, np.arange(t)[None, :]
    cut = np.array([CUT if last[i] < t - 1 and any(last[i] - 2 <= D["months"].index(m) if m in D["months"] else m > D["months"][-1] for m in bad.get(str(x), ())) else 1.0 for i, x in enumerate(D["names"])])
    f = np.where(col > last[:, None], (a[np.arange(n), last] * cut)[:, None], a)
    en = np.where(col + 1 > last[:, None], np.nan, K.lag(D["ao"], -1))
    F = {h: K.lag(f, -h) / en - 1 for h in AHEAD}
    for h in AHEAD:
        F[h][:, t - h:] = np.nan

    def ahead(fn, k):
        o = np.full(f.shape, np.nan, np.float32)
        o[:, :t - k] = fn(W(f[:, 1:], k, axis=1), axis=-1)
        return o / en - 1
    F["best"], F["worst"] = ahead(np.max, 36), ahead(np.min, 12)
    D["en"] = en
    return F


def groups(D, ok, pin):
    n, t = D["c"].shape
    year = np.log(D["c"]) - K.lag(np.log(D["c"]), 12)
    use = (D["adv"] >= floor(D["months"])[None, :]) & np.isfinite(D["sig36"]) & np.isfinite(year) & ok[:, None] & (D["trd"] >= .5) & np.isfinite(D["en"]) & ~pin
    key = np.full((n, t), -1, np.int64)
    for j in range(t):
        i = np.nonzero(use[:, j])[0]
        if len(i) >= 200:
            third = [np.searchsorted(np.quantile(x[i, j], [1 / 3, 2 / 3]), x[i, j]) for x in (D["adv"], D["sig36"], year)]
            key[i, j] = 27 * j + 9 * third[0] + 3 * third[1] + third[2]
    return key


def peers(F, key):
    top, P = int(key.max()) + 1, {}
    for name, y in [(h, F[h]) for h in AHEAD] + [("worst", F["worst"]), ("x3", np.where(np.isfinite(F["best"]), F["best"] >= 2, np.nan)), ("x5", np.where(np.isfinite(F["best"]), F["best"] >= 4, np.nan))]:
        g = (key >= 0) & np.isfinite(y)
        s, n = np.bincount(key[g], np.clip(y[g], -1, CAP), top), np.bincount(key[g], minlength=top)
        P[name] = np.where(n >= 8, s / np.maximum(n, 1), np.nan)
    return P


def sure(d, t):
    half = t // 6
    m = d.mean()
    e = np.array([(d[half == h] - m).sum() for h in np.unique(half)])
    se = np.sqrt((e ** 2).sum()) / len(d)
    return float(m / se) if se > 0 else None


class Test:
    def __init__(self, s):
        self.s = s
        D = self.D = K.prep(K.dense(s.npz(BANK + "full-sep.npz")))
        raw = s.npz(BANK + "full-sfp.npz")
        self.months, self.T = D["months"], len(D["months"])
        tk = s.js("sharadar-bank/tickers.json.gz")
        import run as U
        who = U.universe(tk, {"cols": ["t", "n", "lev", "bear", "focus", "cat"], "rows": []})
        self.who = [who.get(("sep", str(x))) for x in D["names"]]
        self.ok, self.pin = np.array([bool(x) for x in self.who]), K.pinned(D)
        bad = {}
        for r in s.js("sharadar-bank/actions.json.gz")["rows"]:
            if r[1] in ("bankruptcyliquidation", "regulatorydelisting"):
                bad.setdefault(r[2], []).append(r[0][:7])
        self.bad = bad
        self.F = forward(D, bad)
        self.key = groups(D, self.ok, self.pin)
        self.P = peers(self.F, self.key)
        i = [str(x) for x in raw["names"]].index("SPY")
        at = np.r_[0, np.cumsum(raw["cnt"])]
        spy = {k: np.full(self.T, np.nan) for k in ("a", "ao")}
        m = raw["m"][at[i]:at[i + 1]].astype(int)
        for k in spy:
            spy[k][m] = raw[k][at[i]:at[i + 1]]
        self.spy = spy["a"]
        self.S = {h: np.r_[spy["a"][h:] / np.r_[spy["ao"][1:], np.nan][:self.T - h] - 1, np.full(h, np.nan)] for h in AHEAD}
        self.worst_spy = np.array([np.nanmin(spy["a"][j + 1:j + 13]) / spy["ao"][j + 1] - 1 if j + 13 <= self.T else np.nan for j in range(self.T)])
        self.year = np.array([int(x[:4]) for x in self.months])
        self.rules()

    def rules(self):
        """the one Copp switch's rule, as it stood at each month's end"""
        f = self.s.js(BANK + "falls.json.gz")

        def line(rows):
            sw, out = G.switches(rows), np.full(self.T, np.nan)
            for j, m in enumerate(self.months):
                past = [x for x in sw if x[0][:7] <= m]
                if past:
                    out[j] = 1.0 if past[-1][1] == "r" else 0.0
            return out

        def px(sym):
            return [(r[0], r[1]) for r in self.s.js("asset-returns-bank/%s.json.gz" % sym).get("px") or self.s.js("asset-returns-bank/%s.json.gz" % sym)["rows"] if r[1]]
        self.up, self.dxy = line([(d, p) for d, p in f["spx"]]), line(px("DX-Y.NYB"))
        sec = {t: line(px(t)) for t in sorted(set(G.SECTOR_FUND.values()))}
        none = np.full(self.T, np.nan)
        self.sec = np.stack([sec.get(G.SECTOR_FUND.get((w or {}).get("se")), none) for w in self.who])
        self.spans, self.ep = f["spans"], self.s.npz(BANK + "full-sep.npz")["ep"]
        self.se = np.array([[np.nan if v is None else v for v in r] for r in f["spy"]])

    def three(self, a, t):
        return self.up[t] == 1 and self.sec[a, t] == 1 and self.D["g"][a, t] == 1

    def four(self, a, t):
        return self.three(a, t) and self.dxy[t] == 0

    def events(self, R=K.RULES, B=None):
        B = B or K.bases(self.D, R)
        E = K.breakouts(self.D, B, R, self.ok)
        for e in E:
            e["first"], e["held"], e["fail"] = K.after(self.D, e, R)
        return B, E

    def stat(self, ev, few=15):
        """one row of figures for [(name, month, event)]"""
        ev = [x for x in ev if self.key[x[0], x[1]] >= 0]
        if len(ev) < few:
            return {"n": len(ev)}
        a, t = np.array([x[0] for x in ev]), np.array([x[1] for x in ev])
        k, o = self.key[a, t], {"n": len(ev)}
        for h in AHEAD[1:3]:
            x, p = np.clip(self.F[h][a, t], -1, CAP), self.P[h][k]
            g = np.isfinite(x) & np.isfinite(p)
            if g.sum() < few:
                continue
            o.update({"avg%d" % h: 100 * x[g].mean(), "mid%d" % h: 100 * np.median(x[g]), "peer%d" % h: 100 * p[g].mean(), "gap%d" % h: 100 * (x - p)[g].mean(), "t%d" % h: sure((x - p)[g], t[g]), "spx%d" % h: 100 * np.nanmean(self.S[h][t[g]]),
                      "lost%d" % h: 100 * (x[g] < 0).mean()})
        w = self.F["worst"][a, t]
        g = np.isfinite(w)
        o.update(dip=100 * np.median(w[g]), dip_peer=100 * np.nanmean(self.P["worst"][k[g]]), dip_spx=100 * np.nanmedian(self.worst_spy[t[g]])) if g.any() else None
        b = self.F["best"][a, t]
        g = np.isfinite(b)
        if g.sum() >= few:
            o.update(x3=100 * (b[g] >= 2).mean(), x3_peer=100 * np.nanmean(self.P["x3"][k[g]]), x5=100 * (b[g] >= 4).mean(), x5_peer=100 * np.nanmean(self.P["x5"][k[g]]))
        e = [x[2] for x in ev if x[2] is not None and x[2]["b"] + 36 < self.T]
        if len(e) >= few:
            o["failed"] = 100 * sum(1 for x in e if x["fail"] is not None) / len(e)
        return {q: (v if isinstance(v, int) else round(float(v), 1)) for q, v in o.items() if v is not None and np.isfinite(v)}

    def halves(self, ev):
        return {"old": self.stat([x for x in ev if self.year[x[1]] < 2011]), "new": self.stat([x for x in ev if self.year[x[1]] >= 2011])}

    def book(self, ev, hold=24):
        """equal money in every open name, held 24 months or until a close under the middle of the old range; costs by size; cash earns nothing"""
        D, T = self.D, self.T
        R, n, last = np.zeros(T), np.zeros(T), D["i0"] + D["cnt"] - 1
        for a, t, e in ev:
            if self.key[a, t] < 0 or t + 1 >= T or not np.isfinite(D["ao"][a, t + 1]):
                continue
            usd = D["adv"][a, t] / 1.06 ** (self.year[t] - 2026)
            cost, mid = .015 if usd < 2.5e5 else .005 if usd < 2.5e6 else .002, (e["P"] * e["B"]) ** .5
            for q in range(t + 1, min(t + 1 + hold, T)):
                if q > last[a]:
                    break
                x = D["a"][a, q] / (D["ao"][a, q] if q == t + 1 else D["a"][a, q - 1]) - 1 - (cost if q == t + 1 else 0)
                gone = q == last[a] and last[a] < T - 1
                if gone and str(D["names"][a]) in self.bad:
                    x = (1 + x) * CUT - 1
                out = gone or q == t + hold or D["c"][a, q] < mid
                x -= cost if out else 0
                if np.isfinite(x):
                    R[q] += min(x, CAP)
                    n[q] += 1
                if out:
                    break
        r = np.where(n > 0, R / np.maximum(n, 1), 0)
        s = np.r_[np.nan, self.spy[1:] / self.spy[:-1] - 1]
        i, j = self.months.index("2002-01"), self.months.index("2011-01")

        def yr(x):
            return round(100 * (float(np.prod(1 + x)) ** (12 / len(x)) - 1), 1)

        def deep(x):
            c = np.cumprod(1 + x)
            return round(100 * float((c / np.maximum.accumulate(c) - 1).min()), 0)
        return {"old": yr(r[i:j]), "old_spx": yr(s[i:j]), "new": yr(r[j:]), "new_spx": yr(s[j:]), "deep": deep(r[i:]), "deep_spx": deep(s[i:]), "names": int(np.median(n[i:]))}


def pts(v):
    return "%+.1f points" % v if abs(v) >= .05 else "nothing"


def compare(doc, a, b, stage="first"):
    """('helped' | 'mixed' | 'hurt' | None, gaps): condition a against b over similar stocks, in both halves"""
    w = {x["id"]: x[stage] for x in doc["with"]}
    g = [(w[a][h].get("gap12"), w[b][h].get("gap12")) for h in ("old", "new")]
    if any(v is None for q in g for v in q):
        return None, g
    d = [x - y for x, y in g]
    return ("helped" if min(d) > 1 else "hurt" if max(d) < -1 else "mixed"), g


def verdict(doc):
    """the test in plain sentences, written from its own figures each time it runs"""
    st, w, out = doc["stages"]["first"], {x["id"]: x["first"] for x in doc["with"]}, []
    o, n = st["old"], st["new"]
    small = max(abs(o["gap12"]), abs(n["gap12"])) < 3
    out.append("%s breakouts, %s of them with a retest that held. Bought at the first one, the stock made %.0f%% in a year since 2011 against %.0f%% for similar stocks and %.0f%% for the S&P 500: on its own the setup %s." % (
        format(doc["counts"]["breakouts"], ","), format(doc["counts"]["first"], ","), n["avg12"], n["peer12"], n["spx12"], "does no better than similar stocks" if small else "did better" if min(o["gap12"], n["gap12"]) > 0 else "was no steady help"))
    k, g = compare(doc, "three", "spx")
    t = w["three"]
    if g[0][0] is not None and g[1][0] is not None:
        sure_ = min(abs(t["old"].get("t12") or 0), abs(t["new"].get("t12") or 0)) >= 2
        out.append("With the S&P 500, the sector and the stock itself all rising in Copp it made %s a year over similar stocks to 2010 and %s since%s." % (pts(g[0][0]), pts(g[1][0]), ", and that is proof" if sure_ else ", promising but not proof yet" if min(g[0][0], g[1][0]) > 1 else ", so no steady help"))
    k, g = compare(doc, "double", "single")
    if k:
        sure_ = min(abs(w["double"][h].get("t12") or 0) for h in ("old", "new")) >= 2
        out.append("A finished double bottom %s: a year after the retest names with one were %s and %s against similar stocks (to 2010, since 2011), names without one %s and %s%s." % (
            {"helped": "raised the odds in both halves", "hurt": "did not help, names without one did better in both halves", "mixed": "helped in one half and not in the other, so it is no proof"}[k], pts(g[0][0]), pts(g[1][0]), pts(g[0][1]), pts(g[1][1]), ", promising but not proof yet" if k == "helped" and not sure_ else ""))
        both = w.get("threedouble") or {}
        v = [(both.get(h) or {}).get("gap12") for h in ("old", "new")]
        if k == "helped" and None not in v:
            out.append("With a double bottom and all three rising in Copp together it was %s and %s." % (pts(v[0]), pts(v[1])))
        gaps = {}
        for x in doc["crises"]:
            if (x["double"] or {}).get("gap12") is not None:
                gaps.setdefault(x["crisis"], []).append(x["double"]["gap12"])
        bad = [q for q, v in gaps.items() if max(v) < 0]
        if k == "helped" and bad:
            out.append("It was no shield in a crisis: around %s even names with a double bottom did worse than similar stocks." % " and ".join(sorted(bad)))
    c = [x for x in doc["crises"] if x["crisis"] == "2008"]
    if c and not any((x["open"] or {}).get("n") for x in c):
        out.append("In the 2008 crisis every one of its %d signals came while your rules were shut." % sum(x["all"]["n"] for x in c))
    c = [x for x in doc["crises"] if x["crisis"] == "1998" and x["stage"] == "held" and (x["all"] or {}).get("avg12") is not None]
    if c:
        a = c[0]["all"]
        out.append("In 1998 %d retests that held made %.0f%% in a year against %.0f%% for similar stocks and %.0f%% for the S&P 500; that year can only be read on stocks still listed today, without their volume." % (a["n"], a["avg12"], a["peer12"], a["spx12"]))
    return out


def main():
    t0, s = time.time(), Store()
    T = Test(s)
    D, M = T.D, T.months
    print("ready %.0fs" % (time.time() - t0), flush=True)
    B, E = T.events()
    tight = (B[0] > 0) & (D["bbp"] <= K.RULES["tight"]) & T.ok[:, None]
    inside = []
    for a in np.nonzero(tight.any(1))[0]:
        p = -99
        for b in np.nonzero(tight[a])[0]:
            if b - p >= 12:
                inside.append((a, b, None))
                p = b
    out = [(e["a"], e["b"], e) for e in E]
    first = [(e["a"], e["held"][0], e) for e in E if e["held"]]
    held = [(e["a"], h, e) for e in E for h in e["held"]]
    use = {"inside": inside, "breakout": out, "first": first, "held": held}
    doc = {"stages": {k: T.halves(v) for k, v in use.items()}, "counts": {"breakouts": int(sum(T.key[x[0], x[1]] >= 0 for x in out)), "back": sum(1 for e in E if e["first"] and T.key[e["a"], e["b"]] >= 0), "first": int(sum(T.key[x[0], x[1]] >= 0 for x in first)),
           "failed": sum(1 for e in E if e["fail"] is not None and T.key[e["a"], e["b"]] >= 0), "pinned": sum(bool(T.pin[x[0], x[1]]) for x in out)}}
    # ---- his extras and his hard rules
    names = [str(x) for x in D["names"]]
    evs = {(a, t) for a, t, _ in out + held}
    sf = s.many({"sharadar-bank/sf1/t/%s.json.gz" % names[a].replace("/", "_") for a, _ in evs})
    import calendar
    import datetime as dt

    import kb_build as Y
    import run as U

    def end(t):
        m = M[t]
        return "%s-%02d" % (m, calendar.monthrange(int(m[:4]), int(m[5:]))[1])

    def num(d):
        return dt.date.fromisoformat(d).toordinal()
    flows, memo = {t: Q.creations(v) for t, v in U.fund_counts(s).items()}, {}
    F = {}
    for a, t in evs:
        w, x = T.who[a], {}
        x["firm"], x["fast"], _ = Q.firm_fast(T.ep[a], T.se, T.spans, end(t), num)
        q = sf.get("sharadar-bank/sf1/t/%s.json.gz" % names[a].replace("/", "_"))
        x["sales"] = Y.sales(q, end(t))[0] if q else None
        fs = tuple(Q.funds_of(w["ind"], w["se"], flows))
        if fs and fs not in memo:
            memo[fs] = Q.money(flows, fs, M)
        x["money"] = memo[fs][1][t] if fs else None
        F[a, t] = x

    def two(x):
        return D["dw"][x[0], x[1]] == 2 or D["dm"][x[0], x[1]] == 2

    def has(k, f):
        return lambda x: F[x[0], x[1]][k] is not None and np.isfinite(F[x[0], x[1]][k]) and f(F[x[0], x[1]][k])
    conds = [("three", "S&P 500, sector and stock all rising in Copp", lambda x: T.three(x[0], x[1])), ("four", "All of that, and the dollar not rising", lambda x: T.four(x[0], x[1])),
             ("shut", "At least one of the four rules shut", lambda x: not T.four(x[0], x[1])), ("spx", "S&P 500 falling in Copp", lambda x: T.up[x[1]] == 0), ("sector", "Sector falling in Copp", lambda x: T.sec[x[0], x[1]] == 0),
             ("own", "The stock itself falling in Copp", lambda x: D["g"][x[0], x[1]] == 0), ("dxy", "Dollar rising in Copp", lambda x: T.dxy[x[1]] == 1),
             ("double", "A double bottom finished in the last half year", lambda x: two(x)), ("single", "No finished double bottom", lambda x: not two(x)),
             ("doubleweek", "Double bottom on weekly closes", lambda x: D["dw"][x[0], x[1]] == 2), ("doublemonth", "Double bottom on monthly closes", lambda x: D["dm"][x[0], x[1]] == 2),
             ("threedouble", "All three rising in Copp, with a double bottom", lambda x: T.three(x[0], x[1]) and two(x)), ("threesingle", "All three rising in Copp, without one", lambda x: T.three(x[0], x[1]) and not two(x)),
             ("firm", "Took half the market's falls or less", has("firm", lambda v: v <= Q.FIRM)), ("fast", "Back sooner than the S&P 500 after most falls", has("fast", lambda v: v > .5)),
             ("money", "Money into its industry's funds, top fifth of three years", has("money", lambda v: v >= .8)), ("sales", "Sales growing 10% or more", has("sales", lambda v: v >= 10)),
             ("years", "Base of five years or more", lambda x: x[2]["L"] >= 60), ("volume", "Three times the usual volume or more", lambda x: x[2]["vol"] >= 3)]
    doc["with"] = [dict(id=i, name=n, breakout=T.halves([x for x in out if f(x)]), first=T.halves([x for x in first if f(x)])) for i, n, f in conds]
    print("conditions %.0fs" % (time.time() - t0), flush=True)
    # ---- what the rules shut and when they open again
    doc["shut"] = {}
    for lab, ev in (("breakout", out), ("first", first), ("held", held)):
        v, r = [x for x in ev if T.key[x[0], x[1]] >= 0], {}
        for k, f in (("spx", lambda a, t: T.up[t] == 1), ("sector", lambda a, t: T.sec[a, t] == 1), ("own", lambda a, t: D["g"][a, t] == 1), ("dxy", lambda a, t: T.dxy[t] == 0), ("any", T.four)):
            no = [(a, t) for a, t, _ in v if not f(a, t)]
            w = [(q - t, D["c"][a, q] / D["c"][a, t] - 1) for a, t in no for q in [next((q for q in range(t + 1, T.T) if f(a, q)), None)] if q and np.isfinite(D["c"][a, q])]
            r[k] = {"shut": len(no), "of": len(v), "months": float(np.median([x[0] for x in w])) if w else None, "price": round(100 * float(np.median([x[1] for x in w])), 1) if w else None}
        doc["shut"][lab] = r
    # ---- the crises he names
    doc["crises"] = []
    for nm, a_, b_ in (("2008", "2008-01", "2009-03"), ("2019-20", "2019-09", "2020-03")):
        i, j = M.index(a_), M.index(b_)
        for lab, ev in (("breakout", out), ("held", held)):
            v = [x for x in ev if i <= x[1] <= j]
            doc["crises"].append(dict(crisis=nm, stage=lab, all=T.stat(v, 5), open=T.stat([x for x in v if T.four(x[0], x[1])], 5), double=T.stat([x for x in v if two(x)], 5), single=T.stat([x for x in v if not two(x)], 5)))
    old = s.js(BANK + "crisis-1998.json.gz", True)
    if old:
        doc["crises"] = old["rows"] + doc["crises"]
    doc["book"] = [dict(name=n, **T.book(v)) for n, v in (("Every breakout", out), ("Every first held retest", first), ("First held retests, three Copps rising", [x for x in first if T.three(x[0], x[1])]),
                                                         ("First held retests, all four rules open", [x for x in first if T.four(x[0], x[1])]), ("Breakouts, all four rules open", [x for x in out if T.four(x[0], x[1])]))]
    doc["variants"] = []
    for n, v in VARIANTS:
        R = dict(K.RULES, **v)
        _, e = T.events(R, None if {"q", "ratio"} & set(v) else B)
        f = [(x["a"], x["held"][0], x) for x in e if x["held"]]
        doc["variants"].append(dict(name=n, breakout=T.halves([(x["a"], x["b"], x) for x in e]), first=T.halves(f), three=T.halves([x for x in f if T.three(x[0], x[1])])))
    print("variants %.0fs" % (time.time() - t0), flush=True)
    doc["cases"] = []
    for t in ("ESOA", "MNST", "CELH", "TSLA", "AXON", "DECK", "POWL", "NVDA", "AAPL", "MSFT"):
        if t not in names:
            continue
        i = names.index(t)
        mine = [e for e in E if e["a"] == i]
        for e in mine:
            def at(q):
                a, b = D["a"][i], min(T.T - 1, q + 36)
                shut = [k for k, ok in (("spx", T.up[q] == 1), ("sector", T.sec[i, q] == 1), ("own", D["g"][i, q] == 1), ("dxy", T.dxy[q] == 0)) if not ok]
                return {"m": M[q], "px": Y.sig(D["c"][i, q]), "shut": shut, "double": bool(D["dw"][i, q] == 2 or D["dm"][i, q] == 2), "best": round(float(np.nanmax(a[q:b + 1]) / a[q]), 1)}
            doc["cases"].append({"t": t, "n": U.nice(T.who[i]["n"]) if T.who[i] else t, "yrs": e["L"] / 12, "top": Y.sig(e["P"]), "bo": at(e["b"]), "held": [at(h) for h in e["held"]], "fail": M[e["fail"]] if e["fail"] is not None else None})
        if not mine:
            doc["cases"].append({"t": t, "n": U.nice(T.who[i]["n"]) if T.who[i] else t, "miss": True})
    doc.update(generated_at=time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), first=M[min(x[1] for x in out)], last=M[-1], stocks=int(T.ok.sum()), gone=int((T.ok & (D["i0"] + D["cnt"] < T.T)).sum()), rules=dict(K.RULES))
    doc["verdict"] = verdict(doc)
    print("record KB", s.put(DATA + "record.json", doc) // 1000, "%.0fs" % (time.time() - t0))
    return doc


if __name__ == "__main__":
    main()
