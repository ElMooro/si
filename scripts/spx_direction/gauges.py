"""gauges - the tools professionals use to call where the S&P 500 goes next, each worked out from free public files or from documents
JustHodl already writes (Khalid, 2026-12-31: "Keep adding popula tools and metrics that  hedge funds and institutions use to predict
direction of future sp500 moves").

A gauge is a list of (day it is for, day it was out, reading) and one claim fixed before any test: `up` = +1 when a high reading is said
to come before a rising S&P 500, -1 when a low one is. The claim is the one its users make (the note says who), never what the test liked.
`redrawn`: its publisher works the past out anew, so its old readings know a little more than was known then; the page says so.
Pure functions over what read.py brings: no network here."""
from __future__ import annotations

from datetime import date, timedelta
import bisect
import math

import numpy as np

EPOCH = date(1970, 1, 1)


def dn(s):
    s = str(s)
    return (date(int(s[:4]), int(s[5:7]), int(s[8:10]) if len(s) >= 10 else 1) - EPOCH).days


def ds(n):
    return (EPOCH + timedelta(days=int(n))).isoformat()


def month_end(m):
    y, k = int(m[:4]), int(m[5:7])
    return (date(y + (k == 12), k % 12 + 1, 1) - EPOCH).days - 1


# ---- small tools over [(day, value)] --------------------------------------------------------------------------------------------
def clean(p):
    return sorted({int(a): float(b) for a, b in p if b is not None and math.isfinite(float(b))}.items())


def fr(rows):
    return clean((dn(a), b) for a, b in rows)


def at(p, day, old=400):
    """the last reading on or before a day, None when it is older than `old` days."""
    i = bisect.bisect_right(p, (day, float("inf"))) - 1
    return p[i][1] if i >= 0 and day - p[i][0] <= old else None


def mean(p, n):
    v = np.array([b for _, b in p])
    if len(v) < n:
        return []
    c = np.cumsum(np.insert(v, 0, 0.0))
    return [(p[i][0], (c[i + 1] - c[i + 1 - n]) / n) for i in range(n - 1, len(p))]


def change(p, days, pct=True, slack=20):
    """change against the reading `days` calendar days earlier."""
    out, t = [], [a for a, _ in p]
    for a, v in p:
        i = bisect.bisect_right(t, a - days) - 1
        if i >= 0 and a - days - t[i] <= slack and (not pct or p[i][1] > 0):
            out.append((a, (v / p[i][1] - 1) * 100 if pct else v - p[i][1]))
    return out


def both(a, b, f, old=7):
    out = []
    for d, v in a:
        w = at(b, d, old)
        if w is not None:
            x = f(v, w)
            if x is not None:
                out.append((d, x))
    return out


def lag(p, n):
    """[(day for, day out, value)] with the same delay for every reading."""
    return [(a, a + n, v) for a, v in p]


def months(p, n, span=0):
    """monthly (span 1) or quarterly (3) figures stamped on their first day: shown at the end of the span, out n days after that first day."""
    def end(a):
        y, m = divmod(int(ds(a)[:4]) * 12 + int(ds(a)[5:7]) - 1 + span - 1, 12)
        return month_end("%04d-%02d" % (y, m + 1))
    return [(end(a) if span else a, a + n, v) for a, v in p]


def vintage(rows, how, need=1):
    """readings as first known. rows: every vintage (month, first day valid, last day valid, value); how({month: value}) -> (month, reading)
    worked out inside one day's figures. -> [(month's last day, day out, reading)], a new entry only when a new month arrives."""
    by, ev = {}, sorted({r[1] for r in rows})
    for o, a, b, v in rows:
        by.setdefault(o, []).append((a, b, v))
    obs, out, last = sorted(by), [], None
    for day in ev:
        now = {}
        for o in obs[max(0, bisect.bisect_left(obs, day) - 40):bisect.bisect_left(obs, day)]:
            for a, b, v in by[o]:
                if a <= day <= b:
                    now[o] = v
        if len(now) < need:
            continue
        r = how(now)
        if r and r[1] is not None and r[0] != last:
            out.append((month_end(r[0]), dn(day), r[1]))
            last = r[0]
    return out


def back(o, n):
    y, m = int(o[:4]), int(o[5:7]) - n
    while m < 1:
        y, m = y - 1, m + 12
    return "%04d-%02d-01" % (y, m)


def growth(n, pct=True):
    def f(now):
        o = max(now)
        p = now.get(back(o, n))
        return (o, None if not p else (now[o] / p - 1) * 100 if pct else now[o] - p)
    return f


def join(old, new):
    """old readings up to the first day the newer, better kept ones were out."""
    return [x for x in old if x[1] < new[0][1]] + new if new else old


def place(p, years=3):
    """each reading's place (0 to 100) among all readings out by its own day. -> [(day out, place)]"""
    s, out, first = [], [], None
    for _, k, v in sorted(p, key=lambda x: x[1]):
        bisect.insort(s, v)
        first = k if first is None else first
        if k - first >= 365 * years:
            out.append((k, 100.0 * (bisect.bisect_left(s, v) + bisect.bisect_right(s, v)) / 2 / len(s)))
    return out


# ---- the gauges -----------------------------------------------------------------------------------------------------------------
def forward_gap(gsw, bill):
    """the Fed Board's near-term forward spread (Engstrom and Sharpe): the 3-month rate markets expect six quarters from now less today's."""
    b, out = fr(bill), []
    for d, b0, b1, b2, b3, t1, t2 in gsw:
        if None in (b0, b1, b2, b3, t1, t2) or not t1 or not t2:
            continue
        n = np.linspace(1.5, 1.75, 6)
        f = b0 + b1 * np.exp(-n / t1) + b2 * n / t1 * np.exp(-n / t1) + b3 * n / t2 * np.exp(-n / t2)
        w = at(b, dn(d), 5)
        if w is not None:
            out.append((dn(d), float(f.mean()) - w))
    return clean(out)


def cuts(doc):
    """of the world's central banks, the share that cut over the last six months less the share that raised."""
    M = {}
    for x in (doc.get("monthly") or {}).values():
        y, m = int(x["start"][:4]), int(x["start"][5:7])
        for i, v in enumerate(x["v"]):
            k = y * 12 + m - 1 + i
            if v is not None and i >= 6 and x["v"][i - 6] is not None:
                M.setdefault(k, []).append((v < x["v"][i - 6] - .01) * 1 - (v > x["v"][i - 6] + .01) * 1)
    return clean((month_end("%04d-%02d" % (k // 12, k % 12 + 1)), 100.0 * sum(v) / len(v)) for k, v in M.items() if len(v) >= 15)


def season(px):
    """what the next six months did on average from this month of the year and this half of the president's term, earlier years only."""
    M = {}
    for a, v in px:
        M[ds(a)[:7]] = v                                                # the month's last close
    ks = sorted(M)
    ret = {k: M[ks[i + 6]] / M[k] - 1 for i, k in enumerate(ks[:-6])}
    out, done = [], []
    cyc = lambda k: (int(k[:4]) % 4) * 2 + (int(k[5:7]) > 6)            # noqa: E731
    for i, k in enumerate(ks):
        if i >= 6:
            done.append((ks[i - 6], ret[ks[i - 6]]))
        if len(done) >= 240:
            a = np.array([r for _, r in done])
            m = np.array([r for q, r in done if q[5:7] == k[5:7]])
            c = np.array([r for q, r in done if cyc(q) == cyc(k)])
            out.append((month_end(k), 100.0 * (m.mean() + c.mean() - a.mean())))
    return clean(out)


def world(doc, keep=None):
    """share of stock markets abroad above their own 40-week average."""
    t = [dn(w) for w in doc["weeks"]]
    n, up = np.zeros(len(t)), np.zeros(len(t))
    for k, v in doc["markets"].items():
        if not k.startswith("^") or k in ("^GSPC", "^NDX", "^IXIC", "^DJI", "^RUT"):
            continue
        x = np.array([np.nan if z is None else z for z in v], float)
        for i in range(39, len(x)):
            w = x[i - 39:i + 1]
            if np.isfinite(w).all():
                n[i] += 1
                up[i] += w[-1] > w.mean()
    return clean((t[i], 100 * up[i] / n[i]) for i in range(len(t)) if n[i] >= 12)


OWE = ("BCNSDODNS", "CMDEBT", "FGSDODNS", "SLGSDODNS", "DODFFSWCMI")       # what households, companies, governments and the rest of the world owe


def z1(S):
    """the Fed's quarterly accounts: how much of everyone's money sits in stocks, new shares less buybacks, cash against stocks, dealers' leverage."""
    F = {k: dict(S.fred(k)) for k in ("NCBEILQ027S", "FBCELLQ027S", "BCNSDODNS", "CMDEBT", "FGSDODNS", "SLGSDODNS", "NCBCEBQ027S", "DODFFSWCMI", "MMMFFAQ027S", "BOGZ1FL664090005Q", "BOGZ1FL665080003Q")}
    q = sorted(F["NCBEILQ027S"])
    eq = {d: (F["NCBEILQ027S"][d] + F["FBCELLQ027S"].get(d, 0)) / 1000 for d in q}                  # $ billions
    debt = lambda d: sum(F[k][d] for k in OWE) / 1000        # noqa: E731
    alloc = [(dn(d), 100 * eq[d] / (eq[d] + debt(d))) for d in q if all(d in F[k] for k in OWE)]
    iss = [(dn(q[i]), 100 * np.mean([F["NCBCEBQ027S"][x] for x in q[i - 3:i + 1]]) / F["NCBEILQ027S"][q[i]]) for i in range(3, len(q)) if all(x in F["NCBCEBQ027S"] for x in q[i - 3:i + 1])]
    cash = [(dn(d), 100 * F["MMMFFAQ027S"][d] / 1000 / eq[d]) for d in q if d in F["MMMFFAQ027S"] and d >= "1980"]
    lev = [(dn(d), F["BOGZ1FL664090005Q"][d] / F["BOGZ1FL665080003Q"][d]) for d in q if F["BOGZ1FL665080003Q"].get(d) and d >= "1968"]
    return alloc, iss, cash, lev


def risk_mix(S, cape):
    """the bear market risk mix strategists publish: five slow readings, each as its place in its own past, averaged. High = late in the cycle."""
    core = S.vint("CPILFESL")
    parts = [place([(a, k, v) for a, k, v in cape]),
             place(lag(both(fr(S.fred("DGS3MO")), fr(S.fred("DGS10")), lambda a, b: a - b), 1)),                # flat or upside-down curve = high
             place(months(fr(S.fred("GACDFSA066MSFRBPHI")), 21)),
             [(k, 100 - v) for k, v in place(vintage(S.vint("UNRATE"), lambda n: (max(n), n[max(n)])), 1)],      # low unemployment = high
             place(vintage(core, growth(12)), 1)]
    days, out = sorted({min(k, S.today) for k, _ in parts[2]} | {min(k, S.today) for k, _ in parts[0]}), []
    for d in days:
        v = [at(p, d, 100) for p in parts]
        v = [x for x in v if x is not None]
        if len(v) >= 4:
            out.append((d, float(np.mean(v))))
    return clean(out)


def ema(p, n):
    out, e, k = [], None, 2 / (n + 1)
    for a, v in p:
        e = v if e is None else e + k * (v - e)
        out.append((a, e))
    return out


def top_of(p, n):
    v = [b for _, b in p]
    return [(p[i][0], max(v[max(0, i - n + 1):i + 1])) for i in range(len(p))]


def positions(S, k):
    """net futures as a share of open contracts, four-week average: in the weeks contracts are rolled over everyone holds two at once."""
    R = S.doc("data/smart-money-reads/history.json")
    return lag(mean(clean((dn(w), v) for w, v in zip(R["weeks"], R["cols"][k]) if v is not None), 4), 0)


def flows(S, part, k):
    x = S.doc("data/systematic-flows/history.json")[part]
    return lag(clean((dn(a), b) for a, b in zip(x["dates"], x["cols"][k] if part == "cta" else x[k])), 1)


def dark(S, k):
    x = S.doc("data/dix-history.json")
    return lag(mean(clean((dn(a), b) for a, b in zip(x["dates"], x[k])), 5), 1)


def insiders(S):
    x = S.doc("data/insider-history.json")
    a, b = x["monthly_columns"].index("buyers"), x["monthly_columns"].index("sellers")
    r = [(month_end(q[0]), q[a], q[b]) for q in x["monthly"]]
    out = []
    for k in range(2, len(r)):
        n = sum(q[1] + q[2] for q in r[k - 2:k + 1])
        d = min(r[k][0], S.today)                                        # the running month stands at today
        out.append((d, d + 3, 100.0 * sum(q[1] for q in r[k - 2:k + 1]) / n))
    return out


def money_growth(S):
    g, c = vintage(S.vint("M2SL"), growth(12)), sorted((k, v) for _, k, v in vintage(S.vint("CPIAUCSL"), growth(12)))
    return [(d, k, v - at(c, k, 100)) for d, k, v in g if at(c, k, 100) is not None]


def premium(S):
    e = [r.split(",") for r in S.free("ebp").strip().splitlines()[1:]]
    return months([(dn(r[0]), float(r[2])) for r in e if len(r) > 2 and r[2] not in ("", "NA")], 38, 1)


def conditions(S):
    return lag(mean(clean((dn(r[0].replace(":", "-")), float(r[1])) for r in S.free("ads")[1:] if r[0] and r[1]), 5), 8)


def news(S):
    return lag(clean((int(float(r[0])) - 25569, float(r[1])) for r in S.free("news")[1:] if r[0] and r[1]), 7)


def chicago(S):
    v = S.vint("CFNAIMA3")
    return join([(month_end(m[:7]), dn(m) + 55, x) for m, x in first(v)], vintage(v, lambda n: (max(n), n[max(n)])))


def permits(S):
    v = S.vint("PERMIT")
    return join([(month_end(ds(a)[:7]), a + 48, x) for a, x in change(fr(first(v)), 365)], vintage(v, growth(12)))


def surprises(S):
    s = S.doc("data/surprise-index.json")["history"]
    return lag(clean((dn(a), b) for a, b in zip(s["days"], s["series"]["US"]["g"])), 1)


def cycle(S):
    cape = [(month_end(r[0]), month_end(r[0]) + 5, r[4]) for r in S.doc("data/sp500-money.json")["shiller"] if r[4] and r[0] >= "1950"]
    return lag(risk_mix(S, cape), 0)


def insurance(S):
    z = S.doc("data/quant-tools/market.json")
    return lag(clean((dn(a), b) for a, b in zip(z["d"], z["vrp"])), 1)


def rel(S, a, b, n=182):
    """how much one market beat another over about six months, in %."""
    return lag(change(both(clean(S.px(a)), clean(S.px(b)), lambda x, y: x / y, 5), n), 0)


def momentum(S):
    p = clean(S.px("^GSPC"))
    return [(p[i][0], p[i][0], (p[i - 21][1] / p[i - 252][1] - 1) * 100) for i in range(252, len(p))]


def coppock(S):
    m = {}
    for a, v in clean(S.px("^GSPC")):
        m[ds(a)[:7]] = (a, v)
    k = sorted(m)
    r = [(m[k[i]][0], (m[k[i]][1] / m[k[i - 14]][1] + m[k[i]][1] / m[k[i - 11]][1] - 2) * 100) for i in range(14, len(k))]
    return lag([(r[i][0], sum(r[i - j][1] * (10 - j) for j in range(10)) / 55) for i in range(9, len(r))], 0)


def above20(S):
    L = S.doc("data/sp500-levels.json")
    a, n = L["cols"].index("a20"), L["cols"].index("n50")
    return clean((dn(r[0]), 100 * r[a] / r[n]) for r in L["rows"] if r[a] is not None and (r[n] or 0) >= 100)


# id: (+1 a high reading is said to come before a rising S&P 500, -1 a low one; its past is redrawn by its publisher; readings)
f = lambda S, k: fr(S.fred(k))                                           # noqa: E731
px = lambda S, k: clean(S.px(k))                                         # noqa: E731
RULES = {
    "spcta": (1, 0, lambda S: flows(S, "cta", "SPX")), "spvct": (-1, 0, lambda S: flows(S, "vol_control", "exposure")),
    "spam": (-1, 0, lambda S: positions(S, "am_net")), "splev": (1, 0, lambda S: positions(S, "lev_net")), "spspec": (-1, 0, lambda S: positions(S, "spec_net")),
    "spmgn": (-1, 0, lambda S: lag(change(clean((month_end(k), v) for k, v in S.doc("data/warm/finra-margin/history.json").items()), 365, slack=40), 26)),
    "spdix": (1, 0, lambda S: dark(S, "dix_pct")), "spgex": (-1, 0, lambda S: dark(S, "gex_billions")), "spins": (1, 0, insiders),
    "spalloc": (-1, 0, lambda S: months(z1(S)[0], 165, 3)), "spiss": (-1, 0, lambda S: months(z1(S)[1], 165, 3)), "spcash": (1, 0, lambda S: months(z1(S)[2], 165, 3)), "spbd": (-1, 0, lambda S: months(z1(S)[3], 165, 3)),
    "spcuts": (1, 0, lambda S: lag(cuts(S.doc("data/central-banks/history.json")), 1)), "spfed": (-1, 0, lambda S: lag(change(mean(f(S, "DFF"), 5), 365, False), 1)),
    "spntfs": (1, 0, lambda S: lag(forward_gap(S.free("gsw"), S.fred("DGS3MO")), 5)), "sp10y3m": (1, 0, lambda S: lag(both(f(S, "DGS10"), f(S, "DGS3MO"), lambda a, b: a - b), 1)),
    "sp10ch": (-1, 0, lambda S: lag(change(f(S, "DGS10"), 182, False), 1)), "sptp": (1, 1, lambda S: lag(f(S, "THREEFYTP10"), 7)), "spm2": (1, 0, money_growth),
    "spdol": (-1, 0, lambda S: lag(change(px(S, "DX-Y.NYB"), 182), 0)), "spebp": (-1, 1, premium), "spsloos": (-1, 0, lambda S: months(f(S, "DRTSCILM"), 45)),
    "spbaa": (-1, 0, lambda S: lag(change(f(S, "BAA10Y"), 91, False), 1)), "spads": (1, 1, conditions), "spcfn": (1, 0, chicago),
    "spclaim": (-1, 0, lambda S: lag(change(mean(f(S, "ICSA"), 4), 364), 5)), "spperm": (1, 0, permits),
    "spphil": (1, 0, lambda S: [(min(month_end(ds(a)[:7]), S.today), a + 21, v) for a, v in mean(f(S, "NOCDFSA066MSFRBPHI"), 3)]), "spjob": (-1, 0, lambda S: vintage(S.vint("UNRATE"), rise, 13)),
    "spmich": (-1, 0, lambda S: [(month_end(ds(a)[:7]), a + 30, v) for a, v in f(S, "UMCSENT") if a >= dn("1978-01-01")]), "spnews": (1, 0, news),
    "spepu": (1, 0, lambda S: lag(mean(f(S, "USEPUINDXD"), 30), 2)), "spoil": (-1, 0, lambda S: lag(change(f(S, "DCOILWTICO"), 365), 6)), "spsurp": (1, 0, surprises), "spcycle": (-1, 0, cycle),
    "xvrp": (1, 0, insurance), "spvvix": (-1, 0, lambda S: lag(mean(px(S, "^VVIX"), 5), 0)), "spmove": (-1, 0, lambda S: lag(mean(px(S, "^MOVE"), 5), 0)),
    "spcuau": (1, 0, lambda S: rel(S, "HG=F", "GC=F")), "spcyc": (1, 0, lambda S: rel(S, "XLY", "XLP")), "spsemi": (1, 0, lambda S: rel(S, "^SOX", "^GSPC")), "sptran": (1, 0, lambda S: rel(S, "^DJT", "^DJI")),
    "spsml": (1, 0, lambda S: rel(S, "^RUT", "^GSPC")), "spajy": (1, 0, lambda S: lag(change(px(S, "AUDJPY=X"), 182), 0)), "spgp": (1, 0, lambda S: lag(both(px(S, "GC=F"), px(S, "PL=F"), lambda x, y: x / y, 5), 0)),
    "spworld": (1, 0, lambda S: lag(world(S.doc("data/world-indices/history.json")), 1)), "spmom": (1, 0, momentum), "spcop": (1, 0, coppock), "spthr": (1, 0, lambda S: lag(above20(S), 0)), "spsea": (1, 0, lambda S: lag(season(px(S, "^GSPC")), 0)),
}
JUDGE = {"spthr": lambda p: lag(top_of([(a, v) for a, _, v in p], 63), 0)}     # a thrust: the highest share of the last three months is what is weighed


def build(S, log=print):
    """-> ({id: {"p": [(day for, day out, reading)], "up", "redrawn", "judge"}}, [what could not be built])"""
    G, bad = {}, []
    for i, (up, re, how) in RULES.items():
        try:
            p = sorted(how(S))
            assert len(p) >= 100, "%d readings" % len(p)
            G[i] = {"p": p, "up": up, "redrawn": bool(re), "judge": JUDGE[i](p) if i in JUDGE else None}
        except Exception as ex:  # noqa: BLE001 - one source that doesn't answer leaves the others standing; its last good file stays
            bad.append("%s: %s %s" % (i, type(ex).__name__, str(ex)[:80]))
    log("%d gauges, not built: %s" % (len(G), bad))
    return G, bad


def first(rows):
    """the figures of the first archived day: {month: value} -> [(month, value)]"""
    a = min(r[1] for r in rows)
    return [(r[0], r[3]) for r in rows if r[1] <= a <= r[2]]


def rise(now):
    """the jobless rate's three-month average less its lowest of the year before (Sahm), from the figures of that day."""
    o = max(now)
    v = [now.get(back(o, k)) for k in range(15)]
    three = [[x for x in v[k:k + 3] if x is not None] for k in range(13)]       # October 2025 was never published: two months stand for three
    if len(three[0]) < 2 or sum(len(x) >= 2 for x in three) < 11:
        return None
    m = [float(np.mean(x)) if len(x) >= 2 else None for x in three]
    return (o, m[0] - min(x for x in m[1:] if x is not None))
