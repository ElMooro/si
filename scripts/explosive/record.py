"""The long record behind explosive.html, once a month on the private bank (bank.py ran just before): every pump and dump of every US stock
and fund since 1998, names that no longer trade included; whether an explosive name stays explosive; whether following a move pays.
Writes data/explosive/record.json (counts and averages only) and, private, what the daily engine starts from: explosive-bank/v1/live.bin.gz
(the last 880 sessions of the names that trade today) and moves.json.gz (their moves since 1998). Prints counts only."""
import collections
import gzip
import io
import json
import math
import multiprocessing as mp
import os
import re
import sys
import time
import zlib

import numpy as np

sys.path[:0] = [os.path.dirname(os.path.abspath(__file__)), os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "..", "aws", "lambdas", "justhodl-explosive", "source")]
import xp_build as B  # noqa: E402
import xp_core as X  # noqa: E402
from bank import ROOT, SHARDS, put, raw  # noqa: E402

T0 = time.time()
META = json.loads(raw(ROOT + "meta.json"))
DAYS = META["days"]
ND = len(DAYS)
YEND = {d[:4]: i for i, d in enumerate(DAYS)}
COHORTS = [(y, YEND[str(y)]) for y in range(1999, int(DAYS[-1][:4])) if YEND[str(y)] + 200 < ND]
YEAR_ON = {y: YEND[str(y + 1)] for y, _ in COHORTS if DAYS[-1][:4] > str(y + 1) or DAYS[-1][5:] >= "12-24"}   # a calendar year's return counts once the year is over
KEEP = 880
SPLIT_YEAR = 2011
TRADABLE = 1e7
RET, DOLLARS = 6, 7                   # places in a year-end row: (name, the five readings, pumps, dumps, next year's pumps, dumps, return, dollars a day)


def spy():
    if not _SPY:
        z = np.load(io.BytesIO(raw(ROOT + "px-sfp-%02d.npz" % (zlib.crc32(b"SPY") % SHARDS["sfp"]))))
        j = list(z["names"]).index("SPY")
        at = np.concatenate([[0], np.cumsum(z["n"])])
        s, e, g = at[j], at[j + 1], int(z["i0"][j])
        a, en = np.full(ND, np.nan), np.full(ND, np.nan)
        a[g:g + e - s] = z["a"][s:e]
        en[g:g + e - s] = z["o"][s:e].astype(float) * z["a"][s:e] / z["c"][s:e]
        _SPY.update(a=a, en=en, r=np.concatenate([[0], np.abs(np.diff(a) / a[:-1])]))
    return _SPY


_SPY = {}
INFO = {}


def info():
    if not INFO:
        INFO.update(B.universe(json.loads(raw("sharadar-bank/tickers.json.gz")), json.loads(raw(B.ETFS_KEY))))
    return INFO


def shard(arg):
    kind, k = arg
    z = np.load(io.BytesIO(raw(ROOT + "px-%s-%02d.npz" % (kind, k))))
    names, i0s, ns, O, Cc, A, D = (z[x] for x in ("names", "i0", "n", "o", "c", "a", "d"))
    sp, inf, at, res = spy(), info(), np.concatenate([[0], np.cumsum(ns)]), []
    for j, t in enumerate(names):
        who = inf.get((kind, str(t)))
        if not who or ns[j] < 30:
            continue
        s, e, g = at[j], at[j + 1], int(i0s[j])
        a, d = A[s:e].astype(np.float64), D[s:e].astype(np.float64)
        en = O[s:e].astype(np.float64) * a / Cc[s:e]
        lst, fixed, steps = X.clean(a.tolist(), d.tolist(), who["k"] != "stock", sp["r"][g:g + len(a)].tolist())
        c = np.array(lst)
        n = len(c)
        en = np.where(np.array(fixed, bool), c, en)
        adv = X.usual_dollars(d.tolist())
        ev = X.moves(lst, adv, steps, X.TRIG[who["k"]])
        lr = np.zeros(n)
        lr[1:] = np.diff(np.log(c))
        lr[steps] = 0
        F = []
        if who["k"] != "geared":
            for x in ev:                                              # following a move from the next open
                i = x[2]
                if i + 1 >= n or i < 126 or adv[i] < TRADABLE:
                    continue
                f = []
                for h in (5, 21, 63):
                    if g + i + h >= ND:
                        f.append(None)
                        continue                                      # not over yet, for anyone: a name that stopped trading may not stand in for all
                    y = c[min(i + h, n - 1)] / en[i + 1] - 1          # a name that stopped trading ends at its last price
                    b = sp["a"][min(g + i + h, ND - 1)] / sp["en"][g + i + 1] - 1
                    f.append(float(y - b))
                F.append((x[0], g + i, f, float(np.std(lr[max(0, i - 252):i]))))
        co = []
        for y, yi in COHORTS:
            p = yi - g
            if p < X.MIN_SESSIONS or p >= n or adv[p] < X.RANK_DOLLARS:
                continue
            past = [m for m in (X.as_of(x, lst, p) for x in ev if p - X.WINDOW < x[2] <= p) if m]
            nxt = [x for x in ev if p < x[2] <= p + 252]
            u2, d2 = [math.log(1 + x[5]) for x in nxt if x[0] > 0], [-math.log(1 + x[5]) for x in nxt if x[0] < 0]
            on = YEAR_ON.get(y)
            co.append((y, X.parts([(x[0], x[5]) for x in past], lr[p - 251:p + 1].tolist()), sum(1 for x in past if x[0] > 0), sum(1 for x in past if x[0] < 0),
                       u2, d2, float(c[min(on - g, n - 1)] / c[p] - 1) if on else None, float(adv[p])))
        live = None
        if g + n >= ND - 8 and adv[-1] >= 3e5 and "OTC" not in (who["x"] or ""):
            q = max(0, n - KEEP)
            live = dict(who, t=str(t), i=g + q, n=n - q, all=n, p=float(Cc[e - 1]), c=np.asarray(c[q:], np.float32).tobytes(), d=np.asarray(d[q:], np.float32).tobytes())
        months = collections.Counter()
        for i in np.nonzero(np.asarray(adv) >= X.MOVE_DOLLARS)[0]:
            months[DAYS[g + i][:7]] += 1
        res.append((str(t), who["k"], g, [[x[0], g + x[1], g + x[2], g + x[3], None if x[4] is None else g + x[4], x[5], x[6]] for x in ev], F, co, live, months, sum(fixed), n))
    return kind, res


r3 = lambda v: None if v is None or v != v else round(float(v), 4)  # noqa: E731
up_ = lambda v: r3(math.exp(v) - 1)  # noqa: E731
dn_ = lambda v: r3(math.exp(-v) - 1)  # noqa: E731


def rank_corr(a, b):
    r = lambda x: np.argsort(np.argsort(np.asarray(x), kind="stable"), kind="stable").astype(float)  # noqa: E731
    return float(np.corrcoef(r(a), r(b))[0, 1])


def sizes(R):
    """how far pumps and dumps run, before and since 2011"""
    out = {}
    for kind in ("stock", "etf", "geared"):
        E = [x for r in R if r[1] == kind for x in r[3] if x[4] is not None]
        out[kind] = {"names": sum(1 for r in R if r[1] == kind)}
        for sg, word in ((1, "pump"), (-1, "dump")):
            for era in ("whole", "early", "late"):
                e = [x for x in E if x[0] == sg and (era == "whole" or (DAYS[x[2]] < str(SPLIT_YEAR)) == (era == "early"))]
                if len(e) < 100:
                    continue
                s = np.array([x[5] for x in e]) * sg
                left = ((1 + np.array([x[5] for x in e])) / (1 + np.array([x[6] for x in e])) - 1) * sg
                out[kind][word + "_" + era] = {"n": len(e), "half": r3(np.median(s)), "tenth": r3(np.percentile(s, 90)), "hundredth": r3(np.percentile(s, 99)),
                                               "days": int(np.median([x[3] - x[1] for x in e])), "left": r3(np.median(left)), "stopped": r3(np.mean(left < 1e-9))}
    return out


def compound(v):
    v = np.array([x for x in v if x == x])
    return float(np.exp(np.log1p(v).mean()) - 1) if len(v) else float("nan")


def persistence(R, kind):
    """at each year end since 1999: rank the names on what was known, then look at the year after"""
    by = collections.defaultdict(list)
    for r in R:
        if r[1] == kind:
            for c in r[5]:
                by[c[0]].append((r[0],) + c[1:])
    sp, tab, ics, years, bal, balret = spy()["a"], collections.defaultdict(lambda: collections.defaultdict(list)), [], [], [], []
    for y in sorted(by):
        sc = X.scores({l[0]: l[1] for l in by[y]})
        L = [l for l in by[y] if l[DOLLARS] >= TRADABLE]
        if len(L) < (200 if kind == "stock" else 60):
            continue
        s = np.array([sc[l[0]] for l in L])
        bp, bd = np.array([max(l[4] or [0]) for l in L]), np.array([max(l[5] or [0]) for l in L])
        big, yi = bp + bd, YEND[str(y)]
        era = "early" if y < SPLIT_YEAR - 1 else "late"
        spx = float(sp[YEAR_ON[y]] / sp[yi] - 1) if y in YEAR_ON else np.nan
        ics.append((era, rank_corr(s, big)))
        q80, o, k = np.percentile(big, 80), np.argsort(-s, kind="stable"), max(10, len(L) // 10)
        for nm, ix in (("top", o[:k]), ("mid", o[k:-k]), ("low", o[-k:])):
            rr = np.array([L[i][RET] for i in ix if L[i][RET] is not None], float)
            row = {"bigp": np.median(bp[ix]), "bigd": np.median(bd[ix]), "stay": np.mean(big[ix] >= q80), "both": np.mean((bp[ix] >= math.log(1.3)) & (bd[ix] >= -math.log(.7))),
                   "np": np.mean([len(L[i][4]) for i in ix]), "nd": np.mean([len(L[i][5]) for i in ix]), "ret": rr.mean() if len(rr) else np.nan, "rmed": np.median(rr) if len(rr) else np.nan,
                   "half": np.mean(rr < -.5) if len(rr) else np.nan, "double": np.mean(rr > 1) if len(rr) else np.nan, "beat": np.mean(rr > spx) if len(rr) else np.nan, "spx": spx if len(rr) else np.nan}
            for a, v in row.items():
                tab[nm, era][a].append(v), tab[nm, "whole"][a].append(v)
            if nm == "top":
                years.append([y + 1, len(ix), r3(np.exp(np.median(bp[ix])) - 1), r3(np.exp(-np.median(bd[ix])) - 1), r3(row["stay"]), r3(row["ret"]), r3(row["rmed"]), r3(spx)])
        # names whose pumps ran further than their dumps: do they again?
        w = [l for l in L if l[2] >= 3 and l[3] >= 3 and len(l[4]) >= 2 and len(l[5]) >= 2]
        if len(w) >= 60:
            b = [l[1][0] - l[1][1] for l in w]
            bal.append((era, rank_corr(b, [np.mean(l[4]) - np.mean(l[5]) for l in w])))
            w = [l for l in w if l[RET] is not None]
            if len(w) >= 60:
                balret.append((era, rank_corr([l[1][0] - l[1][1] for l in w], [l[RET] for l in w])))
    mean = lambda v, era: r3(np.mean([x for e, x in v if era in ("whole", e) and x == x]))  # noqa: E731
    out = {"years": years, "year_fields": ["year", "names", "biggest pump", "biggest dump", "still in the top fifth", "average return", "middle return", "S&P 500"]}
    for (nm, era), T in tab.items():
        m = {a: float(np.nanmean(v)) for a, v in T.items()}
        m.update((a, compound(T[a])) for a in ("ret", "spx"))          # money held through the years, not the plain average of them
        out.setdefault(nm, {})[era] = {"years": len(T["spx"]), "biggest_pump": up_(m["bigp"]), "biggest_dump": dn_(m["bigd"]), "stay": r3(m["stay"]), "both": r3(m["both"]), "pumps": round(m["np"], 1), "dumps": round(m["nd"], 1),
                                       "mean": r3(m["ret"]), "middle": r3(m["rmed"]), "lost_half": r3(m["half"]), "doubled": r3(m["double"]), "beat": r3(m["beat"]), "spx": r3(m["spx"])}
    out["agreement"] = {e: mean(ics, e) for e in ("whole", "early", "late")}
    out["balance_again"] = {e: mean(bal, e) for e in ("whole", "early", "late")}
    out["balance_return"] = {e: mean(balret, e) for e in ("whole", "early", "late")}
    return out



def follow(R, kind):
    """buying the next open after a move starts, explosive names only (the wildest 30 of 100 by last year's cut), against the S&P 500"""
    rows = [x for r in R if r[1] == kind for x in r[4]]
    yrs = collections.defaultdict(list)
    for x in rows:
        yrs[int(DAYS[x[1]][:4])].append(x[3])
    cut = {y + 1: np.percentile(v, 70) for y, v in yrs.items() if len(v) > 100}
    out = {}
    for sg, word in ((1, "pump"), (-1, "dump")):
        for era in ("whole", "early", "late"):
            sel = [x for x in rows if x[0] == sg and int(DAYS[x[1]][:4]) in cut and x[3] >= cut[int(DAYS[x[1]][:4])] and (era == "whole" or (DAYS[x[1]] < str(SPLIT_YEAR)) == (era == "early"))]
            H = {}
            for h, nm in ((0, "week"), (1, "month"), (2, "quarter")):
                m = collections.defaultdict(list)
                for x in sel:
                    v = x[2][h]
                    if v is not None and v == v:
                        m[DAYS[x[1]][:7]].append(min(5.0, max(-1.5, v)))
                a = np.array([np.mean(v) for v in m.values()])
                if len(a) >= 24:
                    H[nm] = {"over": r3(a.mean()), "t": round(float(a.mean() / a.std(ddof=1) * math.sqrt(len(a)) / (math.sqrt(3) if h == 2 else 1)), 1), "won": r3(np.mean([v > 0 for q in m.values() for v in q]))}
            out[word + "_" + era] = dict(H, n=len(sel))
    return out


def monthly(R):
    """[month, stock pumps started per 100 names, dumps, names, ETF pumps, dumps, ETFs]"""
    n, up, dn = (collections.defaultdict(collections.Counter) for _ in range(3))
    size = {m: v for m, v in collections.Counter(d[:7] for d in DAYS).items()}
    for r in R:
        if r[1] == "geared":
            continue
        for m, v in r[7].items():
            n[r[1]][m] += v / size[m]
        for x in r[3]:
            (up if x[0] > 0 else dn)[r[1]][DAYS[x[2]][:7]] += 1
    out = []
    for m in sorted(size):
        row = [m]
        for k in ("stock", "etf"):
            w = n[k][m]
            row += [round(100 * up[k][m] / w, 2), round(100 * dn[k][m] / w, 2), int(round(w))] if w >= 40 else [None, None, int(round(w))]
        out.append(row)
    return [r for r in out if r[3] and r[0] > DAYS[0][:7]]


def main():
    R = []
    with mp.Pool(4, maxtasksperchild=3) as p:
        for _, r in p.imap_unordered(shard, [("sfp", i) for i in range(SHARDS["sfp"])] + [("sep", i) for i in range(SHARDS["sep"])]):
            R += r
    print("names", len(R), dict(collections.Counter(r[1] for r in R)), "seconds", round(time.time() - T0), flush=True)
    gone = {k: sum(1 for r in R if r[1] == k and r[2] + r[9] < ND - 8) for k in ("stock", "etf", "geared")}
    doc = {"engine": "justhodl-explosive", "version": X.VERSION, "as_of": DAYS[-1], "from": DAYS[0], "generated_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
           "names": dict(collections.Counter(r[1] for r in R)), "not_trading_now": gone, "moves": sum(len(r[3]) for r in R), "repaired_prices": sum(r[8] for r in R),
           "sizes": sizes(R), "persistence": {k: persistence(R, k) for k in ("stock", "etf")}, "follow": {k: follow(R, k) for k in ("stock", "etf")},
           "months": monthly(R), "month_fields": B.MONTH_FIELDS, "split_year": SPLIT_YEAR, "rules": B.RULES}
    put("data/explosive/record.json", json.dumps(doc, separators=(",", ":"), allow_nan=False).encode(), public=True)
    live = sorted((r for r in R if r[6]), key=lambda r: r[0])
    head = {"day": DAYS[-1], "days": DAYS, "names": [{q: v for q, v in r[6].items() if q not in ("c", "d")} for r in live]}
    h = json.dumps(head, separators=(",", ":")).encode()
    body = len(h).to_bytes(4, "little") + h + b"".join(r[6]["c"] + r[6]["d"] for r in live)
    z = gzip.compress(body, 5)
    put(ROOT + "live.bin.gz", z, kind="application/octet-stream")
    m = gzip.compress(json.dumps({r[0]: [x[:5] + [round(x[5], 4), round(x[6], 4)] for x in r[3]] for r in live}, separators=(",", ":")).encode(), 5)
    put(ROOT + "moves.json.gz", m, kind="application/gzip")
    print("live names", len(live), "MB", round(len(z) / 1e6, 1), round(len(m) / 1e6, 1), "seconds", round(time.time() - T0))
    slim = {k: {a: b for a, b in v.items() if a != "years"} for k, v in doc["persistence"].items()}
    print(json.dumps({"sizes": doc["sizes"], "persistence": slim, "follow": doc["follow"], "last months": doc["months"][-3:], "repaired": doc["repaired_prices"], "gone": gone}, indent=1))


if __name__ == "__main__":
    sys.exit(main())
