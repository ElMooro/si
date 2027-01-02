"""Industry booms and busts, once a day: bring in what is new, score every industry on what is known today, hold the whole way of scoring against
history again, and write the documents the page reads.

Public documents hold scores, shares, percentages and dates; prices, market values and statements stay in the private bank."""
import io
import json
import math
import os
import sys
import time
import warnings
from concurrent.futures import ThreadPoolExecutor

os.environ.setdefault("BOOM_CACHE", "/tmp/boom-cache")
sys.path[:0] = [os.path.dirname(os.path.abspath(__file__)), os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "..", "aws", "shared")]
import numpy as np  # noqa: E402

import copp_gate_docs  # noqa: E402

import inputs as I  # noqa: E402
import join as J  # noqa: E402
import metals as Q  # noqa: E402
import panel as P  # noqa: E402
import pick as K  # noqa: E402
import signs as G  # noqa: E402
import stocks as Z  # noqa: E402
import store as S  # noqa: E402
import study as Y  # noqa: E402
import words as T_  # noqa: E402
from industries import HIRE, MAP  # noqa: E402

VERSION = "1.1.0"
OUT = "data/boom-signs"
COST = .0025
BIG = 2000                # companies worth $2 billion or more
LOGS = {"orders_yoy", "backlog_yoy", "shipments_yoy", "price_yoy", "price_3m", "price_less_cost", "new_capacity", "stock_to_sales_chg"}      # kept as log changes inside
PER = 5                   # at most this many stocks from one industry


def r3(v, d=3):
    if v is None:
        return None
    v = float(v)
    return round(v, d) if math.isfinite(v) else None


def lst(a, d=3):
    return [r3(x, d) for x in a]


def publish(key, doc):
    """the site's own document: refuses anything that isn't plain numbers and words"""
    b = json.dumps(doc, separators=(",", ":"), allow_nan=False, ensure_ascii=False).encode()
    b = copp_gate_docs.body(key, b) if key in copp_gate_docs.DOCS else b      # no stock as a buy while Copp says no (Khalid, 2027-01-02)
    S.s3().put_object(Bucket=S.BUCKET, Key=key, Body=b, ContentType="application/json", CacheControl="public, max-age=300")
    return len(b)


def months_after(score, T, ret, sp, sign, since):
    """how many months ahead a sign still says something: the last month whose own link is right with t of 1.6 or more, before the first two misses in a row"""
    last, miss = 0, 0
    for k, a, t in J.ahead(T, score * sign, ret, sp, since=since, upto=12):
        if a > 0 and t >= 1.6:
            last, miss = k, 0
        else:
            miss += 1
            if miss == 2:
                break
    return last


def signs_table(T, X, ret, sp, M, kept):
    """every sign alone, on the years to 2010 and since: link, hits and how far ahead"""
    rows = []
    dirs = {k: (d, f) for f, q in J.ALL.items() for k, d in q.items()}
    dirs.update({k: (d, f) for f, q in J.FAMILY.items() for k, d in q.items()})
    dirs.update({"now:hiring_yoy": (1, "tested"), "now:insiders_buying": (1, "tested")})
    for k, (d, f) in dirs.items():
        used = k in J.FAMILY.get(f, {})
        name = (T_.SIGN.get(k) or (T_.MORE.get(k),))[0]
        if not name or k not in X:
            continue
        q = {h: T.sums(X[k] * d, h) for h in (6, 12)}
        a, b = q[6]["then"], q[6]["since"]
        y = q[12]["since"]
        both = a["months"] and b["months"] and a["t"] >= 1 and b["t"] >= 2
        new = b["months"] and b["t"] >= 2 and not both
        rows.append({"k": k, "n": name, "w": (T_.SIGN.get(k) or (0, None))[1], "f": f, "used": used, "on": bool(used and kept[k][-1]), "dir": d, "then": [r3(a["ic"]), r3(a["t"], 1)] if a["months"] else None, "since": [r3(b["ic"]), r3(b["t"], 1)] if b["months"] else None,
                     "boom": [r3(y["up"]), r3(y["b_up"])] if y["months"] else None, "bust": [r3(y["dn"]), r3(y["b_dn"])] if y["months"] else None,
                     "ahead": months_after(X[k], T, ret, sp, d, "2003-01"), "n_ind": int(b["n"] or 0) if b["months"] else 0, "v": "both" if both else "since" if new else "no"})
    return sorted(rows, key=lambda x: ({"both": 0, "since": 1, "no": 2}[x["v"]], -((x["since"] or [0, 0])[1] or 0)))


def spread_doc(o):
    return {k: ({y: lst(v) for y, v in x.items()} if k == "by" else r3(x)) for k, x in o.items()}


def warned(I, R, sp, ok, m, h=6, low=.2):
    """stocks of the industries with the worst fifth of the scores against the others: how much less they made over the next six months, how sure
    that is, and how many of 100 fell 15 points or more behind the S&P 500"""
    F = K.after(R, h)
    ahead = F - np.array([np.prod(1 + sp[t + 1:t + 1 + h]) - 1 if t + h < len(sp) else np.nan for t in range(len(sp))])
    use = ok & np.isfinite(ahead) & np.isfinite(I)
    bad, rest = use & (I < low), use & (I >= low)
    d = np.array([ahead[bad[:, t], t].mean() - ahead[rest[:, t], t].mean() if m[t] and bad[:, t].any() and rest[:, t].any() else np.nan for t in range(I.shape[1])])
    a, t = Y.nw(d, h - 1)
    share = lambda q: r3((ahead[q & m] <= -.15).mean())  # noqa: E731
    return {"gap": r3(a), "t": r3(t, 1), "behind": share(bad), "rest": share(rest)}


def main(log=print):
    warnings.filterwarnings("ignore")
    t0 = time.time()
    with ThreadPoolExecutor(1) as ex:                       # the public record comes in while the stocks are read
        f = ex.submit(I.main, log)
        P.main(log)
        Z.main(log)
        f.result()
    log("inputs ready, %.0f s" % (time.time() - t0))
    b, W, X, L = Y.world()
    z = Z.load()
    X.update({"now:" + k: v for k, v in Z.by_industry(z, b["inds"]).items()})
    M, inds, ret, sp = [str(x) for x in b["months"]], [str(x) for x in b["inds"]], b["ret"].astype(float), b["sp"].astype(float)
    n = len(M) - 1                                           # the last row is the month under way
    T = Y.Test(M[:n], ret[:n], sp[:n])                       # whole months only
    RA = {k: J.ranks(X[k]) for q in J.ALL.values() for k in q}
    R = {k: RA[k] for q in J.FAMILY.values() for k in q}
    kept = {k: (lambda v: np.r_[v, v[-1]])(J.record_so_far(T, X[k][:n], d)) for q in J.ALL.values() for k, d in q.items()}      # a sign counts only while its own record to that day supports it
    score = J.plain(R, need=2, keep=kept)
    fam = {f: J.plain(R, {f: q}, need=1, keep=kept) for f, q in J.FAMILY.items()}
    log("scored %d industries, %.0f s" % (int(np.isfinite(score[-1]).sum()), time.time() - t0))

    # ---- held against history: whole months only
    cut = lambda a: a[:n]  # noqa: E731
    sc = np.where(np.array(M[:n])[:, None] >= "2003-01", cut(score), np.nan)
    end = M[n - 1]
    joined = {str(h): {e: {k: r3(v) for k, v in q.items()} for e, q in T.sums(sc, h).items()} for h in Y.HOR}
    whole = Y.nw(T.one(sc, 6)["ic"], 5)
    own = {}
    for e, (a, q) in {"all": ("2003-01", end), "then": ("2003-01", "2010-12"), "since": ("2011-01", end)}.items():
        own[e] = {"best": spread_doc(J.owned(sc, cut(ret), cut(sp), M[:n], a, q, cost=COST, stay=30, years=e == "all")), "worst": spread_doc(J.owned(sc, cut(ret), cut(sp), M[:n], a, q, low=True, years=e == "all"))}
    real, slid, _, shuf, _ = J.luck(T, sc)
    every = np.where(np.array(M[:n])[:, None] >= "2003-01", J.plain(RA, J.ALL, need=2, keep=kept)[:n], np.nan)       # the same with every sign ever tried let in: what the choice of signs is worth
    ev = T.sums(every, 6)["since"]
    evo = [J.owned(every, cut(ret), cut(sp), M[:n], "2011-01", end, low=w, cost=0 if w else COST, stay=None if w else 30) for w in (False, True)]
    rec = {"schema": 1, "as_of": end, "signs": signs_table(T, {k: v[:n] for k, v in X.items()}, cut(ret), cut(sp), M, kept), "joined": joined, "whole": lst(whole), "own": own, "luck": [r3(real), r3(slid), r3(shuf)],
           "every_sign": {"link": r3(ev["ic"]), "t": r3(ev["t"], 1), "tried": len(kept), "best": [r3(evo[0]["year"]), r3(evo[0]["t"], 1)], "worst": [r3(evo[1]["year"]), r3(evo[1]["t"], 1)]}, "ahead": [[k, r3(a), r3(t, 1)] for k, a, t in J.ahead(T, sc, cut(ret), cut(sp), upto=18)],
           "tenths": {e: [lst(q[1:]) for q in J.tenths(T, sc, since=s)] for e, s in (("all", "2003-01"), ("since", "2011-01"))}, "families": {}}
    for f in J.FAMILY:
        q = T.sums(np.where(np.array(M[:n])[:, None] >= "2003-01", fam[f][:n], np.nan), 6)
        rec["families"][f] = {e: [r3(v["ic"]), r3(v["t"], 1)] for e, v in q.items() if v["months"]}
    log("industries tested, %.0f s" % (time.time() - t0))

    # ---- stocks
    Rs, Mc, V, g = z["R"].astype(float), z["M"], z["V"], z["g"].astype(int)
    at = {x: j for j, x in enumerate(inds)}
    old = [str(x) for x in z["inds"]]
    IR = J.ranks(score)
    ind = np.stack([IR[:, at[old[q]]] if old[q] in at else np.full(len(M), np.nan) for q in g])
    ok = (Mc >= BIG) & (V >= 2e7)
    O = K.own_signs(z)
    part = float(b["part"])
    if part < 1:                                             # the month under way: six and twelve months back from today, not from month-ends
        O["return_6m"][:, -1], O["return_12_1"][:, -1], O["return_1m"][:, -1] = (np.log1p(Y.past(Rs.T, a, c, part)[-1]) for a, c in ((0, 6), (1, 12), (0, 1)))
    rk = {k: K.rankc(O[k] * d, ok) for k, d in K.OWN.items() if k not in ("insiders", "return_1m")}
    grp = {"trend": ("return_6m", "return_12_1"), "sales": ("sales_faster", "gross_margin_chg", "op_margin_chg"), "restraint": ("stock_less_sales", "assets_yoy", "shares_yoy", "capex_yoy"), "value": ("sales_yield",),
           "quality": ("profit", "cash_less_profit"), "calm": ("calm",)}
    gv = np.stack([np.nanmean(np.stack([rk[k] for k in q]), 0) for q in grp.values()])
    mine = K.rankc(np.where(np.isfinite(gv).sum(0) >= 4, np.nanmean(gv, 0), np.nan), ok)
    st = np.where(np.isfinite(mine), ind + 1e-4 * mine, np.nan)          # the industry decides, the stock's own record settles who comes first inside it
    F12 = K.after(Rs[:, :n], 12)
    sp12 = np.array([np.prod(1 + sp[t + 1:t + 13]) - 1 if t + 12 < n else np.nan for t in range(n)])
    stest = {}
    for e, (a, q) in {"all": ("2003-01", end), "then": ("2003-01", "2010-12"), "since": ("2011-01", end)}.items():
        stest[e] = {"best": spread_doc(K.hold(st[:, :n], Rs[:, :n], sp[:n], M[:n], ok[:, :n], a, q, per=PER, g=g)), "worst": spread_doc(K.hold(st[:, :n], Rs[:, :n], sp[:n], M[:n], ok[:, :n], a, q, low=True, per=PER, g=g))}
        if e != "all":
            for k in ("best", "worst"):
                stest[e][k].pop("by", None)
    era = np.array([m >= "2011-01" for m in M[:n]])
    stest["tenths"] = [lst(v) for v in K.parts(st[:, :n], F12, sp12, era, ok[:, :n])]
    rec["stocks"] = stest
    rec["warning"] = {e: warned(ind[:, :n], Rs[:, :n], sp[:n], ok[:, :n], m) for e, m in (("then", (np.array(M[:n]) >= "2003-01") & ~era), ("since", era))}
    log("stocks tested, %.0f s" % (time.time() - t0))

    # ---- metals
    long = P.months_between("1960-01", M[-1])
    W2 = G.World(W.D, long, b["inds"], W.use)
    MT = Q.table(W2)
    pad = lambda x: np.r_[np.full(long.index(M[0]), np.nan), x]  # noqa: E731
    fut = {}
    cols = {m: [at[k] for k in q[4] if k in at] for m, q in Q.METAL.items()}
    ML = np.array(long)
    for m, q in Q.METAL.items():
        mk = pad(np.nanmean(np.where(np.arange(len(M))[:, None] < n, ret, np.nan)[:, cols[m]], 1))
        PR = W2.line(q[0])
        fut[m] = {"makers": Y.forward(mk[:, None], pad(np.where(np.arange(len(M)) < n, sp, np.nan)), 12)[:, 0], "price": np.r_[np.log(PR[12:] / PR[:-12]), np.full(12, np.nan)]}
    names = {"price_yoy": "Price against a year ago", "price_3m": "Price over three months", "demand_yoy": "Output of its users, a year", "demand_6m": "Output of its users, six months", "makers_use_chg": "Its makers' plants busier",
             "orders_yoy": "Orders at its makers", "backlog_yoy": "Backlog at its makers", "demand_less_output": "Users growing faster than makers"}
    mrec = []
    for k, w in names.items():
        for to in ("makers", "price"):
            row = {"k": k, "n": w, "to": to}
            for e, (a, q) in {"early": ("1972-01", "1997-12"), "then": ("1998-01", "2010-12"), "since": ("2011-01", "2099-12")}.items():
                s = (ML >= a) & (ML <= q)
                v = [x for x in (Q.when(MT[m][k][s], fut[m][to][s], 12) for m in Q.METAL if k in MT[m]) if x]
                if v:
                    row[e] = [r3(np.mean([x[0] - x[1] for x in v])), sum(x[0] > x[1] for x in v), len(v), r3(np.median([x[2] for x in v]), 1)]
            mrec.append(row)
    rec["metals"] = mrec
    _, bea = I.bea_use(S.kept("in/IOUse_After_Redefinitions_PRO_DET.xlsx"))
    mets, mhist = [], {"months": long[144:], "m": {}}
    for m, q in Q.METAL.items():
        d = MT[m]
        v = lambda k: next((r3(x if k == "makers_use_chg" else np.expm1(x)) for x in d[k][::-1][:5] if np.isfinite(x)), None) if k in d else None  # noqa: E731,B023
        hist = d["price_yoy"][np.isfinite(d["price_yoy"])]
        by = {}
        for c, w in Q.buyers(W2, q[1]).items():
            o = next((i for i in inds for p in MAP.get(i, {}).get("bea", []) if c.startswith(p)), None)
            by[o or bea.get(c, c)] = by.get(o or bea.get(c, c), 0) + w
        mets.append({"n": m, "price_yoy": v("price_yoy"), "price_3m": v("price_3m"), "pct": r3(float((hist <= hist[-1]).mean()), 2), "demand_yoy": v("demand_yoy"), "demand_6m": v("demand_6m"), "use_chg": r3((v("makers_use_chg") or 0) / 100) if v("makers_use_chg") is not None else None,
                     "orders": v("orders_yoy"), "backlog": v("backlog_yoy"), "makers": [inds[j] for j in cols[m]], "users": [[k, r3(w, 2)] for k, w in sorted(by.items(), key=lambda x: -x[1])[:7]]})
        mhist["m"][m] = {"p": lst(np.expm1(d["price_yoy"][144:])), "d": lst(np.expm1(d["demand_yoy"][144:]))}

    # ---- the series behind it: freight, orders, building
    ser, shist = [], {}
    feeds = {}
    for i, d in MAP.items():
        for k in d["drive"]:
            feeds.setdefault(k, []).append(i)
    for k, (sid, lag, w) in I.SERIES.items():
        if k == "usrec" or "d:" + k not in W.D:
            continue
        x = W2.line("d:" + k)
        yy = x if k in G.RATE else np.exp(G.grow(G.smooth(x, 3), 12)) - 1
        i = np.nonzero(np.isfinite(yy))[0]
        if not len(i):
            continue
        zz = G.own_past(yy[:, None])[:, 0]
        ser.append({"k": k, "n": w, "id": sid, "m": long[i[-1]], "v": r3(yy[i[-1]]), "rate": k in G.RATE, "z": r3(zz[i[-1]], 2), "year": r3(yy[i[-1] - 12]) if len(i) > 12 else None, "feeds": feeds.get(k, []), "from": long[i[0]]})
        shist[k] = {"from": long[i[0]], "v": lst(yy[i[0]:i[-1] + 1])}

    # ---- today
    def ups(j):
        """the readings that lift an industry most and those that weigh on it most"""
        out = []
        for f, q in J.FAMILY.items():
            for k, d in q.items():
                x = R[k][-1, j] if d > 0 else 1 - R[k][-1, j]
                if math.isfinite(x) and kept[k][-1]:
                    raw = X["now:" + k[4:]][-1, j] if k.startswith("own:") and "now:" + k[4:] in X else X[k][-1, j]
                    out.append([k, r3(np.expm1(raw) if k[4:] in LOGS else raw), round(100 * x)])
        return sorted(out, key=lambda x: -x[2])
    rel = lambda h: Y.past(ret, 0, h, part)[-1]  # noqa: E731
    back = {"m1": rel(1), "m3": rel(3), "m6": rel(6), "y1": rel(12)}
    rows = []
    order = IR[-1]
    title, tick = [str(x) for x in z["title"]], [str(x) for x in z["names"]]
    now_ok = ok[:, -1] & np.isfinite(mine[:, -1])
    s6 = np.expm1(O["return_6m"][:, -1])
    s12 = Y.past(Rs.T, 0, 12, part)[-1]

    def stock(i):
        return {"t": tick[i], "n": title[i], "i": old[g[i]], "o": round(100 * float(mine[i, -1])), "m6": r3(s6[i], 2), "y1": r3(s12[i], 2)}
    for j, i in enumerate(inds):
        if not math.isfinite(score[-1, j]):
            continue
        k = np.nonzero(now_ok & (g == old.index(i)))[0] if i in old else np.array([], int)
        k = k[np.argsort(-mine[k, -1])]
        rows.append({"n": i, "s": round(100 * float(order[j])), "was": [round(100 * float(IR[t, j])) if math.isfinite(IR[t, j]) else None for t in (-2, -4, -7, -13)], "fam": {f: (round(100 * float(v[-1, j])) if math.isfinite(v[-1, j]) else None) for f, v in fam.items()},
                     "r": {q: r3(v[j]) for q, v in back.items()}, "etf": (MAP.get(i, {}).get("etf") or [None])[0], "k": int(b["firms"][-1, j]), "why": ups(j), "stocks": [stock(q) for q in k[:8]], "phys": bool(MAP.get(i, {}).get("ip") or MAP.get(i, {}).get("m3") or MAP.get(i, {}).get("price"))})
    rows.sort(key=lambda x: -x["s"])
    q = np.nonzero(now_ok & np.isfinite(st[:, -1]))[0]

    def pick(o, m=25):
        out, c = [], {}
        for i in o:
            if c.get(g[i], 0) < PER:
                out.append(stock(i))
                c[g[i]] = c.get(g[i], 0) + 1
            if len(out) == m:
                break
        return out
    so = q[np.argsort(-st[q, -1])]
    spx = {k: r3(Y.past(np.c_[sp], 0, h, part)[-1][0]) for k, h in (("m1", 1), ("m3", 3), ("m6", 6), ("y1", 12))}
    sales, buys, metal = L
    chain = {inds[j]: {"to": [[inds[k], r3(sales[j, k], 3)] for k in np.argsort(-sales[j])[:6] if sales[j, k] > .005], "from": [[inds[k], r3(buys[j, k], 3)] for k in np.argsort(-buys[j])[:6] if buys[j, k] > .005], "metal": r3(metal[j].sum(), 3)} for j in range(len(inds)) if inds[j] in MAP}
    doc = {"schema": 1, "version": VERSION, "generated_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), "as_of": str(b["day"]), "month": M[-1], "sp": spx, "industries": rows, "metals": mets, "series": ser, "families": T_.FAMILY,
           "signs": {k: list(v) for k, v in T_.SIGN.items()}, "stocks": {"best": pick(so), "worst": pick(so[::-1])}, "chain": chain,
           "test": {"link": joined["6"], "best": {e: own[e]["best"] for e in ("then", "since")}, "worst": {e: own[e]["worst"] for e in ("then", "since")}, "stocks": {e: {k: stest[e][k] for k in ("best", "worst")} for e in ("then", "since")}},
           "sources": ["Federal Reserve G.17", "US Census Bureau M3 and construction", "Bureau of Labor Statistics", "Bureau of Economic Analysis use table 2012", "World Bank commodity prices", "Philadelphia and New York Fed surveys", "Cass Information Systems, AAR and BTS freight through FRED", "company reports by filing date and prices (private bank)"]}
    for x in doc["test"]["stocks"].values():
        for v in x.values():
            v.pop("by", None)
    # ---- every stock and fund by its industry, for the pages and engines that pick stocks
    place = {x["n"]: q for q, x in enumerate(rows)}
    trade = (Mc[:, -1] >= 300) & np.isfinite(Rs[:, -1])
    small = {"schema": 1, "as_of": doc["as_of"], "generated_at": doc["generated_at"], "industries": [[x["n"], x["s"], x["was"][1]] for x in rows], "t": {tick[i]: place[old[g[i]]] for i in np.nonzero(trade)[0] if old[g[i]] in place},
             "funds": {}, "test": rec["warning"]}
    for x in rows:
        if x["etf"]:
            small["funds"].setdefault(x["etf"], []).append(place[x["n"]])
    n0 = M.index("2000-01")
    cum = lambda a: np.cumsum(np.log1p(np.nan_to_num(a)), 0)  # noqa: E731
    lead = 100 * np.exp(cum(ret) - cum(sp)[:, None])
    hist = {"months": M[n0:], "sp": lst(100 * np.exp(cum(sp))[n0:], 1), "i": {x["n"]: {"s": [round(100 * float(v)) if math.isfinite(v) else None for v in IR[n0:, at[x["n"]]]], "l": lst(100 * lead[n0:, at[x["n"]]] / lead[n0, at[x["n"]]], 1)} for x in rows}}
    sizes = {k: publish(k, v) for k, v in ((OUT + ".json", doc), (OUT + "/record.json", rec), (OUT + "/stocks.json", small), (OUT + "/history.json", hist), (OUT + "/metals.json", dict(mhist, series=shist)))}
    log("written %s, %.0f s" % (", ".join("%s %d KB" % (k, v / 1000) for k, v in sizes.items()), time.time() - t0))
    return doc, rec


if __name__ == "__main__":
    d, r = main()
    print("as of", d["as_of"], "| top", ", ".join(x["n"] for x in d["industries"][:8]), "| bottom", ", ".join(x["n"] for x in d["industries"][-8:]))
