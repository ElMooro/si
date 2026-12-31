"""New orders, once a day (Khalid, 2026-12-31: "The next engine and page i want you to build is New orders. My tradingview has a list of New orders
tickers that you can add to my engine and page").  Reads every order figure from the office that publishes it, says what they mean together, holds
them against history and writes data/new-orders*.json, which new-orders.html reads.  Index closes stay private: the page gets percentages."""
import json
import math
import os
import sys
import time
import warnings

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path[:0] = [HERE, os.path.join(HERE, "..", "boom_signs"), os.path.join(HERE, "..", "..", "aws", "shared")]
import numpy as np  # noqa: E402

import gauges as G  # noqa: E402
import measure as M  # noqa: E402
import sources as X  # noqa: E402
import tickers as K  # noqa: E402
import trial as Y  # noqa: E402

VERSION = "1.0.0"
OUT = os.environ.get("NEW_ORDERS_OUT", "data/new-orders")
MONTHS = "January February March April May June July August September October November December".split()


def r(v, d=1):
    if v is None:
        return None
    v = float(v)
    return round(v, d) if math.isfinite(v) else None


def said(m):
    return MONTHS[int(m[5:7]) - 1] + " " + m[:4]


def pack(x, d=2):
    """[first month, values...] of a line, blanks as null"""
    i = np.nonzero(np.isfinite(x))[0]
    if not len(i):
        return None
    return [M.month(int(i[0])), [r(v, d) for v in x[i[0]:i[-1] + 1]]]


def keep(d, x):
    """as many figures after the point as the size of the number needs"""
    return 0 if abs(x) >= 1000 else 1 if abs(x) >= 50 else d if abs(x) >= 1 else d + 1


def lines(D):
    """every series as a line on the one calendar, with the worked-out ones added"""
    L = {k: M.line(v) for k, v in D.items() if not k.startswith(("told:", "day:"))}
    ppi = L["us:PCUOMFGOMFG"]
    base = np.nanmean(ppi[M.at("1992-01"):M.at("1992-12") + 1])
    L["calc:real"] = L["us:AMTMNO"] / ppi * base
    cap = L["us:WPSFD41312"]
    P = {}
    for k in ("331", "332", "333", "334", "335", "336", "337", "339"):
        p = L["us:PCU%s%s" % (k, k)]
        i = int(np.nonzero(np.isfinite(p))[0][0])
        P[k] = L["price:" + k] = np.where(np.arange(M.N) < i, cap / cap[i] * p[i], p)
    b0 = slice(M.at("2017-01"), M.at("2017-12") + 1)
    parts = {k: L["us:" + k + "NO"] for k in G.WHOLE}
    left = L["us:DGORDER"] - sum(parts.values())
    L["calc:real_durable"] = sum(v / P[G.WHOLE[k]] * np.nanmean(P[G.WHOLE[k]][b0]) for k, v in parts.items()) + left / P["339"] * np.nanmean(P["339"][b0])
    L["calc:months"] = M.ratio(L["us:AMDMUO"], M.mean3(L["us:AMDMVS"]))
    L["calc:btb"] = M.ratio(M.mean3(L["us:DGORDER"]), M.mean3(L["us:AMDMVS"]))
    three = []
    for k, kd in (("DEU:orders", "amt"), ("ESP:ob", "lvl"), ("USA:oi", "bal")):
        q = M.reading(L[k], kd)
        i = np.nonzero(np.isfinite(q))[0]
        s = np.full(M.N, np.nan)
        order = np.sort(q[i])
        s[i] = 100 * np.searchsorted(order, q[i]) / max(1, len(i) - 1)
        three.append(s)
    L["calc:three"] = np.mean(three, 0)
    return L


def industries(L):
    out = []
    for k, name in dict({"AMTM": "All manufacturing", "AMDM": "All durable goods"}, **G.IND).items():
        no, uo, vs, ti = (L.get("us:" + ("DGORDER" if k + p == "AMDMNO" else k + p)) for p in ("NO", "UO", "VS", "TI"))
        f = M.facts(no, "amt")
        i = M.last(no)
        b, s3 = M.mean3(no), M.mean3(vs)
        row = {"k": k, "n": name, "m": f["m"], "v": r(f["v"], 0), "yoy": r(f["r"]), "was": r(f["r3"]), "y12": r(f["r12"]), "ph": f["ph"], "pct": r(f["pct"], 0), "btb": r(b[i] / s3[i], 2), "uo": r(M.yoy(uo)[M.last(uo)]), "wait": r(uo[M.last(uo)] / s3[M.last(uo)]),
               "ti": r(M.yoy(ti)[M.last(ti)]), "stock": G.STOCKS.get(k)}
        p = L["price:" + G.PRICE[k]] if k in G.PRICE else L["us:PCUOMFGOMFG"] if k == "AMTM" else None
        q = M.reading(no / p, "amt") if p is not None else M.reading(L["calc:real_durable"], "amt")
        row["real"] = r(q[M.last(q)])
        out.append(row)
    return out


def countries(L, freq):
    out = []
    for c, (name, s, kd) in G.LAND.items():
        x = L.get(s)
        if x is None or not np.isfinite(x).any():
            continue
        f = M.facts(x, kd)
        px = L.get("px:sp" if c == "USA" else "px:" + c)
        st = None
        if px is not None:
            i = M.last(px)
            st = [r(100 * (px[i] / px[i - h] - 1)) if math.isfinite(px[i - h]) else None for h in (3, 12)]
        rd = M.reading(x, kd)
        i = M.last(rd)
        better = rd[i] - rd[i - 12]
        out.append({"c": c, "n": name, "id": s, "kd": kd, "u": G.unit(s), "m": f["m"], "q": f["q"], "v": r(f["v"], keep(1, f["v"])), "r": r(f["r"]), "r3": r(f["r3"]), "r12": r(f["r12"]), "pct": r(f["pct"], 0), "ph": f["ph"], "better": None if not math.isfinite(better) else bool(better > 0),
                    "faster": None if f["r3"] is None else bool(f["r"] > f["r3"]), "from": f["from"], "stock": st, "old": M.at(f["m"]) < M.last(L["USA:oi"]) - 6})
    return out


def breadth(L, since="1996-01"):
    """month by month: of 100 countries, how many have better orders than a year before, and than three months before"""
    R = []
    for c, (_, s, kd) in G.LAND.items():
        if s in L:
            x = L[s]
            R.append(M.reading(M.held(x) if M.gap(x) == 3 else x, kd))
    R = np.stack(R)
    a, b = np.stack([M.ago(x, 12) for x in R]), np.stack([M.ago(x, 3) for x in R])
    out = {}
    for k, q in (("year", a), ("quarter", b)):
        ok = np.isfinite(R) & np.isfinite(q)
        n = ok.sum(0)
        with np.errstate(invalid="ignore"):
            v = np.where(n >= 15, 100 * ((R > q) & ok).sum(0) / np.maximum(n, 1), np.nan)
        v[:M.at(since)] = np.nan
        out[k] = v
        out["n_" + k] = n
    return out


def his(L, tv, bank):
    """one row for every ticker of his order lists: what it is, the figure, and where it comes from; nothing left out without a reason"""
    lists, where = K.rows(tv)
    out = []
    want = [s for s in where if s not in K.T]
    more = bank(want) if want else {}
    for s, names in where.items():
        row = {"t": s, "lists": sorted(set(names))}
        if s in K.T:
            name, sid, how, note = K.T[s]
        elif K.output(s):
            name, sid, how, note = (more.get(s) or {}).get("name") or s, None, "other", "Factory output, not orders: you keep it beside them. It is on Industry strength and in your watchlist pages."
        elif s in more and more[s]["v"] and M.at(max(more[s]["v"])) > M.last(L["USA:oi"]) - 9:
            q = more[s]
            name, sid, how, note = q["name"] or s, "his:" + s, "same", "From the watchlist barometers' own copy (%s)." % (q["by"] or "source not named")
            L[sid] = M.line(q["v"])
        else:
            name, sid, how, note = s, None, "none", "New in your list. No free source has been matched to it yet."
        row.update(n=name, how=how, note=note)
        if sid and sid in L and np.isfinite(L[sid]).any():
            kd = K.kind(s, sid)
            f = M.facts(L[sid], kd if kd not in ("mom",) else "amt")
            x = L[sid]
            i = M.last(x)
            row.update(id=sid, kd=kd, u=G.unit(sid), m=f["m"], q=f["q"], v=r(x[i], keep(1, x[i])), m1=r(f["m1"]), y1=r(f["y1"]), pct=r(f["pct"], 0), ph=f["ph"], **{"from": f["from"]})
            row["shows"] = K.shows(s)
            row["spark"] = [r(v) for v in M.reading(x, "amt" if kd == "mom" else kd)[i - (57 if f["q"] else 59):i + 1:3 if f["q"] else 1]]
        elif how in ("same", "stand", "calc"):
            row.update(how="none", note="The source hasn't answered yet: " + note)
        out.append(row)
    one = {}
    for x in out:                                                            # tickers that show the same figure the same way share a row
        k = (x.get("id"), x.get("shows")) if x.get("id") else x["t"]
        if k in one:
            one[k]["also"].append(x["t"])
            one[k]["lists"] = sorted(set(one[k]["lists"] + x["lists"]))
        else:
            one[k] = dict(x, also=[])
    out = list(one.values())
    rank = {"same": 0, "calc": 1, "stand": 1, "other": 3, "none": 2}
    out.sort(key=lambda x: (rank[x["how"]] > 1, not x["n"].startswith("United States"), rank[x["how"]], -(x.get("v") or 0) if x.get("kd") == "amt" and x["n"].startswith("United States") else 0, x["n"]))
    return lists, out


def companies(doc):
    """US companies by the orders they hold but haven't delivered, as filed: from the Forward orders engine"""
    out = []
    for x in (doc or {}).get("top_25_by_score") or []:
        d = x.get("data") or {}
        if d.get("rpo_latest_usd"):
            out.append({"t": x["ticker"], "n": x["name"], "i": x.get("industry"), "b": r(d["rpo_latest_usd"] / 1e9), "y": r(d.get("rpo_growth_yoy_pct")), "m": d.get("rpo_as_of"), "cap": r((x.get("market_cap") or 0) / 1e9, 0)})
    return sorted(out, key=lambda x: -(x["b"] or 0))


def tests(D, L):
    tr, falls = L.get("px:sptr"), Y.fell(D["day:sp"])
    F = {h: Y.ahead(tr, h) for h in Y.HOR}
    rows, Z = {}, {}
    for k, (n, w, kd, lag, g) in G.ALL.items():
        x = L[k]
        o = Y.gauge(x, kd, lag, tr, falls)
        rows[k] = {f: {"v": q["v"][12], "v6": q["v"][6], "h": {e: [r(z[0], 2), r(z[1])] if z else None for e, z in ((e, q["h"][e][12]) for e in Y.ERA)}, "h6": {e: [r(z[0], 2), r(z[1])] if z else None for e, z in ((e, q["h"][e][6]) for e in Y.ERA)},
                       "up": {e: [None if not z else [r(z[0]), r(100 * z[1], 0), r(100 * z[2], 0) if z[2] is not None else None, z[3]] for z in q["up"][e]] for e in Y.ERA}} for f, q in o.items()}
        for f, s in Y.forms(x, kd).items():
            z = Y.own_past(s)
            z = M.ago(z, lag) if lag else z
            if np.isfinite(z[M.at("1996-01"):M.at("2010-12") + 1]).sum() >= 60:
                Z[k + "/" + f] = z
    base = {}
    for e, (a, b) in Y.ERA.items():
        q, w = F[12][M.at(a):M.at(b) + 1], falls[M.at(a):M.at(b) + 1]
        q, w = q[np.isfinite(q)], w[np.isfinite(w)]
        base[e] = [r(q.mean()), r(100 * (q > 0).mean(), 0), r(100 * w.mean(), 0), len(q)]
    real, usual, share = Y.luck(Z, F)
    rec = L["us:USREC"]
    lead = {}
    for k in ("USA:oi", "us:NOCDFSA066MSFRBPHI", "us:AMTMNO", "us:NEWORDER", "us:DGORDER", "TWN:orders", "DEU:orders"):
        a, b = (Y.tide(L[k], G.ALL[k][2], L["us:" + q]) for q in ("IPMAN", "MANEMP"))
        best = lambda t: max((q for q in t if q[1] is not None), key=lambda q: q[1])  # noqa: E731
        lead[k] = {"output": [best(a)[0], r(best(a)[1], 2)], "jobs": [best(b)[0], r(best(b)[1], 2)], "line": [r(q[1], 2) for q in a]}
    warn = {k: Y.recessions(L[k], G.ALL[k][2], rec, lag=G.ALL[k][3]) for k in ("USA:oi", "us:NOCDFSA066MSFRBPHI", "us:DGORDER")}
    # ---- which country, which industry
    C = [c for c in G.LAND if ("px:" + c in L or c == "USA") and G.LAND[c][1] in L]
    px = np.stack([L["px:sp" if c == "USA" else "px:" + c] for c in C], 1)
    land = {}
    for form in ("level", "turn3", "turn12"):
        S = np.stack([M.ago(Y.own_past(Y.forms(L[G.LAND[c][1]], G.LAND[c][2])[form], 48), 2) for c in C], 1)
        land[form] = {str(h): {e: [r(q, 2) for q in v] for e, v in Y.across(S, np.stack([Y.ahead(px[:, j], h) for j in range(len(C))], 1), h).items()} for h in (6, 12)}
    first = {}
    for k in ("AMTMNO", "DGORDER", "NEWORDER"):
        a, b = L.get("first:" + k), L["us:" + k]
        if a is not None:
            q = np.isfinite(a) & np.isfinite(b)
            q[:M.at("2011-01")] = False
            q[M.last(b) - 11:] = False
            first[k] = r(float(np.mean(np.abs(b[q] / a[q] - 1))) * 100)
    return {"base": base, "gauges": rows, "luck": [real, r(usual), r(100 * share, 0), len(Z) * len(F)], "lead": lead, "recessions": warn, "countries": land, "n_countries": len(C), "revised": first}


def stocks(L):
    """the industries' orders against their stocks: failed companies included, from the booms and busts engine's own panel"""
    import io
    import store as S
    from industries import MAP
    z = np.load(io.BytesIO(S.raw(S.ROOT + "panel.npz")), allow_pickle=False)
    inds, ms = [str(x) for x in z["inds"]], [str(x) for x in z["months"]]
    ret, sp = z["ret"].astype(float), z["sp"].astype(float)
    T = len(ms) - 1                                                          # the last row is the month under way
    A = [(j, MAP[i]["m3"][0]) for j, i in enumerate(inds) if MAP.get(i, {}).get("m3") and MAP[i]["m3"][0] not in ("AMTM", "ACMS", "ACOG") and "us:" + MAP[i]["m3"][0] + "UO" in L]
    cut = slice(M.at(ms[0]), M.at(ms[0]) + T)
    col = [j for j, _ in A]
    W = {"orders": lambda k: M.reading(L["us:" + k + "NO"], "amt"), "backlog": lambda k: M.yoy(L["us:" + k + "UO"]), "btb": lambda k: M.ratio(M.mean3(L["us:" + k + "NO"]), M.mean3(L["us:" + k + "VS"])),
         "stocks": lambda k: M.reading(L["us:" + k + "NO"], "amt") - M.yoy(L["us:" + k + "TI"]), "turn": lambda k: (lambda q: q - M.ago(q, 3))(M.reading(L["us:" + k + "NO"], "amt"))}
    out = {}
    for n, f in W.items():
        a = np.full((M.N, len(A)), np.nan)
        a[cut] = np.stack([M.ago(f(k), 2)[cut] for _, k in A], 1)
        out[n] = {}
        for h in (6, 12):
            b = np.full((M.N, len(A)), np.nan)
            for t in range(T - h):
                b[cut.start + t] = 100 * (np.prod(1 + ret[t + 1:t + 1 + h][:, col], 0) - np.prod(1 + sp[t + 1:t + 1 + h]))
            out[n][str(h)] = {e: [r(q, 2) for q in v] for e, v in Y.across(a, b, h).items()}
    cum = np.vstack([np.zeros(len(inds)), np.cumsum(np.nan_to_num(np.log1p(ret)), 0)])
    six = {i: r(100 * (math.exp(cum[-1, j] - cum[-7, j]) - 1)) for j, i in enumerate(inds)}
    cs = np.r_[0, np.cumsum(np.log1p(np.nan_to_num(sp)))]
    return out, len(A), six, r(100 * (math.exp(cs[-1] - cs[-7]) - 1))


def words(doc, L):
    """what it comes to, in sentences that follow from the figures"""
    g = {x["id"]: x for x in doc["gauges"]}
    fo, dg, cap, ism, rd = g["us:AMTMNO"], g["us:DGORDER"], g["us:NEWORDER"], g["USA:oi"], doc["real_durable"]
    fast = [x for x in doc["gauges"] if x["group"] == "US surveys" and x["id"] != "us:SOANDI" and x["r3"] is not None]
    cool = sum(x["r"] < x["r3"] for x in fast)
    most = cool > len(fast) / 2
    b = doc["breadth"]
    up = dg["r"] > 0
    if up and rd["r"] > .5:
        head = "Orders are growing" + (", but the newest surveys are cooling" if most else ", and speeding up" if rd["r"] > (rd["r3"] or 0) + .5 else " at a steady pace")
    elif up:
        head = "Orders grow only because prices do" + (", and the newest surveys are cooling" if most else "")
    else:
        head = "Orders are shrinking" + (", but less than before" if dg["r"] > dg["r3"] else "")
    out = [["Durable goods", "Orders for machines, cars, planes and computers are %.1f%% %s a year earlier over the last three months. After price rises they are %s %.1f%%." % (abs(dg["r"]), "above" if up else "below", "up" if rd["r"] > 0 else "down", abs(rd["r"]))],
           ["All factories", "Counting food, fuel and chemicals too, orders are %s %.1f%% on a year, but %s %.1f%% after price rises." % ("up" if fo["r"] > 0 else "down", abs(fo["r"]), "up" if doc["real"]["r"] > 0 else "down", abs(doc["real"]["r"]))]]
    p = doc["parts"]
    top = sorted(p["rows"], key=lambda x: -x[1])
    lead, low = top[:3], top[-1]
    out.append(["Where it comes from", "%s, %s and %s bring %.1f of the %.1f points.%s" % (lead[0][0], lead[1][0].lower() if lead[1][0] != "Cars and parts" else "cars and parts", lead[2][0].lower(), sum(x[1] for x in lead), p["total"], " %s takes %.1f away." % (low[0], -low[1]) if low[1] < -.05 else "")])
    out.append(["What companies plan", "Orders for business equipment %s %.1f%% on a year, higher than in %d of 100 months since 1993. That is money companies spend to grow." % ("are up" if cap["r"] > 0 else "are down", abs(cap["r"]), round(cap["pct"]))])
    d = next(x for x in doc["industries"] if x["k"] == "AMDM")
    out.append(["Work in hand", "Durable goods makers hold %.1f months of work, and that pile is %s %.1f%% than a year ago: %s." % (d["wait"], "bigger by" if d["uo"] > 0 else "smaller by", abs(d["uo"]), "more is ordered than shipped" if d["btb"] >= 1 else "they ship more than they book")])
    out[-1][1] = out[-1][1].replace("bigger by %.1f%% than" % abs(d["uo"]), "%.1f%% bigger than" % abs(d["uo"])).replace("smaller by %.1f%% than" % abs(d["uo"]), "%.1f%% smaller than" % abs(d["uo"]))
    q = doc["test"]["lead"]["USA:oi"]
    out.append(["What comes next", "%d of %d US surveys are weaker than three months ago. The surveys turn about %d months before factory output and %d months before factory jobs, so %s." % (cool, len(fast), q["output"][0], q["jobs"][0], "slower output growth by %s is likely" % said(M.month(M.at(ism["m"]) + q["output"][0])) if most else "output should keep growing into %s" % said(M.month(M.at(ism["m"]) + q["output"][0])) if ism["r"] > 0 else "output is likely to stay weak into %s" % said(M.month(M.at(ism["m"]) + q["output"][0])))])
    tw, cn = g["TWN:orders"], g["CHN:orders"]
    out.append(["The rest of the world", "%d of 100 countries have better orders than a year ago, %d of 100 better than three months ago. Taiwan's export orders are %s %.0f%%, China's official survey is %s 50 (%.1f)." % (round(b["year"]), round(b["quarter"]), "up" if tw["r"] > 0 else "down", abs(tw["r"]), "under" if cn["v"] < 50 else "at or over", cn["v"])])
    q = [x for x in doc["industries"][2:] if x.get("s6") is not None and x["yoy"] > 15]
    if q:
        x = min(q, key=lambda x: x["s6"])
        if x["s6"] < -10:
            out.append(["Orders against stocks", "They disagree most in %s: orders are up %.0f%% on a year while the stocks fell %.0f%% in six months. Orders show what is already bought, stocks what investors expect next." % (x["n"][0].lower() + x["n"][1:], x["yoy"], -x["s6"])])
    out.append(["For stocks", "Orders say what factories will do, not what the S&P 500 will do. Since 2011 the index did better in the year after weak orders than after strong ones, and orders didn't tell which country's stocks would do better. The tests are below."])
    tone = "good" if up and rd["r"] > .5 and not most else "mixed" if up else "bad"
    return {"head": head, "tone": tone, "say": out, "cool": [cool, len(fast)]}


def build(D, state, freq, tv, bank, fwd, panel=None):
    L = lines(D)
    doc = {"schema": 1, "version": VERSION, "generated_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())}
    sp = L["px:sp"]
    i = M.last(sp)
    doc["sp"] = {k: r(100 * (sp[i] / sp[i - h] - 1)) for k, h in (("m1", 1), ("m3", 3), ("m6", 6), ("y1", 12))}
    doc["gauges"] = []
    for k, (n, w, kd, lag, g) in G.ALL.items():
        f = M.facts(L[k], kd)
        doc["gauges"].append({"id": k, "n": n, "w": w, "kd": kd, "u": G.unit(k), "group": g, "m": f["m"], "q": f["q"], "v": r(f["v"], keep(1, f["v"])), "r": r(f["r"]), "r3": r(f["r3"]), "r12": r(f["r12"]), "y1": r(f["y1"]), "m1": r(f["m1"]), "pct": r(f["pct"], 0), "ph": f["ph"], "from": f["from"]})
    for k, s in (("real", "calc:real"), ("real_durable", "calc:real_durable")):
        f = M.facts(L[s], "amt")
        doc[k] = {q: r(f[q]) for q in ("r", "r3", "r12", "pct")} | {"m": f["m"], "ph": f["ph"]}
    m, whole, d, rest = M.shares({k: L["us:" + k + "NO"] for k in G.PARTS}, L["us:AMTMNO"])
    doc["parts"] = {"m": m, "total": r(whole), "rows": sorted([[G.PARTS[k], r(v, 2)] for k, v in d.items()] + [["Everything else", r(rest, 2)]], key=lambda x: -x[1])}
    doc["industries"] = industries(L)
    doc["countries"] = countries(L, freq)
    B = breadth(L)
    j = M.last(L["USA:oi"])
    doc["breadth"] = {"m": M.month(j), "year": r(B["year"][j], 0), "quarter": r(B["quarter"][j], 0), "n": int(B["n_year"][j])}
    doc["lists"], doc["tickers"] = his(L, tv, bank)
    doc["live"] = [sum(1 + len(x["also"]) for x in doc["tickers"] if x.get("id")), sum(1 + len(x["also"]) for x in doc["tickers"])]
    doc["companies"] = companies(fwd)
    doc["test"] = tests(D, L)
    if panel:
        t, n, six, sp6 = panel(L)
        doc["test"]["industries"], doc["test"]["n_industries"] = t, n
        for x in doc["industries"]:
            if x["stock"]:
                x["s6"] = six.get(x["stock"][0])
        doc["sp"]["s6"] = sp6
    doc["as_of"] = max(x["m"] for x in doc["gauges"])
    doc["read"] = words(doc, L)
    doc["sources"] = state
    # ---- history: public figures as they are, the S&P 500 only as its yearly change
    H = {k: pack(L[k], 1 if kd == "amt" and np.nanmax(L[k]) > 500 else 2) for k, (_, _, kd, _, _) in G.ALL.items()}
    for c in doc["countries"]:
        H.setdefault(c["id"], pack(L[c["id"]], 1))
    for x in doc["tickers"]:
        if x.get("id"):
            H.setdefault(x["id"], pack(L[x["id"]], 1))
    for k in ("calc:real", "calc:real_durable", "calc:months", "calc:btb", "TWN:usa", "TWN:china", "TWN:asean", "TWN:europe", "TWN:japan", "DEU:home", "DEU:abroad"):
        if k in L:
            H[k] = pack(L[k], 2 if k in ("calc:btb", "calc:months") else 0 if k.startswith(("TWN", "calc:real")) else 1)
    H["b:year"], H["b:quarter"] = pack(B["year"], 0), pack(B["quarter"], 0)
    y = {"sp": M.yoy(sp), "output": M.yoy(M.mean3(L["us:IPMAN"])), "jobs": M.yoy(M.mean3(L["us:MANEMP"]))}
    hist = {"schema": 1, "generated_at": doc["generated_at"], "s": H, "y": {k: pack(np.where(np.arange(M.N) >= M.at("1952-01"), v, np.nan)) for k, v in y.items()}, "rec": spans(L["us:USREC"])}
    ind = {"schema": 1, "i": {}}
    for x in doc["industries"]:
        k = x["k"]
        ind["i"][k] = {p.lower(): pack(L["us:" + ("DGORDER" if k + p == "AMDMNO" else k + p)], 0) for p in ("NO", "UO", "VS", "TI") if "us:" + ("DGORDER" if k + p == "AMDMNO" else k + p) in L}
    return doc, hist, ind


def spans(x, since="1950-01"):
    out, on = [], None
    for i in range(M.at(since), M.last(x) + 2):
        v = x[i] == 1
        if v and on is None:
            on = i
        elif not v and on is not None:
            out.append([M.month(on), M.month(i - 1)])
            on = None
    return out


def publish(S, key, doc):
    b = json.dumps(doc, separators=(",", ":"), allow_nan=False, ensure_ascii=False).encode()
    S.s3().put_object(Bucket=S.BUCKET, Key=key, Body=b, ContentType="application/json", CacheControl="public, max-age=300")
    return len(b)


def main(log=print):
    import store as S
    warnings.filterwarnings("ignore")
    t0 = time.time()
    D, state, freq = X.everything(log)
    log("figures in, %.0f s" % (time.time() - t0))
    tv = S.doc("data/tv-watchlists.json")
    try:
        fwd = S.doc("data/forward-orders.json")
    except Exception:  # noqa: BLE001
        fwd = None
    doc, hist, ind = build(D, state, freq, tv, X.barometer, fwd, stocks)
    for k, v in ((OUT + ".json", doc), (OUT + "/history.json", hist), (OUT + "/industries.json", ind)):
        log("%s %d KB" % (k, publish(S, k, v) / 1000))
    log("%s | %d of %d tickers live | %.0f s" % (doc["read"]["head"], doc["live"][0], doc["live"][1], time.time() - t0))
    return doc


if __name__ == "__main__":
    main()
