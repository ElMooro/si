"""docs - what the page and the icons read: one small index of every list, one document per list, the markets they are read against."""
from __future__ import annotations

import re

import numpy as np

import crashes
import grid as G
import model as M
import record as R

VERSION = "4.0.0"
OPEN = ("fred", "worldbank", "bis", "oecd", "eurostat", "imf", "treasury", "ustpar", "official-yields", "cftc", "bisfx", "regionalfed", "census", "lib")
WORDS = {"before": "Came before", "with": "Moves with it", "none": "No steady signal", "short": "Too short to judge"}


def num(x, n=2):
    return None if x is None or not np.isfinite(x) else round(float(x), n)


def sig(x, n=5):
    return None if x is None or not np.isfinite(x) else float("%.*g" % (n, float(x)))


def turned(c, x):
    """The vote and its gauge, turned so that a high number is what the list is about: an alarm, or strength."""
    k = M.turn(c)
    g = M.rank(x)
    return x * k, g if k > 0 else 100 - g


def ago(a, n):
    return a[-1 - n] if len(a) > n else np.nan


def strips(t):
    """Every row's change on a year, a letter a quarter since 1996: a (three deviations below its usual) to m (three above), a dot where
    there is none. It carries no price, so a licensed history can be drawn too."""
    g = t.g
    q = [i for i in range(g.n) if i == g.n - 1 or (g.dates[i][5:7] in ("03", "06", "09", "12") and g.dates[i + 1][5:7] != g.dates[i][5:7])]
    q = [i for i in q if g.dates[i] >= "1996"]
    A = t.F["y"][:, q]
    ok = np.isfinite(A)
    L = np.where(ok, np.round(np.clip(np.where(ok, A, 0), -3, 3) * 2) + 6, 13).astype(int)
    abc = np.array(list("abcdefghijklm."))
    return ["".join(r) for r in abc[L]], int(g.days[q[0]]), len(q)


def past(g, y, side, cut, s):
    """What the subject did after the list made the same call before, in both periods: [weeks, separate times, share right, usual share,
    average, usual average]."""
    out = {}
    for w in (1, -1):
        rows = []
        for k in (g.days < cut, g.days >= cut):
            k = k & np.isfinite(y) & np.isfinite(side) & (g.days >= G.dn(R.START))
            a, all_ = y[k & (side == w)], y[k]
            i = np.flatnonzero(k & (side == w))
            times = 1 + int((np.diff(i) > 13).sum()) if len(i) else 0
            rows.append([int(len(a)), times] + ([num(np.mean(a * w > 0), 3), num(np.mean(all_ * w > 0), 3), num(a.mean(), 4), num(all_.mean(), 4)] if len(a) >= 13 else [None] * 4))
        out["up" if w > 0 else "down"] = rows
    return out


def sides(rk):
    """1: the vote stands in its upper two fifths, -1: in its lower two, 0: between."""
    return np.where(np.isfinite(rk), np.where(rk >= 60, 1, np.where(rk <= 40, -1, 0)), np.nan)


def the_call(t, T, c, r, x, w, m, Y):
    """The call of the whole list, from all its rows at once: what they say together about its subject today (d), how many agree, and what
    followed when it said the same before. A list whose record holds is called on what it held for (o), and takes a side (f) only when this
    side, and the fifth of its past it stands in now, both did better than any other week in both periods."""
    s = M.subject(c)
    rk = M.rank(x)
    sd = sides(rk)
    d = int(sd[-1]) if np.isfinite(sd[-1]) else None
    z = t.F[r["v"]][m, -1] * np.sign(w)
    live = np.isfinite(z) & (w != 0)
    up, dn = int((live & (z > .25)).sum()), int((live & (z < -.25)).sum())
    out = {"s": s, "d": d, "r": num(rk[-1], 0), "up": up, "dn": dn, "mid": int(live.sum()) - up - dn, "h": Y[s][1], "cut": int(r["tests"].get(s, {}).get("cut", G.dn(R.SPLIT)))}
    out["past"] = past(t.g, Y[s][0], sd, out["cut"], s)
    if r.get("on") and d is not None:
        o = next((x for x in ("spx", "fall") if x in r["on"]), r["on"][0])
        sign = 1 if r["tests"][o]["a"][0] > 0 else -1
        y, cut = Y[o][0], int(r["tests"][o]["cut"])
        if o in ("fall", "recession"):
            y = np.where(np.isfinite(y), 2 * y - 1, np.nan)                 # happened: 1, did not: -1
        fifth = np.where(np.isfinite(rk), np.minimum(rk // 20, 4), -1)
        f, side = d * sign, past(t.g, y, sd * sign, cut, o)
        now = past(t.g, y, np.where(fifth == fifth[-1], f or 1, 0), cut, o)["up" if (f or 1) > 0 else "down"]
        better = lambda p: all(q[2] is not None and q[2] > q[3] and (q[4] - q[5]) * f > 0 for q in p)
        out["o"], out["f"] = o, f if f and better(side["up" if f > 0 else "down"]) and better(now) else 0
        out["held"], out["hh"], out["lean"] = side, Y[o][1], f
        if o in ("fall", "recession"):
            for q in side["up"] + side["down"]:
                q[4:] = [None, None]
    return out


def together(t, T, cat, V, Y, lists):
    """All his barometers about one subject as one vote: the average of their places in their own past, judged like any list."""
    out, own = [], {}
    for s in M.SUBJECTS:
        L = [lid for lid in V if cat[lid]["k"] == "b" and M.subject(cat[lid]) == s]
        if len(L) < 3:
            continue
        P = np.stack([M.rank(V[l]) for l in L])
        n = np.isfinite(P).sum(0)
        with np.errstate(all="ignore"):
            a = np.where(n >= 3, np.nansum(P, 0) / np.maximum(n, 1), np.nan)
        rk = M.rank(a)
        sd = sides(rk)
        if not np.isfinite(sd[-1]):
            continue
        e = R.two(t.g, a, Y[s][0], Y[s][1], R.own_path(T, s))
        now = [sides(M.rank(V[l]))[-1] for l in L]
        ok = bool(e and R.strength(e) >= 2 and e["a"][0] * e["b"][0] > 0 and e["a"][0] * e["b"][2] > 0 and min(abs(e["b"][1]), abs(e["b"][3])) >= 2)
        cut = e["cut"] if e else G.dn(R.SPLIT)
        out.append({"s": s, "n": len(L), "up": int(sum(x == 1 for x in now)), "dn": int(sum(x == -1 for x in now)), "d": int(sd[-1]), "r": num(rk[-1], 0), "h": Y[s][1], "holds": ok, "cut": int(cut),
                    "past": past(t.g, Y[s][0], sd, cut, s), "sign": None if not e else (1 if e["a"][0] > 0 else -1)})
    return out


def list_doc(t, T, rec, lid, name, ids, c, r, x, w, m, facts, tops, today, Y, st):
    g, s, k = t.g, M.subject(c), M.turn(c)
    v, gauge = turned(c, x)
    n = max(1.0, float(np.abs(w).sum()))
    F = t.F[r["v"]]
    rows = []
    order = {i: j for j, i in enumerate(ids)}
    for i, wt in zip(m, w):
        sid = t.names[i]
        a, rt = t.X[i], t.rt[sid]
        f = facts.get(sid, {})
        slow = t.sp[sid] > 45
        z, last = F[i, -1], ago(a, 0)

        big = rt and abs(last) > 1000 and G.is_expr(sid) and np.nanmin(a[-53:]) > 0          # a sum of amounts, not a rate: read in per cent

        def ch(h):
            o = ago(a, h)
            if big:
                return num((last / o - 1) * 100 if o > 0 else None, 2)
            return num(last - o if rt else (last / o - 1) * 100 if o > 0 else None, 3 if rt else 2)
        row = {"s": sid, "n": f.get("name") or "", "d": f.get("last"), "u": 1 if rt and not big else 0, "q": None if slow else ch(13), "y": ch(52),
               "z": num(z, 2), "p": num(float(wt) * z / n * k, 4) if np.isfinite(z) else None,
               "w": int(np.sign(wt)) * k, "h": st[0][i]}
        for key in ("how", "from", "by"):
            if f.get(key):
                row[key] = f[key]
        if f.get("open"):
            row["v"], row["b"] = sig(last), sig(ago(a, 52))
        if c["k"] != "b" and row["y"] is not None:                       # a table of countries: the change on a year against the usual size of its own changes, so that a rise is never drawn as a fall
            e = np.log(np.where(a[-572:] > 0, a[-572:], np.nan)) if not rt else a[-572:]
            mv = e[52:] - e[:-52]
            mv = mv[np.isfinite(mv)]
            if len(mv) >= 104 and (mv ** 2).mean() > 0:
                row["m"] = num(mv[-1] / np.sqrt((mv ** 2).mean()), 2)
        rows.append(row)
    have = {t.names[i] for i in m}
    e = R.evidence(g, T, rec, r, c, gauge, x, tops)
    first = int(np.argmax(np.isfinite(gauge))) if np.isfinite(gauge).any() else g.n - 1
    # a list whose rows stopped updating has no reading today: its last one is named with its date, never carried on as if it were new
    seen = np.flatnonzero(np.isfinite(gauge))
    end = None if not len(seen) or seen[-1] == g.n - 1 else [num(gauge[seen[-1]], 0), g.dates[seen[-1]]]
    # what followed the fifth of the gauge we are in now
    q = None if gauge[-1] != gauge[-1] else int(min(gauge[-1] // 20, 4))
    doc = {"ver": VERSION, "id": lid, "t": c["t"], "n": name, "l": c["l"], "g": c["g"], "k": c["k"], "f": c["f"], "s": s, "new": c.get("new", 0),
           "asof": g.dates[-1] if g.days[-1] <= today else G.iso(today), "read": r["v"], "rows_n": len(ids), "live": len(m), "call": the_call(t, T, c, r, x, w, m, Y), "strip": st[1:],
           "blank": [x for x in ids if x not in have][:1500],
           "hist": {"d0": int(g.days[first]), "g": [None if z != z else int(round(float(z))) for z in gauge[first:]]},
           "turn": k, "now": {"g": num(gauge[-1], 0), "w1": num(ago(gauge, 1), 0), "w4": num(ago(gauge, 4), 0), "w13": num(ago(gauge, 13), 0), "w52": num(ago(gauge, 52), 0), "q": q, "end": end},
           "rows": sorted(rows, key=lambda a: order[a["s"]]), "verdict": r["verdict"], "hind": r.get("hind", 0), "on": r.get("on", []), "with": r.get("with"),
           "tests": {o: {k2: v2 for k2, v2 in q2.items()} for o, q2 in r["tests"].items()},
           "ev": {"cut": e["cut"], "side": e["side"], "why": e["side_why"], "tops": e["tops"], "lead": e["lead"],
                  "alarms": {"n": e["alarms"]["n"], "hit": e["alarms"]["hit"], "usual": num(e["alarms"]["usual"], 3), "rows": e["alarms"]["rows"]},
                  "fifths": {o: [{"all": [num(a["all"][0], 4), a["all"][1]], "q": [[num(b[0], 4), b[1]] for b in a["q"]]} for a in f2] for o, f2 in e["fifths"].items()}}}
    return doc


def crash(d, C, t, m, fell):
    """What every row did in 2008 and in the Covid crash, and why a quiet one is quiet; then the list's own picture of both. Added in place."""
    first = {}
    for r in d["rows"]:
        i, k = t.ix[r["s"]], t.key.get(r["s"], r["s"])
        r["c"], r["a"] = C.row(i), int(t.g.year[int(np.argmax(np.isfinite(t.X[i])))])
        if k in first:
            r["tw"] = first[k]                                       # read from the same thing as this one, counted once
            continue
        first[k] = r["s"]
        if not r["w"]:
            r["no"] = "old" if not np.isfinite(t.X[i, -1]) else "young" if np.isfinite(t.X[i]).sum() < 156 else ("flat" if t.sp[r["s"]] <= 8 else "late") if r["z"] is None else "free"
    c = crashes.doc(C, [t.ix[s] for s in first.values()], t.key, fell)
    if c:
        d["crash"] = c


GROWS = {"GDPQ": 0, "GDPY": 0, "GGDP": 0, "GDPM": 0, "RSY": 0, "IPY1": 0, "IPY2": 0, "MPRY": 0, "LGRY": 0, "GPMI": 50, "PMI": 50, "MPMI": 50, "PMSV": 50, "PMCO": 50}


def counted(d, t, m, spx):
    """The answer of a table of countries or a shelf of stocks: how many rise, or how many beat the S&P 500, and which ones lead."""
    R_, tag = d["rows"], d["t"]
    word = lambda s, w: ["Few", "Mixed", "Most"][w + 1]
    if d["v"] == "map":
        L = [r for r in R_ if r["s"].startswith("ECONOMICS:") and len(r["s"]) > 12 and r["y"] is not None]
        if len(L) < 5:
            return None
        X = {r["s"]: ago(t.X[t.ix[r["s"]]], 0) for r in L}
        at, kind = GROWS.get(tag), {}
        for r in L:
            kind.setdefault(r["s"][12:], []).append(r)
        if max(map(len, kind.values())) >= 8:
            L = max(kind.values(), key=len)                                            # one measure, so that a country counts once
        up = int(sum(X[r["s"]] > at for r in L)) if at is not None else int(sum(r["y"] > 0 for r in L))
        z = sorted((r for r in L if r.get("m") is not None), key=lambda r: -r["m"])
        sh = up / len(L)
        return [1 if sh >= .6 else -1 if sh <= .4 else 0, int(sh >= .8 or sh <= .2), "%s in %d of %d %s" % ("Growing" if at is not None else "Rising", up, len(L), "figures" if len({r["s"][10:12] for r in L}) < .8 * len(L) else "countries"), up, len(L)], [r["s"] for r in z[:5]], [r["s"] for r in z[-5:][::-1]]
    L = [r for r in R_ if not r["u"] and r["q"] is not None]
    if len(L) < 3:
        return None
    z = sorted(L, key=lambda r: -r["q"])
    lead = [r["s"] for r in z[:5]], [r["s"] for r in z[-5:][::-1]]
    if d["g"] in ("IX", "ET", "ST", "CT", "CM", "HS", "RO", "CY") and tag not in ("WBUY", "PARK", "SHRT"):
        n, w = sum(r["q"] > spx for r in L), "%d of %d beat the S&P 500"
    elif tag == "WBUY":
        n, w = sum(r["q"] < 0 for r in L), "%d of %d are cheaper than 13 weeks ago"
    else:
        n, w = sum(r["q"] > 0 for r in L), "%d of %d are rising"
    sh = n / len(L)
    return [1 if sh >= .6 else -1 if sh <= .4 else 0, int(sh >= .8 or sh <= .2), w % (n, len(L)), int(n), len(L)], *lead


def answer(d, t, m, plain):
    """The answer to the list's own question, in words that are true as they stand: [side, sure, words]. A list that asks whether its rows
    rise is checked against how many of them really did, since a reading only says how unusual the move is."""
    v = d["now"]["g"]
    if v is None:
        return [0, 0, "No answer today"]
    side = 1 if v >= 60 else -1 if v <= 40 else 0
    if not d.get("hi"):
        up = [r["y"] if r["q"] is None else r["q"] for r in d["rows"]]
        up = [x for x in up if x]
        n = sum(x > 0 for x in up)
        sh = n / len(up) if up else .5
        return [1 if sh >= .6 else -1 if sh <= .4 else 0, 0, ("It is rising" if n else "It is falling") if len(up) == 1 else "%d of %d are rising" % (n, len(up))]
    if plain:
        h = 13 if d["read"] == "q" else 52
        says = {r["s"]: r["w"] for r in d["rows"]}                          # a price that falls is a rate that rises
        mv = [(t.X[i, -1] - ago(t.X[i], h)) * says.get(t.names[i], 0) for i in m]
        mv = [x for x in mv if x == x and x != 0]
        up = sum(x > 0 for x in mv) / len(mv) if mv else .5
        yes = d["ask"].split(" ")[0] in ("Is", "Are", "Do", "Does", "Has")
        if side <= 0 and up > .6:
            return [side, 0, "Yes, but more slowly than usual" if yes else "Rising, but more slowly than usual"]
        if side >= 0 and up < .4:
            return [side, 0, "No, but the fall is slowing" if yes else "Falling, but less than usual"]
    return [side, int(v >= 80 or v <= 20), d["hi"] if side > 0 else d["lo"] if side < 0 else "No clear answer today"]


def picture(d, t, T, rec, c, x, w, m, parts, fam, facts):
    """What the page needs to draw a list by what it is for: its families through time, what followed the same reading, the lines or the
    basket behind it. Added to the document in place."""
    g = t.g
    for r in d["rows"]:
        r["f"] = fam.get(r["s"], "OTH")
    q = [i for i in range(g.n) if g.dates[i] >= "1996" and (i == g.n - 1 or (g.dates[i][5:7] in ("03", "06", "09", "12") and g.dates[i + 1][5:7] != g.dates[i][5:7]))]
    d["fam"] = [{"c": f, "n": n, "g": num(a[-1], 0), "w13": num(ago(a, 13), 0), "w52": num(ago(a, 52), 0), "h": "".join("." if a[i] != a[i] else "abcdefghijklmnopqrstu"[int(round(a[i] / 5))] for i in q)}
                for f, (n, a) in sorted(parts.items(), key=lambda p: -p[1][0])]
    s, b = d["s"], c["k"] == "b"
    if b and d["now"]["q"] is not None:
        rk = M.rank(x)
        gauge = rk if d["turn"] > 0 else 100 - rk
        d["cone"] = cone(g, T[s], gauge, d["now"]["q"], s)
    live = [t.names[i] for i in m]
    if d["v"] in ("race", "picks") or c["k"] in ("s", "p"):
        d["basket"] = basket(t, live, T)
    if len(live) <= 6 or d["v"] == "line":
        push = {r["s"]: abs(r["p"] or 0) for r in d["rows"]}
        d["own"] = [own(t, k, facts.get(k, {}).get("open")) for k in (live if len(live) <= 6 else sorted(live, key=lambda k: -push[k])[:4])]


def cone(g, y, gauge, fifth, s):
    """What the market did after every week whose reading stood in today's fifth of its past, beside what it did after any week:
    the tenth, quarter, middle, three-quarter and ninetieth of the moves, 2 to 26 weeks on."""
    ok = np.isfinite(gauge) & (g.days >= G.dn(R.START))
    same = ok & (np.minimum(gauge // 20, 4) == fifth)
    i = np.flatnonzero(same)
    out = {"w": [], "q": [], "u": [], "n": int(1 + (np.diff(i) > 13).sum()) if len(i) else 0, "weeks": int(len(i)), "from": g.dates[np.flatnonzero(ok)[0]][:4] if ok.any() else None}
    for h in range(2, 27, 2):
        f = np.full(len(y), np.nan)
        f[:-h] = y[h:] - y[:-h]
        a, u = f[same & np.isfinite(f)], f[ok & np.isfinite(f)]
        if len(a) < 26:
            return None
        mv = (lambda v: v) if s in M.POINTS else (lambda v: (np.exp(v) - 1) * 100)
        out["w"].append(h)
        out["q"].append([num(v, 2) for v in mv(np.percentile(a, [10, 25, 50, 75, 90]))])
        out["u"].append([num(v, 2) for v in mv(np.percentile(u, [10, 25, 50, 75, 90]))])
        out["up"] = [num(np.mean(a > 0), 3), num(np.mean(u > 0), 3)] if h == 26 or h == 12 else out.get("up")
    return out


def basket(t, live, T):
    """An equal part in every row that is a price, set back to equal each week, beside the S&P 500: both 100 at the start."""
    g = t.g
    i = [t.ix[k] for k in live if not t.rt[k] and t.sp[k] <= 10]
    if len(i) < 2:
        return None
    with np.errstate(all="ignore"):
        L = np.log(np.where(t.X[i] > 0, t.X[i], np.nan)).astype(float)
    r = L - G.shift(L, 1)
    r = np.where(np.abs(r) > .8, np.nan, r)                                   # a split or a new base, not a week's move
    n = np.isfinite(r).sum(0)
    first = np.flatnonzero((n >= max(2, min(5, .2 * len(i)))) & (g.days >= G.dn("1996-01-01")))
    if len(first) < 26:
        return None
    a = first[0]
    with np.errstate(all="ignore"):
        wk = np.where(n > 0, np.nansum(np.expm1(r), 0) / np.maximum(n, 1), 0)
    v, sp = np.cumprod(1 + np.where(np.arange(g.n) > a, wk, 0))[a:] * 100, np.exp(T["spx"][a:] - T["spx"][a]) * 100
    k = np.arange(len(v) - 1, -1, -4)[::-1]
    beat = [j for j in i if np.isfinite(ago(t.X[j], 52)) and np.isfinite(t.X[j, -1]) and ago(t.X[j], 52) > 0 and np.isfinite(sp[-1])]
    base = float(np.exp(T["spx"][-1] - T["spx"][-53]) - 1)
    return {"d0": int(g.days[a + k[0]]), "v": [sig(z, 4) for z in v[k]], "s": [sig(z, 4) for z in sp[k]], "n": len(i), "n0": int(n[a]), "y": num((v[-1] / v[-53] - 1) * 100, 1) if len(v) > 53 else None,
            "sy": num(base * 100, 1), "q": num((v[-1] / v[-14] - 1) * 100, 1), "sq": num((np.exp(T["spx"][-1] - T["spx"][-14]) - 1) * 100, 1),
            "beat": int(sum(t.X[j, -1] / ago(t.X[j], 52) - 1 > base for j in beat)), "of": len(beat)}


def own(t, k, free):
    """One row's own line, a point every four weeks: its figures where the source is open, otherwise 100 at its start."""
    a = t.X[t.ix[k]].astype(float)
    i = np.flatnonzero(np.isfinite(a) & (t.g.days >= t.g.days[t.g.at("1980-01-01")]))
    e = np.arange(i[-1], i[0] - 1, -4)[::-1]
    v = np.array([next((a[k] for k in range(j, max(-1, j - 14), -1) if np.isfinite(a[k])), np.nan) for j in e])
    if not free and not t.rt[k] and np.isfinite(v[0]) and v[0] > 0:
        v = v / v[0] * 100
    z = a[max(0, i[-1] - 520):i[-1] + 1]
    z = z / (1 if free or t.rt[k] else a[e[0]] / 100)
    return {"s": k, "d0": int(t.g.days[e[0]]), "v": [sig(z_, 5) for z_ in v], "base": 0 if free or t.rt[k] else 1, "band": [sig(b, 5) for b in np.nanpercentile(z, [10, 50, 90])]}


def index_row(d):
    g = [x for x in d["hist"]["g"]]
    sp = g[::-13][:41][::-1]                           # the last ten years, one reading a quarter
    return {"id": d["id"], "t": d["t"], "n": d["n"], "l": d["l"], "g": d["g"], "k": d["k"], "f": d["f"], "s": d["s"], "v": d["now"]["g"], "a": d["now"]["w4"],
            "b": d["now"]["w52"], "w": d["v"], "ask": d["ask"], "ans": d["ans"], "vd": d["verdict"], "on": d["on"], "r": d["live"], "m": d["rows_n"], "sp": sp,
            "c": [d["call"][q] for q in ("d", "up", "dn", "mid")] + [d["call"].get("o"), d["call"].get("f")], **({"e": d["now"]["end"]} if d["now"]["end"] else {}),
            **({"dp": [d["deep"]["say"], d["deep"]["lead"]]} if d.get("deep") else {})}


THEME = {"GL": "LIQUIDITY", "FD": "LIQUIDITY", "CR": "STRESS", "CD": "CREDIT", "RT": "RATES", "BD": "RATES", "DX": "DOLLAR", "FX": "DOLLAR", "IN": "INFLATION",
         "BS": "BREADTH", "CY": "CRYPTO"}


def signals(d):
    """What a list whose record holds says today, for the engines that decide: a lean only from the outer fifths of the reading, where
    both periods point the same way; otherwise no lean. Every row carries its own record, so nobody has to take it on trust."""
    out = []
    for o in d.get("on") or []:
        q, f, t = d["now"]["q"], d["ev"]["fifths"].get(o), d["tests"][o]
        up = 1 if t["a"][0] * d["turn"] > 0 else -1                       # a high reading came before more (1) or less (-1) of it
        lean = 0
        if q in (0, 4) and f and all(x["q"][q][0] is not None for x in f):
            side = up if q == 4 else -up
            if all((x["q"][q][0] - x["all"][0]) * side > 0 for x in f):
                lean = side
        now = f[1]["q"][q][0] if f and q is not None else None
        out.append({"id": d["id"], "n": d["l"], "g": d["g"], "tag": d["t"], "theme": THEME.get(d["g"], "GROWTH"), "on": o, "h": t["h"], "v": d["now"]["g"], "lean": lean,
                    "after": num(now, 4), "usual": num(f[1]["all"][0], 4) if f else None, "since": int(G.iso(d["ev"]["cut"])[:4]), "t": [t["a"][1], t["b"][1]], "p": t["p"],
                    "page": "/barometers.html#l=" + d["id"]})
    return out


def blank_row(lid, name, ids, c):
    return {"id": lid, "t": c["t"], "n": name, "l": c["l"], "g": c["g"], "k": c["k"], "f": c["f"], "s": M.subject(c), "v": None, "a": None, "b": None, "vd": "blank",
            "on": [], "r": 0, "m": len(ids), "sp": []}


def markets(t, T, rec, events):
    """The S&P 500 and the other subjects week by week, the recessions and the dated events, once for every page."""
    g, i0 = t.g, t.g.at("1980-01-01")
    out = {"v": VERSION, "d0": int(g.days[i0]), "names": {k: v[0] for k, v in M.SUBJECTS.items()}, "points": list(M.POINTS), "s": {}}
    for k, y in T.items():
        a = y[i0:] if k in M.POINTS else np.exp(y[i0:])
        out["s"][k] = [sig(z) for z in a]
    on = np.nan_to_num(rec[i0:])
    e = np.diff(np.concatenate([[0], on, [0]]))
    out["rec"] = [[int(g.days[i0] + 7 * a), int(g.days[i0] + 7 * b)] for a, b in zip(np.flatnonzero(e > 0), np.flatnonzero(e < 0))]
    out["events"] = [{"d": x["d"], "k": x["kind"], "n": x["name"], "f": x.get("fall")} for x in events]
    return out


def provider_open(p, via):
    return (p or "").lower() in OPEN or (via or "").split(":")[0].lower() in OPEN


def clean(s):
    return re.sub(r"\s+", " ", s or "").strip()


def plain(name, sid):
    """A source's own name for a row, or nothing when it only repeats the code."""
    n = clean(re.sub(r"\s*\((MARKET|FRED|TVC)[^)]*\)$|\s*\(TradingView economics code\)$", "", name or ""))
    k = sid.split(":")[-1]
    return "" if n.upper() in (sid.upper(), k.upper(), k.upper() + " (" + sid.split(":")[0].upper() + ")") else n
