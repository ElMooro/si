"""docs - what the page and the icons read: one small index of every list, one document per list, the markets they are read against."""
from __future__ import annotations

import re

import numpy as np

import grid as G
import model as M
import record as R

VERSION = "1.0.0"
CUT = 500                                              # the first capture stopped every list at this many rows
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


def list_doc(t, T, rec, lid, name, ids, c, r, x, w, m, facts, tops, today):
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

        def ch(h):
            o = ago(a, h)
            return num(last - o if rt else (last / o - 1) * 100 if o > 0 else None, 3 if rt else 2)
        row = {"s": sid, "n": f.get("name") or "", "d": f.get("last"), "u": 1 if rt else 0, "q": None if slow else ch(13), "y": ch(52),
               "z": num(z, 2), "p": num(float(wt) * z / n * k, 4) if np.isfinite(z) else None}
        if f.get("open"):
            row["v"], row["b"] = sig(last), sig(ago(a, 52))
        rows.append(row)
    have = {t.names[i] for i in m}
    e = R.evidence(g, T, rec, r, c, gauge, x, tops)
    first = int(np.argmax(np.isfinite(gauge))) if np.isfinite(gauge).any() else g.n - 1
    # a list whose rows stopped updating has no reading today: its last one is named with its date, never carried on as if it were new
    seen = np.flatnonzero(np.isfinite(gauge))
    end = None if not len(seen) or seen[-1] == g.n - 1 else [num(gauge[seen[-1]], 0), g.dates[seen[-1]]]
    # what followed the fifth of the gauge we are in now
    q = None if gauge[-1] != gauge[-1] else int(min(gauge[-1] // 20, 4))
    doc = {"v": VERSION, "id": lid, "t": c["t"], "n": name, "l": c["l"], "g": c["g"], "k": c["k"], "f": c["f"], "s": s, "new": c.get("new", 0),
           "asof": g.dates[-1] if g.days[-1] <= today else G.iso(today), "read": r["v"], "rows_n": len(ids), "live": len(m), "cut": len(ids) == CUT,
           "blank": [x for x in ids if x not in have][:500],
           "hist": {"d0": int(g.days[first]), "g": [None if z != z else int(round(float(z))) for z in gauge[first:]]},
           "turn": k, "now": {"g": num(gauge[-1], 0), "w1": num(ago(gauge, 1), 0), "w4": num(ago(gauge, 4), 0), "w13": num(ago(gauge, 13), 0), "w52": num(ago(gauge, 52), 0), "q": q, "end": end},
           "rows": sorted(rows, key=lambda a: order[a["s"]]), "verdict": r["verdict"], "hind": r.get("hind", 0), "on": r.get("on", []), "with": r.get("with"),
           "tests": {o: {k2: v2 for k2, v2 in q2.items()} for o, q2 in r["tests"].items()},
           "ev": {"cut": e["cut"], "side": e["side"], "why": e["side_why"], "tops": e["tops"], "lead": e["lead"],
                  "alarms": {"n": e["alarms"]["n"], "hit": e["alarms"]["hit"], "usual": num(e["alarms"]["usual"], 3), "rows": e["alarms"]["rows"]},
                  "fifths": {o: [{"all": [num(a["all"][0], 4), a["all"][1]], "q": [[num(b[0], 4), b[1]] for b in a["q"]]} for a in f2] for o, f2 in e["fifths"].items()}}}
    return doc


def index_row(d):
    g = [x for x in d["hist"]["g"]]
    sp = g[::-13][:41][::-1]                           # the last ten years, one reading a quarter
    return {"id": d["id"], "t": d["t"], "n": d["n"], "l": d["l"], "g": d["g"], "k": d["k"], "f": d["f"], "s": d["s"], "v": d["now"]["g"], "a": d["now"]["w4"],
            "b": d["now"]["w52"], "vd": d["verdict"], "on": d["on"], "r": d["live"], "m": d["rows_n"], "c": int(d["cut"]), "sp": sp, **({"e": d["now"]["end"]} if d["now"]["end"] else {})}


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
            "on": [], "r": 0, "m": len(ids), "c": int(len(ids) == CUT), "sp": []}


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
