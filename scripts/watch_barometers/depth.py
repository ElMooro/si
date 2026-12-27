"""depth - each list read through causes.py: what its answer means, which stories compete to explain it, which one the data back today.
moves.tsv holds what a rise and a fall mean for 60 kinds of thing, depth.tsv puts every list into one of them and says what that list adds."""
from __future__ import annotations

import re
from pathlib import Path

import numpy as np

import causes as K
import grid as G

HERE = Path(__file__).resolve().parent
OPEN = ("FRED:", "MULTPL:")


def table(name):
    return [l.split("\t") for l in (HERE / name).read_text(encoding="utf-8").splitlines() if l and l[0] != "#"]


def moves():
    return {r[0]: {"n": r[1], "d": r[2].split("|"), 1: (r[3], r[4].split()), -1: (r[5], r[6].split())} for r in table("moves.tsv")}


def lists():
    """tag -> (move, 1 when the list's high answer is a rise of it or -1, what this list adds)."""
    return {r[0]: (r[1], int(r[2]), r[3]) for r in table("depth.tsv")}


def links():
    return {(r[0], 1 if r[1] == "+" else -1, r[2]): r[3] for r in table("links.tsv")}


SURE = ((.75, "Most likely"), (.5, "Probably"))


def low(s):
    return s if s.split(" ")[0] in ("US",) else s[0].lower() + s[1:]


def lead(C, order):
    """The story with the most of its marks in place today; the one named first (his own reading) when two are level."""
    now = [(k, C.now(k)) for k in order]
    now = [(k, a) for k, a in now if a and a[1]]
    return max(now, key=lambda x: (round(x[1][0] / x[1][1], 2), -order.index(x[0]))) if now else (None, None)


def way(a):
    """Which way a list really goes. "Rising, but more slowly than usual" is a rise, though it stands low in its own past."""
    if re.match(r"(Yes|Rising), but", a[2] or ""):
        return 1
    if re.match(r"(No|Falling), but", a[2] or ""):
        return -1
    return a[0]


def read(d, C, M, L, J):
    """A list's deeper read: the kind of move and its side, the sentence for its card, what it means, the stories that could explain it in the
    order they fit today, each with how it would cause this move, his own reading first, and what this list adds."""
    move, sign, adds = L.get(d["t"], ("stocks" if d["s"] == "spx" else "economy", 1, ""))
    m, a = M[move], d.get("ans") or [0, 0, ""]
    if d["now"]["g"] is None:
        return None
    side = way(a) * sign
    order = [(side, k) for k in m[side][1]] if side else [(1, k) for k in m[1][1]] + [(-1, k) for k in m[-1][1]]
    order = list({k: (s, k) for s, k in reversed(order)}.values())[::-1]
    k, n = lead(C, [k for _, k in order])
    if not k:
        return None
    of, share = {k: s for s, k in order}, n[0] / n[1]
    word = next((w for x, w in SURE if share >= x), None)
    fact = a[2] if way(a) or re.search(r"\d", a[2] or "") else "No clear direction today"
    say = "%s. %s" % (fact, "%s because %s." % (word, J[move, side, k]) if word and side else "What fits best: %s." % low(K.STORIES[k][0]) if word else "Little stands behind it: only %d of %d signs that %s are in place." % (*n, low(K.STORIES[k][0])))
    near = lambda s: (lambda x: round(x[0] / x[1], 2) if x and x[1] else -1)(C.now(s))
    fit = sorted((k for _, k in order), key=lambda s: -near(s))
    return {"m": move, "side": side, "say": say, "mean": m[side][0] if side else None, "lead": k if word else None, "fit": [[s, of[s], J[move, of[s], s]] for s in fit], "his": order[0][1] if side else None, "adds": adds}


def figure(C, src):
    """The one figure behind a move, now and half a year ago; a licensed one only by how far it moved."""
    s, how, name = src
    if s not in C.t.ix:
        return None
    x = C.t.get(s)
    now, was = x[-1], x[-27]
    if not (np.isfinite(now) and np.isfinite(was)):
        return None
    v = K.reading(C.t, (s,), how)[-1]
    out = {"n": name, "how": how, "by": None if not np.isfinite(v) else round(float(v), 2)}
    if s.startswith(OPEN):
        out["v"], out["was"] = float("%.4g" % now), float("%.4g" % was)
    return out


def board(C, M, Y, T, rec):
    """causes.json: every mark today, every story with its own past, what each move means, and the falls and squeezes of the past."""
    return {"contract": "watch-causes.v1", "ver": K.VERSION, "asof": C.g.dates[-1], "marks": C.marks(), "stories": C.stories(Y), "moves": {k: {"n": m["n"], "f": figure(C, m["d"]), "up": m[1][0], "down": m[-1][0]} for k, m in M.items()},
            **K.past(C, T, rec)}


# the subject of an engine's page as a move, and the pages where one of his lists asks the page's own question
TOPIC = {"fall": ("crash", 1), "stocks": ("stocks", 1), "liquidity": ("liq", 1), "breadth": ("breadth", 1), "recession": ("ahead", -1), "fedrate": ("rates", 1), "yields": ("long", 1), "credit": ("credit", 1), "inflation": ("inflation", 1),
         "dollar": ("dollar", 1), "yen": ("yen", 1), "euro": ("euro", 1), "gold": ("gold", 1), "oil": ("oil", 1), "copper": ("metals", 1), "crypto": ("crypto", 1), "housing": ("homes", 1), "em": ("em", 1), "china": ("china", 1), "world": ("abroad", 1)}
PAGE = {"eurodollar": "ED", "repo": "RPMK", "plumbing": "EDPL", "funding-plumbing": "STL", "ofr": "STL", "fed-buying": "FBS", "cb-injection": "CB4", "central-banks": "CB4", "securities-held-outright": "FBS", "primary-dealers": "COLL", "yield-curve": "YC", "fedwatch": "FPRE",
        "term-premium": "TP1", "treasury-buyers": "USTS", "auctions": "USTS", "carry-trade": "ROCT", "carry": "ROCT", "boj-detail": "JPN", "vol-desk": "VIX", "crisis": "CRIS", "blackswan-watch": "SWAN", "canaries": "FUTR", "crisis-score": "CRSG", "ciss": "FSTR", "geo-risk": "EPU",
        "cds": "CRSK", "ice-bofa-indices": "ICE", "private-markets": "PRCR", "unemployment": "UPRE", "consumer-pulse": "CNS", "manufacturing": "MANI", "freight-pulse": "FRT", "sovereign-stress": "BSOV", "euro-fragmentation": "BTPB", "em-baskets": "EMLQ", "bonds": "BSTR",
        "global-liquidity": "GLIN", "liquidity-reversal": "GLTR", "korea-trade": "KOR", "china-money": "CHNL", "breadth-thrust": "BRTH", "retail-flow": "RTIN", "momentum": "MOM", "valuations": "PE", "bottom": "BOT", "global-cycle": "CYCL", "global-recession": "REC", "cot-extremes": "POS1",
        "dollar-indexes": "DXY", "foreign-flows": "TIC", "capital-inflows": "TIC", "commodity-monitor": "GCMP", "metals-miners": "GOLD", "ppi-acceleration": "PPI", "crypto-liquidity": "BTCL", "btc-cycle": "BTC", "altseason": "ALTS", "bond-map": "YLDW", "credit-desk": "CRMK",
        "rents-housing": "HPRE", "economic-surprise": "LEAD", "nowcast-desk": "LEAD", "systematic-flows": "LEVR", "cross-asset": "RORO", "regime-map": "RORO"}


def tell(deep, S, marks):
    """A deeper read with its words in it, for a page that loads nothing else."""
    if not deep or not deep["fit"]:
        return None
    k = deep["fit"][0][0]
    s = S[k]
    f, y = s["test"]["fall"], s["test"]
    yes, no = [[marks[m]["w"] for m in s["marks"] if marks[m]["on"] == v] for v in (1, 0)]
    return {"say": deep["say"], "mean": deep["mean"], "sure": bool(deep["lead"]), "n": s["n"], "what": s["what"], "for": s["for"], "of": s["known"], "yes": yes, "no": no, "next": s["next"], "stocks": s["stocks"], "credit": s["credit"], "dollar": s["dollar"], "tone": s["tone"],
            "test": {"at": y["at"], "f": f, "held": y["held"]}, "else": [[S[a]["n"], how, S[a]["for"], S[a]["known"]] for a, _, how in deep["fit"][1:4] if a in S]}


def topic(t, C, M, L, J, S, marks):
    """The same read for a subject of topics.py, made of all his lists about it."""
    if t["id"] not in TOPIC:
        return None
    move, sign = TOPIC[t["id"]]
    a = 1 if t["now"] >= 60 else -1 if t["now"] <= 40 else 0
    d = read({"t": "*", "s": "", "ans": [a, 0, t["hi"] if a > 0 else t["lo"] if a < 0 else ""], "now": {"g": t["now"]}}, C, M, {"*": (move, sign, "")}, J)
    return tell(d, S, marks)


def attach(doc, out, C, M, L, J, B):
    """The deeper read on every subject of topics.json, and on the pages that have a list of their own."""
    S, marks = B["stories"], B["marks"]
    for t in doc["topics"]:
        w = topic(t, C, M, L, J, S, marks) if t.get("now") is not None else None
        if w:
            t["why"] = w
    by, own = {d["t"]: d for d in out.values()}, {}
    for page, tag in PAGE.items():
        d = by.get(tag)
        if d and d.get("deep") and page in doc["pages"]:
            own[page] = {"id": d["id"], "list": d["n"], **tell(d["deep"], S, marks)}
    doc["why"] = own
    return doc
