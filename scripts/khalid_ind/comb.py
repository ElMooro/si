#!/usr/bin/env python3
"""comb - goes through every one of Khalid's notes again, each time looking for one other thing (Khalid, 2026-12-28 18:25 UTC: "Read my notes
again and again and again to see if there any more you can build"). This part is the counting part: no model, every note, seconds.

What comes out is counts beside public names (lexicon.py) and plain numbers, for example "vix: above 30, in 12 notes". No text of a note is
printed, saved or sent anywhere. Passes: which measures he speaks of and how; levels; one thing against another; tops and bottoms;
what he names together; videos apart from his own words."""
from __future__ import annotations

from collections import Counter, defaultdict
import itertools
import re

import lexicon as LX

WORD = {k: re.compile(r"(?<![\w$])(?:%s)(?![\w])" % v) for k, v in LX.T.items()}
CTX = {k: re.compile(r"(?<!\w)(?:%s)" % v) for k, v in LX.CONTEXT.items()}
UP, DOWN, NUM = (re.compile(r"(?<!\w)(?:%s)" % x) for x in (LX.UP, LX.DOWN, LX.NUM))
CUT = re.compile(r"(?<=[.!?;])\s+|\n+|\s[•*-]\s")


def sentences(text):
    out = []
    for s in CUT.split(re.sub(r"https?://\S+", " ", str(text or "")).lower()):
        w = (s or "").split()
        out += [" ".join(w[i:i + 45]) for i in range(0, len(w), 45)]      # speech without full stops
    return [s for s in out if s]


def found(s):
    return {k: m for k, r in WORD.items() for m in [r.search(s)] if m}


def near(s, m, rx, reach=32):
    """how far a word like "rising" stands behind or before the name; None when it is not near."""
    a, b = m.span()
    z = [x.start() - b for x in rx.finditer(s) if b <= x.start() <= b + reach] + [a - x.end() for x in rx.finditer(s) if a - reach // 2 <= x.end() <= a]
    return min(z) if z else None


def comb(notes):
    """notes: [(id, "note" or "video", text)] -> counts by name."""
    C = {"notes": Counter(), "terms": defaultdict(Counter), "levels": defaultdict(Counter), "against": Counter(), "pairs": Counter(), "tops": Counter(), "bottoms": Counter(), "pair_ctx": defaultdict(Counter), "three": Counter()}
    for _, kind, text in notes:
        C["notes"][kind] += 1
        ss = sentences(text)
        C["notes"]["words"] += len(text.split())
        said, pairs, ag, lv, tp, bt, pc = defaultdict(set), set(), set(), set(), set(), set(), defaultdict(set)
        for s in ss:
            f = found(s)
            if not f:
                continue
            ctx = {k for k, r in CTX.items() if r.search(s)}
            for k, m in f.items():
                u, d = near(s, m, UP), near(s, m, DOWN)
                way = None if u is None and d is None else "up" if d is None or (u is not None and u < d) else "down"
                said[k] |= ctx | ({way} if way else set()) | {"n"}
                if way:
                    said[k] |= {c + "_" + way for c in ctx & {"top", "bottom", "danger", "good", "leads"}}
                    if "top" in ctx:
                        tp.add((k, way))
                    if "bottom" in ctx:
                        bt.add((k, way))
                stop = min([q.start() for o, q in f.items() if q.start() > m.end()] + [len(s), m.end() + 40])       # the number belongs to the name before it
                for x in NUM.finditer(s, m.end(), stop):
                    w = {"over": "above", ">": "above", "under": "below", "<": "below", "above": "above", "below": "below"}.get(x.group(1), "at")
                    lv.add((k, "%s %s%s" % (w, x.group(2).replace(",", ""), x.group(3) or "")))
            ks = sorted(f)
            for a, b in itertools.combinations(ks, 2):
                pairs.add((a, b))
                pc[a, b] |= ctx & {"leads", "diverge", "danger", "good", "top", "bottom", "together"}
                ma, mb = f[a], f[b]
                x, y, p, q = (a, b, ma, mb) if ma.start() < mb.start() else (b, a, mb, ma)
                if re.fullmatch(LX.RATIO, s[p.end():q.start()] or "|"):
                    ag.add((x, y))
        for k, v in said.items():
            for z in v:
                C["terms"][k][z + ("" if kind == "note" else "_video")] += 1
        for k, v in lv:
            C["levels"][k][v] += 1
        C["against"].update(ag), C["pairs"].update(pairs), C["tops"].update(tp), C["bottoms"].update(bt)
        for k, v in pc.items():
            C["pair_ctx"][k].update(v)
        strong = [k for k in said if said[k] & {"danger", "good", "top", "bottom", "leads"}]
        if len(strong) <= 14:
            C["three"].update(itertools.combinations(sorted(strong), 3))
        if any(WORD[k] for k in said):
            C["notes"]["with"] += 1
    return C


def tell(C):
    """the counts as a plain document (names and numbers only)."""
    j = lambda k: " | ".join(k) if isinstance(k, tuple) else k  # noqa: E731
    return {"notes": dict(C["notes"]), "terms": {k: dict(v) for k, v in sorted(C["terms"].items(), key=lambda z: -z[1]["n"])}, "levels": {k: dict(v.most_common(14)) for k, v in C["levels"].items()},
            "against": {j(k): n for k, n in C["against"].most_common(160)}, "pairs": {j(k): [n, dict(C["pair_ctx"][k])] for k, n in C["pairs"].most_common(420)},
            "tops": {j(k): n for k, n in C["tops"].most_common(120)}, "bottoms": {j(k): n for k, n in C["bottoms"].most_common(120)}, "three": {j(k): n for k, n in C["three"].most_common(250)}}
