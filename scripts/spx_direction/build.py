#!/usr/bin/env python3
"""build - once a day: the professionals' direction gauges for the S&P 500 drop box on the chart (Khalid, 2026-12-31: "Keep adding popula
tools and metrics that  hedge funds and institutions use to predict direction of future sp500 moves"). Free: it runs on GitHub's machine,
starts nothing on AWS and asks no paid service. "dry" as an argument writes nothing; "force" builds again on a day already done.

data/sp500-direction.json        today's reading of every gauge, a year ago, its place in its own past, and the tested record of every
                                 gauge in the box (worked out again on the first run of each month)
data/sp500-direction/<id>.json   one gauge's whole history: {"d": first day, "g": [days to the next], "v": [readings], "j": what is weighed}
No combined reading is shown: averaging all of them, only the ones that worked before 2011, or weighting each by its own record as it
stood every New Year does no better than the single best ones since 2011 (together.py; asked again every month, kept in "together")."""
from __future__ import annotations

from datetime import datetime, timezone
import json
import os
import sys

import numpy as np

import read as RD
import gauges as G
import record as R
import together as TG

VERSION = "1.1.0"
FRED = ["DFF", "DTB3", "DGS3MO", "DGS10", "THREEFYTP10", "DRTSCILM", "BAA10Y", "ICSA", "GACDFSA066MSFRBPHI", "NOCDFSA066MSFRBPHI", "UMCSENT", "USEPUINDXD", "DCOILWTICO", "NCBEILQ027S", "FBCELLQ027S",
        "BCNSDODNS", "CMDEBT", "FGSDODNS", "SLGSDODNS", "DODFFSWCMI", "NCBCEBQ027S", "MMMFFAQ027S", "BOGZ1FL664090005Q", "BOGZ1FL665080003Q"]
VINT = ["M2SL", "CPIAUCSL", "CPILFESL", "UNRATE", "PERMIT", "CFNAIMA3"]
PX = ["^GSPC", "^SP500TR", "DX-Y.NYB", "^VVIX", "^MOVE", "HG=F", "GC=F", "PL=F", "XLY", "XLP", "^SOX", "^DJT", "^DJI", "^RUT", "AUDJPY=X"]
MOST_MISSING = 12


def sig(x):
    return float("%.5g" % x)


def year_ago(p, day):
    v = G.at(p, day - 365, 45)
    return None if v is None else sig(v)


def one(g):
    """-> (its line in the summary, its own file)"""
    p = [(a, v) for a, _, v in g["p"]]
    last = {}
    for a, v in p:                                                      # one reading a day, the newest known
        last[a] = v
    p = sorted(last.items())
    z = [(a, a, v) for a, v in (((a, v) for a, _, v in g["judge"]) if g.get("judge") else p)]
    place = G.place([(a, k, sig(v)) for a, k, v in z])[-1][1]
    s = {"t": p[-1][0], "v": sig(p[-1][1]), "a": year_ago(p, p[-1][0]), "f": p[0][0], "n": len(p), "up": g["up"], "h": round(place if g["up"] > 0 else 100 - place, 1)}
    if g["redrawn"]:
        s["r"] = 1
    f = {"d": p[0][0], "g": [b[0] - a[0] for a, b in zip(p, p[1:])], "v": [sig(v) for _, v in p]}
    if g.get("judge"):
        j = {a: v for a, _, v in g["judge"]}
        f["j"] = [sig(j[a]) for a, _ in p]
    return s, f


def main(args):
    S = RD.Sources()
    now = datetime.now(timezone.utc)
    old = S.st.get(RD.PUB[0]) or {}
    if old.get("generated", "")[:10] == now.strftime("%Y-%m-%d") and old.get("version") == VERSION and not old.get("missing") and not {"force", "dry"} & set(args):
        print("already done today")
        return 0
    S.warm(FRED, VINT, PX, list(RD.FREE))
    made, bad = G.build(S)
    if len(bad) > MOST_MISSING:
        raise SystemExit("too many sources didn't answer, yesterday's readings stay: %s" % bad)
    sp = [x for x in G.clean(S.px("^GSPC")) if x[0] >= G.dn("1985-01-01")]
    days, px = np.array([a for a, _ in sp]), np.array([b for _, b in sp])
    gs, files = dict(old.get("gauges") or {}), {}
    for i, g in made.items():
        gs[i], files[i] = one(g)
    gs = {i: gs[i] for i in G.RULES if i in gs}
    doc = {"engine": "spx-direction", "version": VERSION, "generated": now.isoformat(timespec="seconds"), "as_of": G.ds(days[-1]), "gauges": gs, "missing": [b.split(":")[0] for b in bad]}
    if old.get("score") and old.get("judged", "")[:7] == now.strftime("%Y-%m") and old.get("version") == VERSION and "force" not in args:
        doc.update({k: old[k] for k in ("score", "tried", "best", "judged", "together", "hold", "beat") if k in old})
    else:
        with open(os.path.join(RD.HERE, "earlier.json")) as h:
            E = json.load(h)
        score, tried, best = R.judge(made, px, days, E["judged"])
        total, bills = G.clean(S.px("^SP500TR")), G.fr(S.fred("DTB3"))
        hold = R.cash(None, days, total, bills)
        for i, z in score.items():
            z["c"] = R.cash(R.hopeful(made[i], days), days, total, bills) if i in made else E["cash"].get(i)
        beat = [i for i, z in score.items() if z.get("c") and None not in z["c"] and all(a > b for a, b in zip(z["c"], hold))]
        print("holding", hold, "beaten in both periods by", {i: score[i]["c"] for i in beat})
        for i in beat:
            if i not in best:
                score[i]["v"] = "rule"
                best.append(i)
        doc.update(hold=hold, beat=beat, score=score, tried=tried, best=best, judged=now.strftime("%Y-%m-%d"), together=TG.together([R.hopeful(g, days) for g in made.values()], px, days))
        print("together", doc["together"])
    for i in doc["best"]:
        print("best", i, doc["score"][i]["v"], {k: z[:4] for k, z in doc["score"][i]["q"].items()})
    print("%d gauges, %d questions, as of %s, %d KB" % (len(gs), doc["tried"], doc["as_of"], len(json.dumps(doc)) // 1024))
    if "dry" in args:
        return 0
    for i, f in files.items():
        S.put(RD.PUB[1] + i + ".json", f)
    S.put(RD.PUB[0], doc)
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
