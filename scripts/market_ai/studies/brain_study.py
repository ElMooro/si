#!/usr/bin/env python3
"""study brain - do his ideas help the predictions? Counts and test results only; no word of a note is printed."""
import multiprocessing
import os
import sys
import time
from collections import Counter
from pathlib import Path

os.environ["OPENBLAS_NUM_THREADS"] = "1"
import numpy as np  # noqa: E402

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import brain as B  # noqa: E402
import cross as C  # noqa: E402
import features as F  # noqa: E402
import learn as L  # noqa: E402
import stocks as K  # noqa: E402
import targets as T  # noqa: E402

T0 = time.time()


def one(ij):
    P, ts, cols = W
    i, j = ij
    m, c = [("both together", "without the web"), ("both together", "with his notes"), ("small trees", "without the web"), ("small trees", "with his notes"), ("all readings, small weights", "his notes alone")][j]
    t, h = ts[i], ts[i]["h"]
    raw = L.walk(P["X"][:, cols[c]], t["train"], P["days"], h, L.METHODS[m], first=t["first"], min_rows=200)
    p, b = L.odds(raw, t["y"], P["days"], h, max(1, h // 7), first=t["first"] + 3)
    return ij, m, c, p, b


def main():
    global W
    ns, why = B.notes()
    print("notes read:", len(ns), why)
    k, n = B.read_notes({}, ns)
    print("notes with a testable market idea", k["with_rule"], "| with a company trait", k["with_trait"], "| since the review", k["since_review"], "| new rules", len(k["rules"]), flush=True)
    print("leanings", B.leaning(k["traits"]), {a: b["n"] for a, b in k["traits"].items()}, flush=True)
    data = B.monthly()
    print("monthly series", len(data), "%.0f s" % (time.time() - T0), flush=True)
    rules = list(k["rules"].values())
    print("rules said by two notes or more", sum(r["n"] > 1 for r in rules))
    v = B.test(sorted(rules, key=lambda r: -r["n"])[:250], data, "2026-12")
    print("verdicts of the notes' own rules", Counter(x["verdict"] for x in v.values()), "%.0f s" % (time.time() - T0), flush=True)
    if "stocks" in sys.argv:
        P = K.panel("stocks")
        w = B.leaning(k["traits"])
        his = B.ranking(P, w)
        for g, ok in (("S&P 500", P["member"] & P["ok"]), ("all", P["ok"])):
            for tg in ("fwd1", "fwd3"):
                for lab, lo, hi in (("dev", "2003-01", "2010-12"), ("unseen", "2011-01", "9999")):
                    print("his notes' ranking", g, tg, lab, C.line(C.judge(P, his, tg, ok, "stocks", lo, hi)), flush=True)
        return
    P = T.gather(with_web=False)
    P["ser"].update(B.readings(list(B.RL.RULES2) + rules, data))
    P["X"], P["names"] = F.layout(P["ser"], P["days"])
    g = np.array([P["ser"][s].group for s, _ in P["names"]])
    cols = {"without the web": np.flatnonzero(g != "brain"), "with his notes": np.arange(len(g)), "his notes alone": np.flatnonzero(g == "brain")}
    print("columns", {a: len(b) for a, b in cols.items()}, "%.0f s" % (time.time() - T0), flush=True)
    W = P, T.macro_targets(P), cols
    got = {}
    with multiprocessing.get_context("fork").Pool(4) as pool:
        for (i, j), m, c, p, b in pool.imap_unordered(one, [(i, j) for i in range(len(W[1])) for j in range(5)]):
            got[i, j] = m, c, p, b
            t = W[1][i]
            print("%-46s %-28s %-16s dev %s | unseen %s" % (t["name"][:46], m, c, *(T.short(L.judge_odds(p, b, t["y"], P["days"], lo, hi, 2 * t["h"] // 7)) for lo, hi in ((t["first"] + 3, 2010), (2011, 2100)))), flush=True)
    for i, t in enumerate(W[1]):
        for a, b in ((1, 0), (3, 2)):
            for lab, lo, hi in (("dev", 2003, 2010), ("unseen", 2011, 2100)):
                print("HELP", t["id"], got[i, a][0], lab, L.better(got[i, a][2], got[i, b][2], t["y"], P["days"], lo, hi, 26))


if __name__ == "__main__":
    main()
