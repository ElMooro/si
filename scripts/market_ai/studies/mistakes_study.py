#!/usr/bin/env python3
"""study mistakes - does learning from past misses make the next picks better? And do web lookups? Chosen on 2005-2010, judged on 2011 on."""
import sys
import time
from pathlib import Path

import numpy as np

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import attention as W  # noqa: E402
import cross as C  # noqa: E402
import mistakes as E  # noqa: E402
import stocks as K  # noqa: E402
import store as S  # noqa: E402

T0 = time.time()
kind = sys.argv[1]
P = K.panel(kind)
tg, k = ("fwd1", 1) if kind == "stocks" else ("fwd3", 3)
sc = C.walk(P, tg, C.METHODS["trees"], 2001, k)
print("learned %.0f s" % (time.time() - T0), flush=True)
groups = {"S&P 500": P["member"] & P["ok"], "all": P["ok"]} if kind == "stocks" else {"all": P["ok"]}
new = {"as it was": sc}
for lab, fit, lb, st in (("small weights on 5 years of misses", C.fit_line(0.05), 60, .5), ("full weights on 5 years of misses", C.fit_line(0.05), 60, 1.0), ("small weights on 2 years of misses", C.fit_line(0.05), 24, .5),
                         ("small trees on 5 years of misses", C.fit_trees(leaves=6, rounds=80, child=1500), 60, .5), ("small weights on all misses", C.fit_line(0.05), 400, .5)):
    new[lab] = E.corrected(P, sc, tg, k, fit, 2005, lb, st)
if "web" in sys.argv:
    n = P["ok"].shape[1]
    big = [P["names"][i] for i in np.flatnonzero(P["ok"][:, -40:].any(1))]
    kept = W.load(big, K.shift(P["months"][-1], -1), S.get(W.KEPT, S.PRIVATE))
    S.put(W.KEPT, kept, S.PRIVATE)
    f = W.features(P, kept)
    print("web lookups cover", {m: int(np.isfinite(f["lookups against a year ago"][:, j]).sum()) for j, m in enumerate(P["months"]) if m[5:] == "12" and m > "2015"}, "%.0f s" % (time.time() - T0), flush=True)
    for q, v in f.items():
        new["WEB " + q] = np.where(np.isfinite(v), v, np.nan)
        z = lambda a: (a - np.nanmean(a, 0)) / (np.nanstd(a, 0) + 1e-9)  # noqa: E731
        for s in (.3, -.3):
            new["WEB picks %+.1f x %s" % (s, q)] = np.where(np.isfinite(v), z(np.where(np.isfinite(v), sc, np.nan)) + s * z(v.astype(float)), z(np.where(np.isfinite(v), sc, np.nan)))
for g, ok in groups.items():
    for lab, s in new.items():
        for t2 in ("fwd1", "fwd3"):
            for nm, lo, hi in (("dev", "2005-01", "2010-12"), ("unseen", "2011-01", "9999")):
                j = C.judge(P, s, t2, ok, kind, lo, hi)
                h = E.helped(P, s, sc, t2, ok, lo[:4], hi) if lab != "as it was" else None
                if j:
                    print("%-7s %-40s %s %-6s %s | HELP %s" % (g, lab, t2, nm, C.line(j), h and ("%+.4f luck %.3f months %d" % (h["gain"], h["luck"] or 1, h["months"]))), flush=True)
    print("COMMON", g, E.common(P, sc, tg, ok))
print("WEIGHTS", sorted((E.weights(P, sc, tg, k, P["ok"].shape[1] - 2) or {}).items(), key=lambda z: -abs(z[1]))[:10], "%.0f s" % (time.time() - T0))
