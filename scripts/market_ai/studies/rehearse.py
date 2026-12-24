#!/usr/bin/env python3
"""rehearse - grade made-up predictions for days already past, in memory only, to prove that the grading works on real prices
before the first real grades are due. Nothing is written."""
import sys
from pathlib import Path

import numpy as np

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import grades as G  # noqa: E402
import sources  # noqa: E402
import stocks as K  # noqa: E402
import store as S  # noqa: E402
import targets as T  # noqa: E402

P = T.gather(with_web=False, log=lambda *a: None)
ids = [t["id"] for t in T.macro_targets(P)]
r = np.random.default_rng(1)
calls = [{"as_of": d, "macro": [{"id": i, "odds": .5, "base": .5, "rival": .5, "trial": {"m | x": .5}} for i in ids],
          "assets": [{"id": a[0], "score": float(r.normal()), "momentum": float(r.normal()), "bands": {"28": [-.08, .09], "91": [-.15, .17]}} for a in sources.ASSETS]} for d in ("2026-08-28", "2026-10-02", "2026-12-22")]
done = {}
print("macro graded", G.macro(P, calls, done), "markets graded", G.markets(P, calls, done))
for k, v in sorted(done.items()):
    print("  ", k, v)
for kind, bank in (("stocks", "sep"), ("funds", "sfp")):
    st = S.get(K.SH + "_state.json") or {}
    day = st.get(bank + "_last_day")
    _, raw = K.day_file(bank, "2026-09-01")
    big = sorted(raw, key=lambda t: -((raw[t][3] or 0) * (raw[t][4] or 0)))[:400]
    doc = {"names": big, "score": [float(x) for x in r.normal(size=400)], "momentum": [None] * 400, "group": ["S&P 500" if i % 2 else "others" for i in range(400)] if kind == "stocks" else ["all"] * 400}
    d2 = {}
    print(kind, "graded", G.names(kind, bank, day, "", [("2026-09-01", doc), (day, doc)], d2), d2)
