#!/usr/bin/env python3
"""study swings - is the edge in S&P 500 swings more than the obvious: calm follows storms? Every recipe against a rival that
knows the latest swings, the past year's and the VIX."""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import learn as L  # noqa: E402
import targets as T  # noqa: E402

P = T.gather(with_web=False)
for t in T.macro_targets(P):
    if t["id"] in ("spx_swings_28", "vix_up_28"):
        rs = T.compare(P, t, [x for x in T.plans() if x[1] in (None, "without the web") or x[0] == "small trees"])
        for r in rs:
            print("%-34s %-28s %-18s dev %s | unseen %s | against the rival %s" % (t["name"], r["method"], r["inputs"], T.short(r["dev"]), T.short(r["unseen"]),
                  L.better(r["p"], rs[0]["p"], t["y"], P["days"], L.UNSEEN, 2100, 26)), flush=True)
