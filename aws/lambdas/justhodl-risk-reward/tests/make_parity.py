"""Writes tests/fixtures/risk-reward/parity.json: the engine's answers for a fixed input, which the page's
jh-risk-reward.js must match (tests/risk-reward-page.test.js). run_tests.py checks the file still matches the engine.
Run from the repo root: python3 aws/lambdas/justhodl-risk-reward/tests/make_parity.py"""
import json
import math
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "source"))
import rr_math as M  # noqa: E402

OUT = os.path.join(HERE, "..", "..", "..", "..", "tests", "fixtures", "risk-reward", "parity.json")


def case():
    rng = M.mulberry32(20261217)
    scale = 100000
    v = [0]
    for k in range(1, 1600):   # a drifting walk with a calm and a stormy spell, in the page's integer form
        vol = 0.009 if (k // 200) % 2 == 0 else 0.022
        u = rng() + rng() + rng() - 1.5
        v.append(int(round((0.0003 + u * vol * 2.0) * scale)))
    lr = [x / scale for x in v]
    B = 21
    plans = [(math.log(0.92), math.log(1.16)), (math.log(0.95), math.log(1.20))]
    mc = M.monte_carlo(lr, B, months=(1, 3), N=600, seed=M.fnv1a("PARITY|2026-12-17"), scale=1.15, plans=plans)
    closes = [1.0]
    for k in range(1, len(lr)):
        closes.append(closes[-1] * math.exp(lr[k]))
    dates = ["2000-01-01"] * len(closes)   # pct plans ignore dates once all are past 1996
    pt = M.plan_test(dates, closes, 63, "pct", 0.08, 0.16, step=5, since="1996-01-01")
    keep = {k: pt[k] for k in ("n", "win", "hit_target", "hit_stop", "timed_out", "ev", "ev_r", "mae_r")}
    return {"lr": {"scale": scale, "v": v}, "block": B, "months": [1, 3], "N": 600, "seed_text": "PARITY|2026-12-17",
            "seed": M.fnv1a("PARITY|2026-12-17"), "scale": 1.15, "plans": plans, "mc": mc,
            "plan_test": {"H": 63, "a": 0.08, "b": 0.16, "step": 5, "out": keep},
            "mulberry32_42": [M.mulberry32(42)() for _ in range(1)]}


if __name__ == "__main__":
    with open(OUT, "w") as f:
        json.dump(case(), f, separators=(",", ":"))
    print("wrote", os.path.relpath(OUT))
