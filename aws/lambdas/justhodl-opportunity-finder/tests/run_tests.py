"""Tests for of_build (pure). Made-up random walks only; no network."""
import datetime as dt
import math
import os
import random
import sys
import time

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "source"))
sys.path.append(os.path.join(os.path.dirname(__file__), "..", "..", "..", "shared"))
import of_build as B  # noqa: E402


def walk(seed, n=8000, start="1993-01-04", drift=0.0003, vol=0.012):
    rnd = random.Random(seed)
    d = dt.date.fromisoformat(start)
    p, out = 100.0, []
    while len(out) < n:
        if d.weekday() < 5:
            p *= math.exp(drift + vol * rnd.gauss(0, 1))
            out.append((d.isoformat(), p))
        d += dt.timedelta(days=1)
    return out


def t_edge_needs_two_error_bars():
    rnd = random.Random(3)
    months = ["%04d-%02d-15" % (2011 + k // 12, k % 12 + 1) for k in range(150)]
    base = [{"d": d, "out": {"r": rnd.gauss(0, 1)}} for d in months for _ in range(20)]
    lucky = [{"d": d, "out": {"r": rnd.gauss(0.02, 1)}} for d in months]
    real = [{"d": d, "out": {"r": rnd.gauss(0.8, 1)}} for d in months]
    assert B.month_t(real, base) > 4 and abs(B.month_t(lucky, base)) < 2 and B.month_t(real[:5], base) is None


def t_levels():
    s, t = B.levels(100.0, 0.16)
    dist = 0.75 * 0.16 * math.sqrt(63 / 252.0)
    assert abs(s - 100 * (1 - dist)) < 1e-9 and abs((t - 100) - 2 * (100 - s)) < 1e-9


def t_outcome():
    dates = ["d%04d" % i for i in range(100)]
    up = [100.0] * 5 + [130.0] * 95
    o = B.outcome(up, dates, 0, 0.16)
    assert o["hit"] == "target" and o["r"] == 2.0 and o["days"] == 5
    dn = [100.0] * 3 + [80.0] * 97
    assert B.outcome(dn, dates, 0, 0.16)["hit"] == "stop"
    flat = [100.0] * 100
    o = B.outcome(flat, dates, 0, 0.16)
    assert o["hit"] == "time" and o["r"] == 0.0
    assert B.outcome(flat, dates, 50, 0.16) is None      # window not closed


def t_rank():
    assert B.pct_rank(5, list(range(10))) is None         # too short
    assert B.pct_rank(0, list(range(1, 31))) == 0.0
    assert B.pct_rank(100, list(range(30))) == 100.0


def t_no_lookahead():
    rs = B.asset_rows("X", walk(1))
    for k in range(len(rs)):
        an = B.analog(rs, k)
        if an:
            used = [r for r in rs[:k] if r["d"] in an["dates"]]
            assert all(r["out"]["end"] < rs[k]["d"] for r in used)
    assert rs[-1]["live"] and rs[-1]["out"] is None
    assert sum(1 for r in rs if r["live"]) == 1


def t_auc():
    assert B.auc([0.1, 0.2, 0.8, 0.9], [0, 0, 1, 1]) == 1.0
    assert B.auc([0.9, 0.8, 0.2, 0.1], [0, 0, 1, 1]) == 0.0


def t_stumps_learn():
    rnd = random.Random(3)
    X = [[rnd.uniform(-2, 2), rnd.uniform(-2, 2)] for _ in range(2000)]
    y = [1 if x[0] > 0.5 else 0 for x in X]
    m = B.fit_stumps(X, y, rounds=20)
    assert B.pred_stumps(m, [1.5, 0]) > 0.8 and B.pred_stumps(m, [-1.5, 0]) < 0.2
    w = B.fit_logistic(X, y)
    assert B.pred_logistic(w, [1.5, 0]) > B.pred_logistic(w, [-1.5, 0])


def t_options():
    c = B.bs_call(100, 100, 21 / 252.0, 0.2)
    assert 2.0 < c < 2.6
    pts = walk(5, 600)
    iv = [(d, 20.0) for d, _ in pts]
    tr = B.option_trades(pts, iv)
    assert tr and all(len(t) == 3 for t in tr)


def t_assemble():
    assets = []
    for i in range(12):
        sym = "^GSPC" if i == 0 else "A%d" % i
        assets.append({"sym": sym, "name": sym, "group": "us", "kind": "index", "rows": walk(10 + i, drift=0.0002 * (i % 3))})
    assets.append({"sym": "BILL", "name": "T-bill fund", "group": "bonds", "kind": "fund",
                   "rows": walk(77, drift=0.00015, vol=0.0004)})      # cash: listed, not scored
    mood = [(d, 50 + 40 * math.sin(k / 30.0)) for k, (d, _) in enumerate(walk(99)) if k % 5 == 0]
    side = {"ivx": {"^GSPC": [(d, 15 + 5 * math.sin(k / 50.0)) for k, (d, _) in enumerate(walk(98))]},
            "mood": {a["sym"]: mood for a in assets}, "cot": {}, "carry": {}}
    t0 = time.time()
    cache = {}
    doc, sig, hist, det = B.assemble(assets, side, assets[0]["rows"][-1][0], ml_cache=cache, log=lambda *a: None)
    took = time.time() - t0
    assert doc["rows"][0]["s"] == "^GSPC"
    assert len(doc["rows"]) == 12 and len(sig["rows"]) == 12
    assert [c["s"] for c in doc["cash_like"]] == ["BILL"] and "BILL" not in det
    ids = [m["id"] for m in doc["methods"]]
    assert ids == B.METHOD_ORDER
    for m in doc["methods"]:
        assert "in" in m["record"] and "out" in m["record"]
    assert doc["ml"]["years"], "walk-forward produced no years"
    for y, v in doc["ml"]["years"].items():
        assert v["trained_on"] >= 500
    assert hist and hist[0]["m"] >= "1996-01"
    # a second run reuses the cached yearly models
    t1 = time.time()
    B.assemble(assets, side, assets[0]["rows"][-1][0], ml_cache=cache, log=lambda *a: None)
    print("assemble 12 assets: %.1fs first, %.1fs cached" % (took, time.time() - t1))


if __name__ == "__main__":
    fails = 0
    for name, fn in sorted(globals().items()):
        if name.startswith("t_") and callable(fn):
            try:
                fn()
                print("PASS", name)
            except Exception as e:  # noqa: BLE001
                fails += 1
                import traceback
                traceback.print_exc()
                print("FAIL", name, e)
    sys.exit(1 if fails else 0)
