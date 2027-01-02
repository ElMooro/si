"""Tests for justhodl-return-outlook (no network): python3 tests/run_tests.py"""
import math
import random
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "source"))
import ro_core as C  # noqa: E402
import lambda_function as L  # noqa: E402


def synth(seed=7, start="1927-01", end="2026-12"):
    rnd = random.Random(seed)
    grid = C.month_range(start, end)
    spx, baa, gs10, tb3, ff, un, eq, gdp, vix = {}, {}, {}, {}, {}, {}, {}, {}, {}
    p, b, g, t, u, e, y = 10.0, 1.8, 4.0, 3.5, 5.0, 100.0, 50.0
    for i, m in enumerate(grid):
        # wider credit spread today -> better returns next year (a planted, learnable link)
        p *= math.exp(0.006 + 0.004 * (b - 2.0) + rnd.gauss(0, 0.04))
        b = max(0.6, b + rnd.gauss(0, 0.12) - 0.03 * (b - 2.0))
        g = max(0.5, g + rnd.gauss(0, 0.15))
        t = max(0.0, min(g + 1, t + rnd.gauss(0, 0.2)))
        u = max(2.5, u + rnd.gauss(0, 0.15) - 0.02 * (u - 5.5))
        spx[m] = p
        if m >= "1934-01":
            tb3[m] = t
        if m >= "1953-04":
            baa[m] = b
            gs10[m] = g
        if m >= "1954-07":
            ff[m] = t + 0.1
        if m >= "1948-01":
            un[m] = u
        if m >= "1990-01":
            vix[m] = 15 + 30 * max(0, -math.log(p / spx[C.add_months(m, -1)]))
        if m >= "1945-01" and int(m[5:7]) in (1, 4, 7, 10):
            y *= 1.012
            e = p * 9.0
            gdp[m] = y
            eq[m] = e
    return {"spx": spx, "baa10y": baa, "gs10": gs10, "tb3": tb3, "ff": ff, "unrate": un, "equities": eq, "gdp": gdp,
            "vix": vix}


def test_known_lag_and_hold():
    s = {"2020-01": 1.0, "2020-04": 2.0}
    g = C.month_range("2020-01", "2020-12")
    k = C.known(s, g, lag=1, hold=3)
    assert "2020-01" not in k and k["2020-02"] == 1.0 and k["2020-04"] == 1.0 and k["2020-05"] == 2.0
    assert "2020-09" not in k   # carried at most 3 months past 2020-05's cut


def test_forward_and_quantile():
    s = {"2020-01": 100.0, "2020-07": 110.0}
    assert abs(C.forward(s, "2020-01", 6) - 10.0) < 1e-9 and C.forward(s, "2020-07", 6) is None
    assert C.quantile([1, 2, 3, 4, 5], 0.5) == 3


def test_ridge_recovers_weights():
    rnd = random.Random(3)
    xs = [[rnd.gauss(0, 1) for _ in range(3)] for _ in range(500)]
    ys = [5 + 2 * x[0] - 1 * x[2] + rnd.gauss(0, 0.5) for x in xs]
    b0, beta = C.ridge(xs, ys, 1.0)
    assert abs(b0 - 5) < 0.2 and abs(beta[0] - 2) < 0.15 and abs(beta[1]) < 0.15 and abs(beta[2] + 1) < 0.15
    _, shrunk = C.ridge(xs, ys, 5000.0)
    assert abs(shrunk[0]) < abs(beta[0]) / 3


def test_spearman():
    assert abs(C.spearman(list(range(20)), [x * 2 for x in range(20)]) - 1) < 1e-9
    assert abs(C.spearman(list(range(20)), [-x for x in range(20)]) + 1) < 1e-9


def test_verdict_and_reliability():
    assert C.verdict("12m", 12.0, 7.0) == "Better than usual"
    assert C.verdict("12m", 3.0, 7.0) == "Worse than usual"
    assert C.verdict("1m", 0.9, 0.7) == "About usual"
    t = {"1975 to 1995": {"rank_corr": 0.3}, "1996 to 2009": {"rank_corr": 0.12}, "2010 to 2026": {"rank_corr": 0.2}}
    assert C.reliability(t) == "useful"
    t["2010 to 2026"]["rank_corr"] = -0.1
    assert C.reliability(t) == "not reliable"


def test_call_uses_only_known_outcomes():
    d = synth()
    feats = C.complete(C.build_features(d, "2026-12"))
    c = C.call(feats, d["spx"], "2000-06", 12)
    assert c and all(m <= "1999-06" for m in c["analogs"])
    assert len(c["analogs"]) == C.K
    ms = sorted(c["analogs"])
    assert all(abs(C._gap(a, b)) >= C.GAP for i, a in enumerate(ms) for b in ms[i + 1:])
    assert c["p10"] <= c["p50"] <= c["p90"]


def test_build_end_to_end():
    d = synth()
    t0 = time.time()
    doc, hist = L.build(d, "2026-12-13T00:00:00+00:00")
    took = time.time() - t0
    assert took < 120, took
    assert set(doc["horizons"]) == {"1m", "6m", "12m"}
    for k, h in doc["horizons"].items():
        assert h["range_low"] <= h["middle"] <= h["range_high"] and 0 <= h["prob_up"] <= 100
        assert h["verdict"] in ("Better than usual", "Worse than usual", "About usual")
    assert doc["head"]["headline"].startswith("1 month")
    assert len(doc["factors"]) == 10 and all(f.get("third") for f in doc["factors"])
    assert len(doc["analogs"]) >= 10
    ic = doc["test"]["12m"]["all"]["rank_corr"]
    assert ic is not None and -1 <= ic <= 1
    assert all(doc["test"][k]["all"]["months"] > 300 for k in ("1m", "6m", "12m"))
    assert hist["calls"][0][0] >= C.TEST_FROM and hist["spx"][0][0] == "1950-01"
    import json
    json.dumps(doc, allow_nan=False)
    json.dumps(hist, allow_nan=False)
    print("  build %.1fs, 12m rank corr %.2f, headline %s" % (took, ic, doc["head"]["headline"]))


def test_run_dry_refuses_missing_inputs():
    try:
        L.run(None, data={"spx": {"2020-01": 1.0}}, dry=True)
    except RuntimeError as e:
        assert "missing inputs" in str(e)
    else:
        raise AssertionError("expected a refusal")


if __name__ == "__main__":
    fails = 0
    for name, fn in sorted(globals().items()):
        if name.startswith("test_") and callable(fn):
            try:
                fn()
                print("ok  ", name)
            except Exception as e:  # noqa: BLE001
                fails += 1
                print("FAIL", name, repr(e))
    sys.exit(1 if fails else 0)
