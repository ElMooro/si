"""Tests for justhodl-carry-trade. Run: python run_tests.py"""
import json
import math
import os
import random
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "source"))
os.environ.setdefault("AWS_DEFAULT_REGION", "us-east-1")
import ct_build as B  # noqa: E402


def world(seed=3, start="1995-01-02", end="2026-12-11"):
    """A made-up FX world: high-rate currencies drift up against the yen until two crashes, when they fall 15%."""
    rnd = random.Random(seed)
    cal = B.business_days(start, end)
    crash = set(range(900, 930)) | set(range(3500, 3530)) | set(range(7500, 7520))
    base = {"JPY": 0.3, "CHF": 1.0, "EUR": 2.5, "GBP": 4.5, "AUD": 5.0, "NZD": 5.5, "CAD": 3.5, "NOK": 4.0, "SEK": 3.0,
            "MXN": 9.0, "BRL": 12.0, "ZAR": 8.0, "TRY": 20.0, "PLN": 6.0, "HUF": 7.0, "CZK": 3.0, "ILS": 4.0, "INR": 7.0,
            "IDR": 8.0, "KRW": 3.0, "CNY": 3.0, "CLP": 5.0, "COP": 7.0, "DKK": 2.0, "USD": 3.0}
    fx, rates = {}, {}
    lv = {c: 1.0 for c in base}
    pts = {c: [] for c in base}
    for i, d in enumerate(cal):
        for c in base:
            if c == "USD":
                continue
            hi = base[c] > 3.6
            drift = (-0.006 if hi else 0.004) if i in crash else (0.0001 if hi else -0.00005)
            if c == "JPY":
                drift = 0.008 if i in crash else -0.0001
            lv[c] *= math.exp(drift + rnd.gauss(0, 0.005))
            pts[c].append((d, lv[c]))
    for c in base:
        if c != "USD":
            fx[c] = pts[c]
        rates[c] = [(d[:8] + "01", base[c]) for d in cal if d[8:10] in ("01", "02", "03") and d[5:7]]
    cot = {"JPY": [(d, -30000 + 40000 * math.sin(k / 30.0), 150000) for k, d in enumerate(cal[::5])],
           "CHF": [(d, -5000, 60000) for d in cal[::5]], "AUD": [(d, 20000, 150000) for d in cal[::5]]}
    stress = {"vix": [(d, 15 + (25 if i in crash else 0) + rnd.random()) for i, d in enumerate(cal)],
              "credit": [(d, 2 + (1.5 if i in crash else 0) + rnd.random() * 0.1) for i, d in enumerate(cal)],
              "jp2y": [(d, 0.1) for d in cal]}
    spx = []
    px = 1000.0
    for i, d in enumerate(cal):
        px *= 1 + (-0.01 if i in crash else 0.0004)
        spx.append((d, px))
    return fx, rates, cot, stress, [("S&P 500", spx)], cal, crash


def test_calendar_and_align():
    cal = B.business_days("2026-12-10", "2026-12-15")
    assert cal == ["2026-12-10", "2026-12-11", "2026-12-14", "2026-12-15"]
    a = B.align([("2026-12-09", 1.0), ("2026-12-14", 2.0)], cal, max_gap_days=3)
    assert a == [1.0, 1.0, 2.0, 2.0]
    assert B.align([("2026-12-01", 1.0)], cal, max_gap_days=3) == [None, None, None, None]
    # a Tuesday position known three days later
    assert B.align([("2026-12-08", 5.0)], cal, max_gap_days=10, lag_days=3) == [None, 5.0, 5.0, 5.0]


def test_monthly_rate_counts_from_next_month():
    m = B.monthly_effective([("2026-11-01", 4.0), ("2026-12-01", 5.0)])
    assert m == [("2026-12-01", 4.0), ("2027-01-01", 5.0)]


def test_trailing_rank_never_looks_ahead():
    xs = [float(i) for i in range(800)]
    p = B.trailing_rank(xs, win=1260, minn=500)
    assert p[499] is None and p[500] is not None and p[799] == 100.0
    ys = xs[:600] + [9999.0] * 200
    assert B.trailing_rank(ys, 1260, 500)[550] == p[550]


def test_pair_excess_adds_rate_gap():
    dlog = {"AUD": [None, 0.0], "JPY": [None, 0.0]}
    rate = {"AUD": [5.0, 5.0], "JPY": [0.0, 0.0]}
    e = B.pair_excess(dlog, rate, "AUD", "JPY", 1)
    assert abs(e - 0.05 / 252) < 1e-12


def test_despike():
    pts = [("a", 1.0), ("b", 1.01), ("c", 5.0), ("d", 1.02), ("e", 1.03)]
    assert [p[0] for p in B.despike(pts)] == ["a", "b", "d", "e"]


def test_find_unwinds_and_evaluate():
    cal = B.business_days("2000-01-03", "2003-12-31")
    idx, x = [], 100.0
    for i in range(len(cal)):
        x *= 0.99 if 300 <= i < 320 else 1.0005
        idx.append(x)
    eps = B.find_unwinds(cal, idx, drop=0.06)
    assert len(eps) == 1 and eps[0]["peak_i"] == 299 and eps[0]["loss_pct"] < -15
    sig = [295 <= i <= 300 for i in range(len(cal))]
    ev = B.evaluate(cal, sig, idx, eps, "2000-01-01", "2999")
    assert ev["unwinds"] == 1 and ev["caught"] == 1 and ev["false_alarms"] == 0
    assert ev["fall_odds_when_on_pct"] == 100.0 and ev["caught_by_chance_pct"] is not None


def test_build_all_end_to_end():
    fx, rates, cot, stress, markets, cal, crash = world()
    out = B.build_all(fx, rates, cot, stress, markets)
    json.dumps(out, allow_nan=False)
    n = out["now"]
    assert n["date"] == cal[-1] and n["gauge"] is not None and n["liquidity_state"] in ("ADDING", "NEUTRAL", "DRAINING")
    assert n["yen_basket"]["members"] and set(n["yen_basket"]["members"]) <= set(B.G10)
    # the made-up crashes after 1996 are found as unwinds
    peaks = [e["peak"] for e in out["episodes"]]
    assert any(cal[830] <= p <= cal[930] for p in peaks), peaks
    assert any(cal[7430] <= p <= cal[7520] for p in peaks), peaks
    # S&P 500 first in the market test, weights only from the training years and summing to 1
    assert out["market_test"][0]["market"] == "S&P 500"
    assert abs(sum(out["test"]["weights"].values()) - 1) < 1e-3
    assert out["test"]["train"]["years"] == "1996-2010"
    # pair grid: every funder, no currency against itself
    assert {p["funder"] for p in out["pairs"]} == set(B.FUNDERS)
    assert all(p["target"] != p["funder"] for p in out["pairs"])
    assert {r["funder"] for r in out["regions"]} <= set(B.FUNDERS)
    assert len(out["strip"]["dates"]) >= 52 and set(out["strip"]["rows"]) == set(B.TRIGGER_IDS)
    assert out["history"]["dates"][-1] == cal[-1]


def test_weights_come_from_lift():
    lifts = {k: {"lift": 1.0, "days_high": 500} for k in B.TRIGGER_IDS}
    lifts["crowd"] = {"lift": 2.0, "days_high": 500}
    lifts["vix_up"] = {"lift": 1.5, "days_high": 50}     # too few days: no weight
    w = B.fit_weights(lifts)
    assert w["crowd"] == 1.0 and w["vix_up"] == 0.0


if __name__ == "__main__":
    fails = 0
    for name, fn in sorted(globals().items()):
        if name.startswith("test_") and callable(fn):
            try:
                fn()
                print("PASS", name)
            except Exception as e:  # noqa: BLE001
                fails += 1
                print("FAIL", name, repr(e)[:300])
    print("%d tests passed" % (len([n for n in globals() if n.startswith("test_")]) - fails) if not fails else "%d failed" % fails)
    sys.exit(1 if fails else 0)
