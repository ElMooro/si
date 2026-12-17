"""Tests for the risk versus reward meter's pure math (python3 tests/run_tests.py)."""
import math
import os
import random
import sys
from datetime import date, timedelta

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "source"))
import rr_build as B   # noqa: E402
import rr_math as M    # noqa: E402
import rr_universe as U   # noqa: E402

FAILS = []
PASSES = []


def check(name, cond):
    print(("PASS " if cond else "FAIL ") + name)
    (PASSES if cond else FAILS).append(name)


def days(start, n, weekdays=True):
    out, d = [], date.fromisoformat(start)
    while len(out) < n:
        if not weekdays or d.weekday() < 5:
            out.append(d.isoformat())
        d += timedelta(days=1)
    return out


def walk(n, seed, drift=0.0003, vol=0.012, start=100.0):
    rng = random.Random(seed)
    out, p = [], start
    for _ in range(n):
        p *= math.exp(drift + vol * rng.gauss(0, 1))
        out.append(p)
    return out


def test_calendar():
    check("stocks count 252 days a year", M.per_year(days("2020-01-01", 600)) == 252)
    check("coins count 365 days a year", M.per_year(days("2020-01-01", 600, weekdays=False)) == 365)
    check("a month is 21 stock days", M.month_obs(252) == 21 and M.month_obs(365) == 30)


def test_rng_matches_the_page():
    r = M.mulberry32(42)
    got = [round(r(), 10) for _ in range(3)]
    # mulberry32(42) in JavaScript: 0.6011037519, 0.4482905590, 0.8524657935
    check("random numbers match the browser's", got == [0.6011037519, 0.448290559, 0.8524657935])
    check("seed text hashes the same every run", M.fnv1a("SPY|2026-12-16") == M.fnv1a("SPY|2026-12-16"))


def test_window_math():
    d = days("2010-01-01", 252 * 3 + 1)
    c = [100.0 * math.exp(0.10 * k / 252) for k in range(len(d))]
    w = M.window(d, c, [0.0] * len(d), 252, 0, len(d) - 1)
    check("steady growth over three years adds up", abs(w["total"] - (math.exp(0.30) - 1)) < 1e-9 and w["ret"] > 0.09)
    check("steady growth has no fall", w["dd"] == 0 or abs(w["dd"]) < 1e-12)
    c2 = c[:]
    for k in range(300, 400):
        c2[k] = c2[299] * 0.7
    w2 = M.window(d, c2, [0.0] * len(d), 252, 0, len(d) - 1)
    check("a 30% drop shows as the worst fall", abs(w2["dd"] + 0.30) < 1e-6)
    check("Calmar is return over the worst fall", abs(w2["calmar"] - w2["ret"] / 0.30) < 1e-6)


def test_capture():
    rb = [0.02, -0.01, 0.03, -0.02, 0.01, -0.03] * 3
    cap = M.capture(rb, rb)
    check("the S&P 500 against itself captures 100% both ways", abs(cap["up"] - 1) < 1e-9 and abs(cap["down"] - 1) < 1e-9)
    check("and has beta 1", abs(cap["beta"] - 1) < 1e-9)
    half = M.capture([x / 2 for x in rb], rb)
    check("a half-sized copy captures about half", 0.45 < half["up"] < 0.55 and 0.45 < half["down"] < 0.55)


def test_stretches():
    d = days("1996-01-01", 3000)
    c = [100.0 * math.exp(0.0005 * k) for k in range(len(d))]
    s = M.stretches(d, c, 63)
    check("a market that only rises wins every stretch", s and abs(s["p_up"] - 1) < 1e-12 and s["loss"] in (0, None))


def test_plan_test_has_no_look_ahead():
    d = days("1995-06-01", 4000)
    c = walk(len(d), 7)
    full = M.plan_test(d, c, 63, "vol", 1.0, 2.0, keep=10000)
    cut = 3000
    part = M.plan_test(d[:cut], c[:cut], 63, "vol", 1.0, 2.0, keep=10000)
    fs = {r[0]: r for r in full["sample"]}
    ps = {r[0]: r for r in part["sample"]}
    done = [k for k, r in ps.items() if d.index(k) + 63 < cut - 1]
    check("plans finished before a cut read the same with or without later prices",
          len(done) > 100 and all(fs[k] == ps[k] for k in done))
    check("each plan either wins, loses or times out",
          abs(full["hit_target"] + full["hit_stop"] + full["timed_out"] - 1) < 1e-9)


def test_plan_test_steady_rise_hits_target():
    d = days("1995-06-01", 2000)
    c = [100.0 * math.exp(0.004 * k) for k in range(len(d))]
    t = M.plan_test(d, c, 63, "pct", 0.10, 0.10)
    check("a steady rise hits a 10% target every time", t and abs(t["hit_target"] - 1) < 1e-12)


def test_monte_carlo():
    lr = M.log_returns(walk(6000, 3))
    a = M.monte_carlo(lr, 21, (1, 3), 500, 11, 1.0, [(math.log(0.9), math.log(1.2))])
    b = M.monte_carlo(lr, 21, (1, 3), 500, 11, 1.0, [(math.log(0.9), math.log(1.2))])
    check("the same seed draws the same paths", a == b)
    h = a["h"]["3"]
    p = h["plans"][0]
    check("plan odds add up to no more than 1", p["target"] + p["stop"] <= 1 + 1e-9)
    check("percentiles run low to high", h["p"] == sorted(h["p"]))
    wide = M.monte_carlo(lr, 21, (3,), 500, 11, 2.0)
    check("scaling volatility up widens the range",
          (wide["h"]["3"]["p"][-1] - wide["h"]["3"]["p"][0]) > (h["p"][-1] - h["p"][0]))


def test_calibration_uses_only_the_past():
    d = days("1996-01-01", 5000)
    c = walk(len(d), 5)
    one = M.calibrate(d, c, 21, 3, 200, "2001-01-01", 7, 3)
    cut = 4000
    two = M.calibrate(d[:cut], c[:cut], 21, 3, 200, "2001-01-01", 7, 3)
    a = {r[0]: r[1:4] for r in one["rows"]}
    b = {r[0]: r[1:4] for r in two["rows"]}
    shared = [k for k in b if k in a]
    check("calibration bands at a past date ignore later prices", len(shared) > 10 and all(a[k] == b[k] for k in shared))
    check("about nine in ten real outcomes land inside a 5-95 band on a random walk", 0.7 < one["inside"] <= 1.0)


def test_levels():
    lp = B.level_plan(100.0, 130.0, 90.0)
    check("target 30 up, stop 10 down is 3 to 1", lp["ok"] and abs(lp["rr"] - 3) < 1e-12 and lp["side"] == "long")
    sp = B.level_plan(100.0, 80.0, 105.0)
    check("a sell plan with target below and stop above is 4 to 1", sp["ok"] and sp["side"] == "short" and abs(sp["rr"] - 4) < 1e-12)
    check("a price past its target is flagged", B.level_plan(131.0, 130.0, 90.0)["ok"] is False)


def test_pick_rows():
    doc = {"picks": [{"ticker": "AAPL", "target": 250, "stop": 190, "name": "Apple"}],
           "table": {"columns": ["symbol", "target_price", "stop_loss"], "rows": [["BTC-USD", 120000, 80000]]}}
    rows = B.pick_rows(doc, "asset-picker")
    syms = sorted(r["s"] for r in rows)
    check("picks are read from lists and tables", syms == ["AAPL", "BTC-USD"])


def test_build_symbol():
    d = days("1995-01-02", 8200)
    spy = list(zip(d, walk(len(d), 1)))
    stock = list(zip(d, walk(len(d), 2, drift=0.0004, vol=0.02)))
    rf = [[x, 3.0] for x in d[::5]]
    px = stock[-1][1]
    picks = [{"src": "asset-picker", "target": px * 1.2, "stop": px * 0.9, "h": 63},
             {"src": "sell-strategies", "target": px * 0.85, "stop": px * 1.05, "h": 63}]
    det, row = B.build_symbol("TEST", stock, spy, rf, picks=picks, paths=400)
    check("a symbol builds its detail and board row", det is not None and row["s"] == "TEST")
    check("windows run 1, 3, 5, 10 years and since 1996", all(k in det["win"] for k in ("1y", "3y", "5y", "10y", "all")))
    check("calendar years start in 1996", det["years"][0]["y"] == 1996)
    check("the long pick reads 2 to 1", abs(det["picks"][0]["lv"]["rr"] - 2) < 1e-9)
    check("the sell pick reads 3 to 1 and is flagged short", abs(det["picks"][1]["lv"]["rr"] - 3) < 1e-9
          and det["mc"]["hist"]["plans"]["pick1"]["side"] == "short")
    spyd, spyr = B.build_symbol("SPY", spy, spy, rf, paths=400)
    check("the S&P 500 fund captures 100% of itself", abs(spyd["win"]["5y"]["cap"]["up"] - 1) < 1e-6)


def test_universe():
    check("the S&P 500 fund leads the key list", U.KEY[0] == "SPY" and U.BENCH == "SPY")
    check("history starts at the end of 1995", U.SINCE <= "1996-01-02")


def test_page_parity_file_matches_the_engine():
    """tests/fixtures/risk-reward/parity.json is what the page's jh-risk-reward.js is checked against; if the engine's
    math changes, rerun make_parity.py so the page test follows (and fix the page)."""
    import json
    import make_parity
    if not os.path.exists(make_parity.OUT):
        check("page parity file present", False)
        return
    want = json.load(open(make_parity.OUT))
    got = json.loads(json.dumps(make_parity.case()))
    check("page parity: Monte Carlo unchanged", got["mc"] == want["mc"])
    check("page parity: plan test unchanged", got["plan_test"] == want["plan_test"])


def test_range_pick_becomes_levels():
    d = days("1995-01-02", 8200)
    spy = list(zip(d, walk(len(d), 12)))
    stock = list(zip(d, walk(len(d), 11, drift=0.0004, vol=0.02)))
    rf = [[x, 3.0] for x in d[::5]]
    d0 = B.pick_rows({"ideas": [{"sym": "TEST", "name": "Test", "p10": -0.2, "p90": 0.4, "exp_12m": 0.1}]}, "asset-picker")
    check("a picker's 10%/90% range is read", d0 and d0[0]["lo"] == -0.2 and d0[0]["hi"] == 0.4)
    det, row = B.build_symbol("TEST", stock, spy, rf, picks=d0, paths=300)
    p = det["picks"][0]
    check("the range becomes a 2 to 1 plan over a year", p.get("from_range") and abs(p["lv"]["rr"] - 2) < 1e-9 and p["h"] >= 250)


if __name__ == "__main__":
    for name, fn in sorted(globals().items()):
        if name.startswith("test_") and callable(fn):
            try:
                fn()
            except Exception as e:  # noqa: BLE001
                check(name + " raised " + repr(e), False)
    print("%d passed, %d failed" % (len(PASSES), len(FAILS)))
    sys.exit(1 if FAILS else 0)
