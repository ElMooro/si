"""Offline tests for justhodl-theme-heat: pure math and a whole run on made-up bars (no network, no AWS)."""
import gzip
import json
import math
import os
import random
import sys
from datetime import date, timedelta

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "source"))
sys.path.insert(0, os.path.join(HERE, "..", "..", "..", "shared"))
import th_build as B  # noqa: E402
import th_catalog as C  # noqa: E402

TESTS = []


def test(fn):
    TESTS.append(fn)
    return fn


def days(start, n):
    d, out = start, []
    while len(out) < n:
        if d.weekday() < 5:
            out.append(d.isoformat())
        d += timedelta(days=1)
    return out


@test
def fund_only_line_keeps_the_unbroken_run_of_fund_months():
    ln = {"2001-01": (1.0, "basket"), "2001-02": (1.1, "basket"), "2001-03": (1.2, "fund"), "2001-04": (1.3, "fund"),
          "2001-05": (1.25, "fund")}
    fo = B.fund_only_line(ln)
    assert sorted(fo) == ["2001-02", "2001-03", "2001-04", "2001-05"]
    assert B.fund_only_line({"2001-01": (1.0, "basket"), "2001-02": (1.1, "basket")}) == {}
    gap = {"2001-01": (1.0, "fund"), "2001-03": (1.1, "fund"), "2001-04": (1.2, "fund")}
    assert sorted(B.fund_only_line(gap)) == ["2001-03", "2001-04"]


@test
def monthly_takes_last_close_and_average_dollar_volume():
    rows = B.clean_daily([("2020-01-02", 10, 100), ("2020-01-03", 11, 300), ("2020-02-03", 12, None), ("2020-01-03", 11, 300)])
    m = B.to_monthly(rows)
    assert m["2020-01"][0] == 11 and abs(m["2020-01"][1] - (10 * 100 + 11 * 300) / 2) < 1e-9 and m["2020-01"][2] == 2
    assert m["2020-02"][1] is None


@test
def theme_line_uses_funds_then_basket_before_them():
    fund = {"2001-03": [10, 1, 20], "2001-04": [11, 1, 20]}
    bas = [{"2001-01": [1, 1, 20], "2001-02": [2, 1, 20], "2001-03": [2, 1, 20], "2001-04": [1, 1, 20]} for _ in range(3)]
    ln = B.theme_line([fund], bas)
    assert ln["2001-01"] == (100.0, "basket") and ln["2001-02"][1] == "basket" and abs(ln["2001-02"][0] - 200) < 1e-6
    assert ln["2001-04"][1] == "fund" and abs(ln["2001-04"][0] - 220) < 1e-6   # fund +10%, not the basket's -50%


@test
def basket_needs_three_names():
    bas = [{"2001-01": [1, 1, 20], "2001-02": [2, 1, 20]} for _ in range(2)]
    assert B.theme_line([], bas) == {}


@test
def percentiles_share_ties_and_skip_missing():
    p = B.pct_ranks({"a": 1, "b": 2, "c": 2, "d": None, "e": 3})
    assert p["a"] == 0 and p["e"] == 100 and p["b"] == p["c"] == 50 and "d" not in p


@test
def volume_surge_compares_with_the_year_before():
    d = {B.add_months("2000-01", i): [1, 100.0, 20] for i in range(12)}
    d["2001-01"] = [1, 200.0, 20]
    s = B.vol_surge_monthly([d, d, d])
    assert abs(s["2001-01"] - math.log(2)) < 1e-9 and "2000-12" not in s


@test
def momentum_is_against_the_sp500():
    line = {"2000-01": (100, "fund"), "2000-04": (120, "fund")}
    spx = {"2000-01": 100.0, "2000-04": 110.0}
    assert abs(B.rel(line, spx, "2000-04", 3) - (1.2 / 1.1 - 1)) < 1e-12
    assert B.rel(line, spx, "2000-04", 6) is None


@test
def backtest_finds_a_planted_edge_and_judges_it_later():
    random.seed(7)
    months = B.month_range("1995-01", "2020-12")
    panel, fwd = {}, {}
    for ym in months:
        panel[ym], fwd[ym] = {}, {}
        for k in range(20):
            m6 = random.gauss(0, 0.1)
            panel[ym]["t%d" % k] = {"m3": random.gauss(0, 0.1), "m6": m6, "m12_1": random.gauss(0, 0.1), "vol": random.gauss(0, 0.3)}
            fwd[ym]["t%d" % k] = 0.03 * m6 + random.gauss(0, 0.02)     # 6-month momentum carries on
    train = [m for m in months if m <= B.TRAIN_END and m >= B.TEST_FROM]
    v, a, grid = B.pick_rule(panel, fwd, train)
    assert v == "m6", (v, a)
    bt = B.backtest(panel, fwd, v, a, months)
    j = B.period_stats(bt, B.JUDGE_FROM, "9999")
    assert j["spread_pct"] > 0 and j["t"] > 2 and B.verdict(j) == "edge" and len(grid) == len(B.MOM_VARIANTS) * len(B.ATT_WEIGHTS)


@test
def returns_are_read_by_date_not_by_bar_count():
    ds = days(date(2026, 6, 1), 140)
    spx = [(d, 100.0, 1.0) for d in ds]
    gap = [(d, 100.0 if i < 90 else 110.0, 1.0) for i, d in enumerate(ds) if i < 95 or i >= 130]       # 35 sessions missing
    assert B.drel(gap, spx, 21) is None         # that day sits in the hole
    assert abs(B.dret(gap, 63, spx) - 0.10) < 1e-9
    stopped = [r for r in gap if r[0] < ds[95]]
    assert B.drel(stopped, spx, 21) is None and B.dret(stopped, 63, spx) is None


@test
def splits_spin_offs_and_flow_jumps_are_not_read_as_moves():
    f = [("2026-11-04", 450.41, 10.0), ("2026-11-05", 131.9, 30.0), ("2026-11-06", 136.5, 30.0)]        # SOXX, 3 for 1 on a day it fell 12%
    out, n = B.split_fix(f)
    assert n == 1 and abs(out[0][1] - 450.41 / 3) < 1e-6 and abs(out[1][1] / out[0][1] - 1 + 0.1215) < 0.001
    assert B.corporate_action([("a", 60.0, 1), ("b", 6.0, 1)]) == "b" and B.corporate_action([("a", 60.0, 1), ("b", 30.0, 1)]) is None
    s = [["2026-12-%02d" % i, 1e6, 1e6, 100.0, "etfg"] for i in range(1, 22)]
    assert B.window_flows(s, 20, 5, "2026-12-21") == (20e6, 20) and B.window_flows(s, 20, 5, "2026-12-10") == (10e6, 10)
    s[15] = ["2026-12-16", 9e7, 1e6, 100.0, "etfg"]
    assert B.window_flows(s, 20, 5, "2026-12-21") == (None, 0)


@test
def heat_weights_keep_a_third_for_inflows_and_renormalise_missing_parts():
    w = B.heat_weights(0.25)
    assert abs(sum(w.values()) - 1) < 1e-12 and abs(w["inflows"] - 1 / 3) < 1e-12
    assert B.combine({"momentum": 80, "attention": None, "inflows": 20}, w) == round((80 * w["momentum"] + 20 * w["inflows"]) / (w["momentum"] + w["inflows"]), 1)


@test
def states_and_runs():
    assert B.state_of(80, 70) == "hot, still heating" and B.state_of(30, 20) == "cold, turning" and B.state_of(None, 1) == "no reading"
    assert B.run_length([("a", 1), ("b", -2), ("c", -1)]) == -2 and B.run_length([]) == 0


@test
def catalog_is_clean():
    ids = [t["id"] for t in C.THEMES]
    assert len(ids) == len(set(ids)) and len(ids) >= 50
    assert all(t["kind"] in ("theme", "sector", "asset") for t in C.THEMES)
    assert all(t["etfs"] for t in C.THEMES)
    assert sum(1 for t in C.THEMES if t["kind"] == "theme") >= 40
    assert all(len(t["basket"]) >= 6 for t in C.THEMES if t["kind"] == "theme")


@test
def whole_run_on_made_up_bars():
    import lambda_function as L
    random.seed(3)
    ds = days(date(1993, 1, 4), 8600)
    bars = {}

    def walk(sym, start_i=0, drift=0.0003):
        p, out = 50.0, []
        for d in ds[start_i:]:
            p *= math.exp(random.gauss(drift, 0.015))
            out.append((d, p, random.randint(1000, 5000) * 1000))
        return out
    syms = {C.BENCH["index"], C.BENCH["fund"]} | {e for t in C.THEMES for e in t["etfs"]} | {n for t in C.THEMES for n in t["basket"]}
    for s in syms:
        bars[s] = walk(s, 0 if s in (C.BENCH["index"], C.BENCH["fund"]) else random.randint(0, 3000))
    store = {}
    funds = {"columns": ["t", "name", "aum", "w5", "w20", "w60", "run", "inception"],
             "rows": [[e, e + " fund", 1e9, 1e6, 5e6, 9e6, 3, "2001-01-01"] for t in C.THEMES for e in t["etfs"]]}
    store[L.FUNDS] = json.dumps(funds).encode()
    store[L.STOCKS_IN] = json.dumps({"columns": ["t", "n", "sec", "ind", "lt20", "lt5_bp", "cap"],
                                     "rows": [[n, n + " Inc", "Tech", "Chips", 1e6, 2.0, 1e10] for t in C.THEMES for n in t["basket"]]}).encode()
    for t in C.THEMES:
        e = t["etfs"][0]
        ser = [[d, random.gauss(0, 1e6), 1e7, 50.0, "issuer"] for d in ds[-200:]]
        store[L.FUND_DOC % e] = json.dumps({"holdings": {"columns": ["ticker", "name", "weight_pct"], "rows": [["ZZZQ", "x", 5.0]]},
                                            "series": ser, "aum": 1e9, "w20": None, "w60": None}).encode()

    class FakeS3:
        def get_object(self, Bucket, Key):
            if Key not in store:
                raise KeyError(Key)
            class Body:
                def __init__(s, b):
                    s.b = b
                def read(s):
                    return s.b
            return {"Body": Body(store[Key])}

        def put_object(self, Bucket, Key, Body, **kw):
            store[Key] = Body
    L.s3 = lambda: FakeS3()
    L.fetch_bars = lambda sym: (sym, bars.get(sym), "test") if sym in bars else (sym, None, "none")
    L.fetch_wiki = lambda art, a, b, c, d, **kw: (art, {"m": {B.add_months("2015-07", i): 1000 + 10 * i for i in range(130)},
                                                  "d": [[x, 30] for x in ds[-400:]]})
    res = L.run({})
    assert res["ok"], res
    doc = json.loads(store[L.DOC])
    assert doc["themes"] and doc["themes"][0]["heat"] >= doc["themes"][-1]["heat"]
    assert doc["benchmark"]["name"] == "S&P 500" and doc["record"]["rule"]["set"] == ["1996-01", "2010-12"]
    hist = json.loads(store[L.HIST])
    assert hist["spx"][0][0] == "1995-01" and hist["themes"]["semis"]["line"]
    st = json.loads(store[L.STOCKS])
    assert st["stocks"] and all("heat" in r for r in st["stocks"])
    look = json.loads(store[L.LOOKUP])
    assert look["tickers"] and look["themes"]
    json.loads(gzip.decompress(store[L.BANK]))
    assert doc["record"]["inflows"]["verdict"] == "too short to test"
    assert "fund_only" in doc["record"]["strict"] and doc["record"]["strict"]["published"]["survivor"] == "risk"


if __name__ == "__main__":
    failed = 0
    for fn in TESTS:
        try:
            fn()
            print("ok  ", fn.__name__)
        except Exception as e:  # noqa: BLE001
            failed += 1
            import traceback
            traceback.print_exc()
            print("FAIL", fn.__name__, e)
    if failed:
        print("%d of %d tests failed" % (failed, len(TESTS)))
        sys.exit(1)
    print("%d tests passed" % len(TESTS))
