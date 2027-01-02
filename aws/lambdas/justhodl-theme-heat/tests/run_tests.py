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
import th_moves as M  # noqa: E402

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
def moves_are_plain_closes_on_todays_share_count():
    ds = days(date(2025, 1, 1), 300)
    at = M.at_days(ds)
    assert at["now"] == ds[-1] and at["d"] == ds[-2] and at["y"] == ds[-253]
    rows = [(d, 100.0, 1e6) for d in ds[:-1]] + [(ds[-1], 110.0, 1e6)]
    assert M.changes(rows, at) == {"d": 10.0, "w": 10.0, "m": 10.0, "q": 10.0, "y": 10.0}
    assert M.changes(rows[-10:], at) == {"d": 10.0, "w": 10.0, "m": None, "q": None, "y": None}      # missing stays missing
    assert M.changes(rows[:-1], at) == {}                                                          # no trade today: nothing to show
    # the file keeps 200 before a 2-for-1 split and names the split: no fall is shown
    doc = {"rows": [[i, 0, 0, 0, 200.0 if i < 250 else 100.0, 1000] for i in range(300)], "later_splits": [[ds[250], 0.5]]}
    tail = M.tail_rows(doc, lambda i: ds[i])
    assert {r[1] for r in tail} == {100.0} and tail[0][2] == 200000.0
    # one misprinted day takes the close before it; a real step stays
    assert [r[1] for r in M.despike([("a", 8.8, 1), ("b", 92.0, 1), ("c", 8.7, 1)])] == [8.8, 8.8, 8.7]
    assert [r[1] for r in M.despike([("a", 30.0, 1), ("b", 8.0, 1), ("c", 8.7, 1)])] == [30.0, 8.0, 8.7]


@test
def a_crash_is_kept_and_an_unknown_share_count_is_not():
    ds = days(date(2025, 1, 1), 300)
    fall = [(d, 34.0 if i < 280 else 9.0, 1e6 * (10 if i == 280 else 1)) for i, d in enumerate(ds)]
    assert M.odd_step(fall) is None                                  # 73% down on ten times the usual trading: real
    quiet = [(d, 34.0 if i < 280 else 9.0, 1e6) for i, d in enumerate(ds)]
    assert M.odd_step(quiet) == ds[280]
    ch = {"d": 1.0, "w": 2.0, "m": 3.0, "q": 4.0, "y": 300.0}
    assert M.settle(ch, {"d": 1.1, "w": 2.0, "m": 3.0, "q": 4.0, "y": 305.0}) == (ch, [], 5, 5)
    out, blank, n, ok = M.settle(ch, {"d": 1.0, "y": -20.0})
    assert out["y"] is None and blank == ["y"] and (n, ok) == (2, 1) and out["m"] == 3.0
    assert M.settle(ch, {"y": -20.0}, ["2025-06-01"])[1] == []       # a recorded split explains it
    assert M.second_changes("BRK.B", {"now": {"BRK.B": 110.0}, "d": {"BRK-B": 100.0}}) == {"d": 10.0}


@test
def money_is_true_for_a_fund_and_an_estimate_for_a_stock():
    ds = days(date(2025, 1, 1), 300)
    # closes at the high every day: all of the dollars count as buying; at the low: as selling; a gap down that closes at its high is no buying
    up = {"rows": [[i, 0, 101.0 + i, 99.0 + i, 101.0 + i, 1000] for i in range(300)]}
    p, part = M.pressure(up, lambda i: ds[i], ds)
    assert part == [100] * 5
    assert abs(p[0] - 400.0 * 1000) < 1 and p[1] > 0 and p[4] > p[3] > p[2]
    gap = {"rows": [[i, 0, 101.0, 99.0, 100.0, 1000] for i in range(299)] + [[299, 0, 80.0, 78.0, 80.0, 1000]]}
    assert M.pressure(gap, lambda i: ds[i], ds)[0][0] < -0.79 * 80000
    split = {"rows": [[i, 0, 201.0, 199.0, 200.0, 1000] for i in range(299)] + [[299, 0, 100.5, 99.5, 100.0, 2000]], "later_splits": [[ds[299], 0.5]]}
    assert M.pressure(split, lambda i: ds[i], ds)[0][0] == 0.0
    assert M.pressure({"rows": up["rows"][-30:]}, lambda i: ds[i], ds)[0][3:] == [None, None]         # too short a life for a quarter or a year
    assert M.pressure({"rows": up["rows"][:-1]}, lambda i: ds[i], ds) == ([None] * 5, [None] * 5)
    assert M.money([1234567.8, -98765.0, 0, None, 12.4]) == [1235000, -98760, 0, None, 12]
    import lambda_function as L
    ser = [[d, 1e6, 1e7, 50.0, "issuer"] for d in ds]
    f = L.fund_money("AAA", {"AAA": {"series": ser, "aum": 5e8, "src": "issuer", "as_of": ds[-1]}}, {}, ds)
    assert f["flow"] == [1e6, 5e6, 2e7, 6e7, 2.52e8] and f["aum"] == 5e8 and f["n"] == [1, 5, 20, 60, 252]
    late = L.fund_money("AAA", {"AAA": {"series": ser[:-20], "aum": 5e8, "as_of": ds[-21]}}, {}, ds)
    assert late["flow"] == [None] * 5                                                                 # a file that stopped is not "the last week"


@test
def a_theme_is_what_its_funds_hold_and_its_basket():
    th = {"etfs": ["AAA", "BBB"], "basket": ["ZZZ", "GONE", "BRK-B"]}
    lines = {"AAA": {"rows": [["NVDA", "Nvidia", 9.0, 1, 1, "US stocks", 1, "k"], ["2330", "TSMC", 8.0, 1, 1, "Foreign stocks", 0, "k"], ["CASH", "Cash", 1.0, 1, 1, "Cash", 1, "k"]]},
             "BBB": {"rows": [["NVDA", "Nvidia", 12.0, 1, 1, "US stocks", 1, "k"]]}}
    got, abroad = M.theme_members(th, lines, {"ZZZ": {"name": "Zed"}, "BRK.B": {"name": "Berkshire"}})
    assert got == {"NVDA": ("Nvidia", 12.0), "ZZZ": ("Zed", 0), "BRK.B": ("Berkshire", 0)} and abroad == ("AAA", 1)


@test
def hot_stocks_run_both_ways():
    vals = {k: v for k, v in zip("abcde", (1.0, 2.0, 3.0, 4.0, 5.0))}
    ranks, st = B.pct_ranks(vals), M.Yardstick(vals.values())
    assert all(abs(ranks[k] - st.pct(v)) < 1e-9 for k, v in vals.items()) and st.pct(99) == 100.0 and st.pct(-9) == 0.0
    themes = [{"id": "chips", "kind": "theme", "heat": 60.0}, {"id": "gold", "kind": "theme", "heat": 90.0}, {"id": "tech", "kind": "sector", "heat": 50.0}]
    base = {"parts": {}, "chg": 1.0, "cap": 1e9, "dollars": 1e7, "held": False, "name": "x", "ch": {}}
    stocks = {"C%d" % i: {**base, "heat": 90.0 + i} for i in range(6)}
    stocks.update({"G%d" % i: {**base, "heat": 40.0 + i} for i in range(6)})
    stocks.update({"LONE": {**base, "heat": 99.0}, "DEAL": {**base, "heat": 99.5, "held": True}, "TINY": {**base, "heat": 99.9, "cap": 1e7}, "NONE": {**base, "heat": None}})
    belongs = {t: (["chips", "tech"] if t[0] == "C" else ["gold"]) for t in stocks if t[0] in "CG"}
    hot = M.hot_tables(stocks, belongs, themes, {})
    assert hot["list"][:2] == ["LONE", "C5"] and not {"DEAL", "TINY", "NONE"} & set(hot["list"])
    assert hot["themes_of"]["LONE"] == [] and hot["themes_of"]["C5"] == ["chips"]
    assert hot["by_theme"]["gold"][0] == "G5" and "tech" not in hot["by_theme"]
    assert [x["id"] for x in hot["through"]] == ["chips", "gold"] and hot["through"][0]["share"] == 100.0 and hot["through"][0]["ahead"] == 1
    book, since = M.runs({"2026-01-01": ["A", "B"], "2026-01-02": ["B"]}, "2026-01-05", ["A", "B"])
    assert since == {"A": "2026-01-05", "B": "2026-01-01"} and len(book) == 3


@test
def the_stock_test_looks_only_back():
    ms = [B.add_months("2000-01", i) for i in range(40)]
    spx = {m: 100.0 for m in ms}
    prices = {"T%02d" % n: {m: [m, 100.0 * (1 + n / 1000.0) ** i, 1e6] for i, m in enumerate(ms)} for n in range(40)}
    values = {t: {m: [m, 1000.0] for m in ms} for t in prices}
    rows = M.stock_months(prices, values, spx, 6, 0.25, first="2001-01", field_n=40, top_n=5)
    assert rows[0][0] == "2001-01" and len(rows) == 27
    assert set(rows[0][1]) == {"T%02d" % n for n in range(35, 40)} and abs(rows[0][2] - 0.037) < 1e-9 and rows[0][3] < rows[0][2]
    gone = {m: v for m, v in prices["T39"].items() if m <= "2001-05"}      # leaves the market: its last month is flat, and it is not picked again
    rows = M.stock_months({**prices, "T39": gone}, values, spx, 6, 0.25, first="2001-01", field_n=40, top_n=5)
    assert "T39" in rows[4][1] and "T39" not in rows[5][1]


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

    from datetime import datetime, timezone
    def ms(d):
        return int(datetime.fromisoformat(d + "T20:00:00").replace(tzinfo=timezone.utc).timestamp() * 1000)
    names = [s for s in syms if s != C.BENCH["index"] and "-" not in s] + ["LONE"]
    bars["LONE"] = walk("LONE", 7000, 0.01)
    for s in names:
        store[L.EOD_ROOT + s + ".json.gz"] = gzip.compress(json.dumps({"rows": [[ms(d), c, c, c, c, v, c, 1] for d, c, v in bars[s][-600:]]}).encode())
    store[L.DIRECTORY] = json.dumps({"cols": ["t", "name", "kind", "mcap", "adv", "why"],
                                     "rows": [[n, n + " Inc", "stock", 1e10, 1e8, None] for t in C.THEMES for n in t["basket"]] + [["LONE", "Lone Inc", "stock", 2e9, 1e8, None]]}).encode()
    store[L.STOCK_DOC % "NVDA"] = json.dumps({"flows_usd": [1e6, 2e6, 3e6, 4e6, 5e6, 0]}).encode()
    store[L.RETAIL] = json.dumps({"as_of": "x", "row_cols": ["t", "state"], "state_label": {"CHASING": "Chasing"}, "tiles": [["NVDA", "CHASING"]]}).encode()
    at = M.at_days([r[0] for r in bars[C.BENCH["index"]]])
    for k, d in at.items():
        store[L.SECOND % ("sep", d[:4], d)] = gzip.compress(json.dumps({n: [1, 1, 1, dict((r[0], r[1]) for r in bars[n])[d], 1] for n in names}).encode())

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
    assert res["moves"].get("measured") and res["moves"]["agreed"] == res["moves"]["compared"] > 1000, res["moves"]
    mv, hot = json.loads(store[L.MOVES]), json.loads(store[L.HOTS])
    semis = mv["themes"]["semis"]
    assert semis["funds"] and "NVDA" in semis["stocks"] and len(mv["rows"]["NVDA"]) == len(mv["columns"]) and mv["bench"]["name"] == "S&P 500"
    assert mv["rows"]["NVDA"][9] == [1000000, 2000000, 3000000, 4000000, None] and mv["rows"]["NVDA"][11] == "Chasing" and all(isinstance(x, int) for x in mv["rows"]["NVDA"][10])
    f0 = semis["funds"][0]
    assert mv["rows"][f0][9][1] and mv["rows"][f0][10] is None and mv["rows"][f0][6] == 1e9 and mv["flow_days"][f0][1][1] == 5
    b = bars["NVDA"]
    assert abs(mv["rows"]["NVDA"][1] - round((b[-1][1] / b[-2][1] - 1) * 100, 2)) < 1e-9 and abs(mv["rows"]["NVDA"][5] - round((b[-1][1] / b[-253][1] - 1) * 100, 2)) < 1e-9
    assert "LONE" in hot["list"][:3] and hot["rows"]["LONE"][15] == [] and "LONE" not in mv["rows"], hot["list"][:5]
    kept = {r["t"]: r["heat"] for r in st["stocks"]}
    assert all(hot["rows"][t][1] == kept[t] for t in hot["rows"] if t in kept)            # one heat per stock, the one the page already shows
    assert all(hot["rows"][a][1] >= hot["rows"][b][1] for a, b in zip(hot["list"], hot["list"][1:]))
    again = L.run({"only": "moves"})
    assert again["measured"] == res["moves"]["measured"] and json.loads(store[L.HOTS])["list"] == hot["list"]
    del store[L.DIRECTORY]
    assert "error" in L.run({})["moves"]                                                   # the page's own files never wait for these two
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
