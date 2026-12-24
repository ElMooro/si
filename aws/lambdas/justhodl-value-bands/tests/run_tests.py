"""Tests of vb_build (pure rules of justhodl-value-bands). Run: python3 run_tests.py"""
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "source"))
sys.path.insert(0, os.path.join(HERE, "..", "..", "..", "shared"))
import vb_build as B  # noqa: E402
import strict_test as S  # noqa: E402

N = [0]


def t(fn):
    fn()
    N[0] += 1


def company(n_q=20, ni=10.0, rev=100.0, ocf=20.0, capex=5.0, restate=None):
    qs, items = [], {k: {"q": []} for k in B.ITEMS}
    y, m = 2015, 3
    for i in range(n_q):
        end = "%04d-%02d-%02d" % (y, m, 30 if m in (6, 9) else 31)
        filed = "%04d-%02d-10" % (y + (m == 12), m % 12 + 1)
        qs.append({"end": end})
        for k, v in (("revenue", rev), ("net_income", ni), ("operating_cash_flow", ocf), ("capex", capex)):
            items[k]["q"].append([v, filed])
        m += 3
        if m > 12:
            y, m = y + 1, m - 12
    if restate:
        items["net_income"]["q"][-1] = items["net_income"]["q"][-1] + [restate, "2020-12-01"]
    return {"quarters": qs, "items": items}


def test_ttm_only_what_was_filed():
    fl = B.quarter_flows(company())
    assert B.ttm_at(fl, "2016-01-05", "revenue") is None or B.ttm_at(fl, "2016-01-05", "revenue") == 400
    assert B.ttm_at(fl, "2016-01-11", "revenue") == 400       # Q4 2015 filed Jan 10
    assert B.ttm_at(fl, "2015-10-01", "revenue") is None      # only three quarters filed
    assert B.ttm_at(fl, "2025-01-01", "revenue") is None      # newest quarter too old


def test_each_figure_counts_from_its_own_filing_day():
    c = {"quarters": [{"end": "2017-%02d-28" % m, "filed": "2017-%02d-05" % (m + 1)} for m in (3, 6, 9)] + [{"end": "2017-12-28", "filed": "2018-01-30"}],
         "items": {"revenue": {"q": [[100, "2017-04-05"], [100, "2017-07-05"], [100, "2018-03-01"], [100, "2018-01-30"]]},
                   "net_income": {"q": [[10, "2017-04-05"], [10, "2017-07-05"], [10, "2017-10-05"], [10, "2018-01-30"]]}}}
    fl = B.quarter_flows(c)
    assert B.ttm_at(fl, "2018-02-15", "net_income") == 40     # every net income quarter was out by then
    assert B.ttm_at(fl, "2018-02-15", "revenue") is None       # one revenue quarter was first filed only in Mar 2018 (the bank's own date)
    assert B.ttm_at(fl, "2018-03-15", "revenue") == 400


def test_multiples():
    fl = B.quarter_flows(company())
    x = B.multiples(800.0, fl, "2017-06-30")
    assert x == {"pe": 20.0, "ps": 2.0, "pfcf": 800 / 60}
    neg = B.quarter_flows(company(ni=-1, ocf=1, capex=5))
    x = B.multiples(800.0, neg, "2017-06-30")
    assert "pe" not in x and "pfcf" not in x and x["ps"] == 2.0
    assert B.multiples(0, fl, "2017-06-30") == {}


def test_first_filed_vs_now():
    c = company(restate=99.0)
    assert B.quarter_flows(c, first=True)[-1][2]["net_income"] == 10.0
    assert B.quarter_flows(c, first=False)[-1][2]["net_income"] == 99.0


def test_percentile_and_standing():
    assert B.percentile(list(range(100)), 10) == 0.1 and B.percentile([1, 2], 1) is None
    ser = {"20%02d-%02d-28" % (10 + i // 12, i % 12 + 1): {"pe": 10 + i, "ps": 1.0 + i / 100} for i in range(60)}
    last = max(ser)
    st = B.standing(ser, last)
    assert st["pe"] == 1.0 and st["ps"] == 1.0 and st["avg"] == 1.0
    ser[last] = {"pe": 5, "ps": 0.5}
    st = B.standing(ser, last)
    assert st["avg"] == 0.0
    b = B.bands(ser, last, "pe")
    assert b["n"] == 60 and b["low"] == 5 and b["p20"] <= b["p50"] <= b["p80"]


def test_month_rows_and_dear():
    members = set("T%03d" % i for i in range(120))
    st = lambda tk, d: {"avg": 0.1 if tk < "T010" else (0.9 if tk >= "T110" else 0.5)}
    rn = lambda tk, d: 0.03 if tk < "T010" else (-0.02 if tk >= "T110" else 0.01)
    rows, stats = B.month_rows(["2015-01-31", "2015-02-28"], lambda d: members, st, rn)
    assert len(rows) == 2 and len(rows[0][1]) == 10 and abs(rows[0][2] - 0.03) < 1e-12
    assert stats[0][3] == 10 and abs(stats[0][4] + 0.02) < 1e-12
    assert B.dear_rows(stats)[0][2] == -0.02


def test_aggregate():
    fl = B.quarter_flows(company())
    a = B.aggregate([(800.0, fl), (400.0, fl), (None, fl)], "2017-06-30")
    assert a["n"] == 2 and a["pe"] == 1200 / 80 and a["ps"] == 1200 / 800


def test_record_shape():
    rows = [("%04d-%02d" % (y, m), ["A", "B", "C", "D", "E"], 0.012 + (0.004 if m % 2 else -0.003), 0.010) for y in range(2010, 2026) for m in range(1, 13)]
    rec = S.strict_record(rows, kind="stocks", survivor="partly", set_from="2010-01")
    assert rec["late"] is not None and rec["verdict"] in ("pass", "after_costs", "weak", "fails")


def test_rule_fixed():
    assert B.RULE == {"cheap": 0.2, "dear": 0.8, "window_months": 120, "min_months": 36, "fitted": False}
    assert B.MULTS == ("pe", "ps", "pfcf") and B.is_financial("Financial Services") and not B.is_financial("Technology")


for name, fn in list(globals().items()):
    if name.startswith("test_") and callable(fn):
        t(fn)
print("%d tests passed" % N[0])
