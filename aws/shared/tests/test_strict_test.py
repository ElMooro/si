"""strict_test 1.0.0: costs from turnover, the unseen-years t bar, the luck bar and survivor labels."""
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
import strict_test as S  # noqa: E402


def months(a, b):
    y, m = int(a[:4]), int(a[5:7])
    out = []
    while "%04d-%02d" % (y, m) <= b:
        out.append("%04d-%02d" % (y, m))
        m += 1
        if m == 13:
            y, m = y + 1, 1
    return out


def test_cost_table_by_era():
    assert S.cost_per_side("stocks", "1999-05") == 0.0025
    assert S.cost_per_side("stocks", "2005-05") == 0.0010
    assert S.cost_per_side("stocks", "2020-05") == 0.0005
    assert S.cost_per_side("crypto", "2017-12") == 0.0050
    assert S.cost_per_side("unknown", "2020-01") == 0.0005


def test_turnover_counts_only_new_names():
    assert S.turnover(None, ["A", "B"]) == 1.0
    assert S.turnover(["A", "B"], ["A", "B"]) == 0.0
    assert S.turnover(["A", "B"], ["A", "C"]) == 0.5
    assert S.turnover(["A"], []) == 0.0


def test_costs_come_out_of_each_month_and_a_gap_restarts_the_list():
    rows = [("2012-01", ["A", "B"], 0.02, 0.01), ("2012-02", ["A", "C"], 0.02, 0.01),
            ("2012-03", [], None, 0.01), ("2012-04", ["A", "C"], 0.02, 0.01)]
    net = S.net_months(rows, "stocks")
    assert [n[0] for n in net] == ["2012-01", "2012-02", "2012-04"]
    assert abs(net[0][4] - 0.001) < 1e-12        # whole list bought: 2 x 0.05%
    assert abs(net[1][4] - 0.0005) < 1e-12       # half replaced
    assert abs(net[2][4] - 0.001) < 1e-12        # after a gap the list is bought again
    assert abs(net[1][1] - (0.02 - 0.0005)) < 1e-12


def test_a_steady_lead_passes_only_when_survivor_free():
    ms = months("1996-01", "2025-12")
    rows = [(m, ["A", "B", "C"], 0.008 + 0.004 + (0.006 if i % 3 == 0 else -0.003), 0.008 + (0.02 if i % 2 else -0.02))
            for i, m in enumerate(ms)]
    rec = S.strict_record(rows, "funds", "free", "1996-01")
    assert rec["verdict"] == "pass" and rec["late"]["t"] >= 2 and rec["whole"]["t"] >= 3
    assert S.strict_record(rows, "funds", "risk", "1996-01")["verdict"] == "after_costs"
    assert "names and prices as they were" in rec["words"]


def test_turnover_can_eat_a_small_lead():
    ms = months("2000-01", "2025-12")
    rows = []
    for i, m in enumerate(ms):
        noise = 0.01 if i % 3 == 0 else -0.005
        rows.append((m, ["X%d" % i, "Y%d" % i], 0.0102 + noise, 0.01 + noise))   # a fresh list every month
    rec = S.strict_record(rows, "stocks", "partly", "2000-01")
    assert rec["gross_late_ann"] > rec["late"]["base_ann"]
    assert rec["verdict"] == "fails"
    assert rec["late"]["turnover_m"] == 1.0


def test_cuts_risk_after_costs():
    rec = {"late": {"net_worst": -0.18, "base_worst": -0.27, "net_ann": 0.12, "base_ann": 0.125}}
    assert S.cuts_risk(rec) is True
    rec["late"]["net_ann"] = 0.10
    assert S.cuts_risk(rec) is False
    rec = {"late": {"net_worst": -0.26, "base_worst": -0.27, "net_ann": 0.13, "base_ann": 0.125}}
    assert S.cuts_risk(rec) is False
    assert S.cuts_risk({"late": None}) is None


def test_luck_count():
    assert abs(S.luck_count(100) - 2.275) < 0.01
    assert S.luck_count(0) == 0
