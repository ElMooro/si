"""Tests of dd_build (pure rules of justhodl-debt-due). Run: python3 run_tests.py"""
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "source"))
sys.path.insert(0, os.path.join(HERE, "..", "..", "..", "shared"))
import dd_build as B  # noqa: E402
import strict_test as S  # noqa: E402

N = [0]
ENDS = ["2024-03-31", "2024-06-30", "2024-09-30", "2024-12-31", "2025-03-31"]


def company(due, cash, ocf, sti=0, filed_lag=40, restated=None):
    qs = [{"end": e, "filed": e} for e in ENDS]

    def cells(vals):
        out = []
        for e, v in zip(ENDS, vals):
            y, m, d = e.split("-")
            f = "%s-%02d-%s" % (y, int(m) + 1 if int(m) < 12 else 1, "10") if int(m) < 12 else "%d-02-10" % (int(y) + 1)
            out.append([v, f])
        return out
    items = {"debt_current": {"q": cells([due] * 5)}, "cash": {"q": cells([cash] * 5)}, "short_term_investments": {"q": cells([sti] * 5)},
             "operating_cash_flow": {"q": cells([ocf] * 5)}, "interest_expense": {"q": cells([10] * 5)}, "operating_income": {"q": cells([50] * 5)},
             "total_debt": {"q": cells([due * 3] * 5)}}
    if restated is not None:
        items["cash"]["q"][-1] = items["cash"]["q"][-1] + [restated, "2025-06-01"]
    return {"quarters": qs, "items": items}


def t(fn):
    fn()
    N[0] += 1


def test_cover_and_squeeze():
    r = B.reading(company(due=1000, cash=200, ocf=100), "2025-06-01")
    assert r["have"] == 200 + 400 and abs(r["cover"] - 0.6) < 1e-9 and r["squeeze"] and r["tight"], r
    r = B.reading(company(due=100, cash=200, ocf=100), "2025-06-01")
    assert not r["squeeze"] and not r["tight"] and r["cover"] == 6.0
    r = B.reading(company(due=0, cash=200, ocf=100), "2025-06-01")
    assert r["cover"] is None and not r["squeeze"]
    r = B.reading(company(due=1000, cash=200, ocf=-500), "2025-06-01")
    assert r["have"] == 200 and r["squeeze"], "negative operating cash adds nothing"
    assert abs(B.reading(company(due=100, cash=10, ocf=5), "2025-06-01")["interest_cover"] - 5.0) < 1e-9


def test_only_what_was_filed_by_the_day():
    c = company(due=1000, cash=200, ocf=100)
    r = B.reading(c, "2024-11-01")      # Q3 filed Oct 10, Q4 not yet
    assert r["as_of_quarter"] == "2024-09-30", r
    assert B.reading(c, "2024-04-30") is None or B.reading(c, "2024-04-30")["ocf4"] is None


def test_first_filed_vs_now():
    c = company(due=1000, cash=200, ocf=100, restated=5000)
    assert B.reading(c, "2025-07-01", first=True)["cash"] == 200
    assert B.reading(c, "2025-07-01", first=False)["cash"] == 5000


def test_stale_balance_sheet_is_not_read():
    assert B.reading(company(due=10, cash=1, ocf=1), "2026-06-01") is None


def test_financials_left_out():
    assert B.is_financial("Financial Services") and B.is_financial("Financials") and not B.is_financial("Technology") and not B.is_financial(None)


def test_month_rows_drop_the_squeezed():
    members = {"2024-12-31": set("T%03d" % i for i in range(120))}
    def rd(tk, d):
        return {"squeeze": tk < "T010"}
    def rn(tk, d):
        return -0.10 if tk < "T010" else 0.02
    rows, stats = B.month_rows(["2024-12-31"], lambda d: members[d], rd, rn)
    m, picks, kr, allr = rows[0]
    assert len(picks) == 110 and abs(kr - 0.02) < 1e-12 and abs(allr - (10 * -0.1 + 110 * 0.02) / 120) < 1e-12
    assert stats[0][2] == 10 and abs(stats[0][3] + 0.10) < 1e-12
    sq = B.squeeze_rows(stats)
    assert sq[0][2] == -0.10


def test_too_few_members_skip_the_month():
    rows, stats = B.month_rows(["2024-12-31"], lambda d: {"A", "B"}, lambda a, b: {"squeeze": False}, lambda a, b: 0.01)
    assert rows == [] and stats == []


def test_aggregate_and_sort():
    a = B.aggregate([{"due": 100, "have": 50, "squeeze": True, "tight": True}, {"due": 100, "have": 450, "squeeze": False, "tight": False}, None])
    assert a["cover"] == 2.5 and a["n"] == 2 and a["squeeze"] == 1
    rows = [{"t": "A", "cover": 3, "squeeze": False, "tight": False}, {"t": "B", "cover": 0.5, "squeeze": True, "tight": True},
            {"t": "C", "cover": 1.2, "squeeze": False, "tight": True}, {"t": "D", "cover": None, "squeeze": False, "tight": False},
            {"t": "E", "cover": 0.2, "squeeze": True, "tight": True}]
    assert [r["t"] for r in B.sort_board(rows)] == ["E", "B", "C", "A", "D"]


def test_record_runs_on_rows():
    rows = []
    for y in range(2010, 2027):
        for m in range(1, 13):
            rows.append(("%04d-%02d" % (y, m), ["A%d" % i for i in range(100)], 0.011 + (0.004 if m % 2 else -0.002), 0.010))
    rec = S.strict_record(rows, kind="stocks", survivor="partly", set_from="2010-01")
    assert rec["late"]["months"] > 100 and rec["verdict"] in ("after_costs", "weak", "fails", "pass")


def test_rule_fixed():
    assert B.RULE == {"squeeze": 1.0, "tight": 1.5, "fitted": False, "max_age_days": 200}


def test_a_figure_counts_from_its_own_filing_day():
    c = {"quarters": [{"end": "2017-03-31", "filed": "2017-05-01"}], "items": {"cash": {"q": [[50, "2018-11-05"]]}, "debt_current": {"q": [[100, "2017-05-01"]]}}}
    rows = B.quarter_rows(c, "2017-06-30")
    assert rows and rows[-1].get("cash") is None and rows[-1].get("debt_current") == 100
    assert B.quarter_rows(c, "2018-12-01")[-1].get("cash") == 50


def test_credit_wide_has_no_look_ahead_and_switches_rows():
    pts = []
    for i in range(24):
        y, m = 2020 + i // 12, i % 12 + 1
        pts.append(("%04d-%02d-15" % (y, m), 9.0))
        pts.append(("%04d-%02d-28" % (y, m), 2.0 + (1.0 if i == 18 else 0.0)))
    w = B.credit_wide(pts)
    assert "2020-12" not in w and w["2021-01"] is False and w["2021-07"] is True and w["2021-08"] is False
    rows = [("2021-07", ["A"], 0.02, 0.01), ("2021-08", ["A"], 0.03, 0.01), ("2019-01", ["A"], 0.5, 0.0)]
    cr = B.credit_rows(rows, w)
    assert cr == [("2021-07", ["A"], 0.02, 0.01), ("2021-08", ["all"], 0.01, 0.01)]
    stats = [("2021-07", 300, 6, -0.05, 0.01, 0.02), ("2021-08", 300, 6, -0.05, 0.01, 0.02)]
    assert [x[0] for x in B.squeeze_credit_rows(stats, w)] == ["2021-07"]


for name, fn in list(globals().items()):
    if name.startswith("test_") and callable(fn):
        t(fn)
print("%d tests passed" % N[0])
