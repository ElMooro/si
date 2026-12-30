"""Tests of dv_build (pure rules of justhodl-dividend-book). Run: python3 run_tests.py"""
import os
import sys
from datetime import date, timedelta

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "source"))
import dv_build as B  # noqa: E402

N = [0]


def t(fn):
    fn()
    N[0] += 1


def quarterly(start_year=2010, n=67, a0=0.50, raise_month=5, pct=6.0, special=None):
    rows, a = [], a0
    for i in range(n):
        y, m = start_year + i // 4, (2, 5, 8, 11)[i % 4]
        d = date(y, m, 10)
        if m == raise_month and i:
            a *= 1 + pct / 100
        rows.append({"date": d.isoformat(), "adjDividend": round(a, 4), "paymentDate": (d + timedelta(days=14)).isoformat()})
        if special and i == special:
            rows.append({"date": (d + timedelta(days=20)).isoformat(), "adjDividend": round(a * 4, 4)})
    return rows


TODAY = date(2026, 12, 30)


def test_payments_keep_one_row_per_ex_date_and_drop_zeros():
    p = B.payments([{"date": "2025-01-02", "dividend": 0.5}, {"date": "2025-01-02", "adjDividend": 0.5}, {"date": "2025-04-02", "adjDividend": 0}])
    assert len(p) == 1 and p[0][1] == 0.5


def test_specials_are_set_apart():
    reg, spec = B.regular(B.payments(quarterly(special=30)))
    assert len(spec) == 1 and len(reg) == 67


def test_rhythm_and_usual_raise():
    reg, _ = B.regular(B.payments(quarterly()))
    assert B.gap_days(reg) in (91, 92) and B.per_year_count(92) == 4
    pct, month = B.usual_raise(reg, TODAY)
    assert abs(pct - 6.0) < 0.05 and month == 5


def test_forecast_repeats_the_rhythm_and_raises_in_the_usual_month():
    reg, _ = B.regular(B.payments(quarterly()))
    fc = B.forecast(reg, TODAY)
    assert len(fc) == 4 and all(f["ex"] > TODAY.isoformat() for f in fc)
    ups = [f for f in fc if f["raise"]]
    assert len(ups) == 1 and date.fromisoformat(ups[0]["ex"]).month == 5
    assert B.forecast(reg, date(2030, 1, 1)) == []      # long silence: treated as suspended


def test_growth_streak_and_cuts():
    by = {2015: 1.0, 2016: 1.1, 2017: 0.8, 2018: 0.85, 2019: 0.9, 2020: 0.95, 2021: 1.0, 2022: 1.05}
    assert B.cagr(by, 5, 2022) == round(100 * ((1.05 / 0.8) ** 0.2 - 1), 2) and B.streak(by, 2022) == 5 and B.cuts_since(by) == [2017]


def test_ddm_and_reverse_model_agree():
    v = B.ddm(2.0, 0.09, 0.06)
    assert v and v > 2.0 / (0.09 - 0.04)
    g = B.implied_growth(v, 2.0, 0.09)
    assert abs(g - 6.0) < 0.01
    assert B.ddm(2.0, 0.04, 0.05) is None


def test_company_document():
    c = B.company("KO", quarterly(), {"price": 70.0, "beta": 0.6, "name": "Coca-Cola", "sector": "Consumer"}, 4.5, 4.3, TODAY)
    assert c["freq"] == 4 and c["fwd"] and c["fwd_yield"] and c["r"] == round(4.5 + 0.6 * 4.3, 2) and c["ddm"] and c["implied_g"] is not None
    assert c["years"][-1][0] == 2025 and c["streak"] >= 10
    ahead = quarterly() + [{"date": "2027-01-08", "adjDividend": 0.9}]
    c2 = B.company("KO", ahead, {"price": 70.0, "beta": 0.6}, 4.5, 4.3, TODAY)
    assert c2["ttm"] == c["ttm"] and c2["last"]["ex"] == "2027-01-08"      # a declared payment still ahead is not counted as paid


def test_breadth_and_calendar():
    cs = [{"years": [[2024, 1.0, None], [2025, 1.1, 10.0]]}, {"years": [[2025, 1.0, -20.0]]}, {"years": [[2025, 2.0, 0.0]]}]
    b = B.breadth(cs)
    assert b == [{"y": 2025, "n": 3, "raised": 1, "held": 1, "cut": 1, "raised_pct": 33.3, "cut_pct": 33.3, "median_ch": 0.0}]
    cal = B.calendar([{"symbol": "BRK.B", "date": "2027-01-05", "adjDividend": 1}, {"symbol": "KO", "date": "2027-01-10", "dividend": 0.51, "paymentDate": "2027-02-01"},
                      {"symbol": "ZZZ", "date": "2027-01-03"}, {"symbol": "KO", "date": "2026-12-01"}], {"KO", "BRK-B"}, TODAY)
    assert [c["t"] for c in cal] == ["BRK-B", "KO"] and cal[1]["pay"] == "2027-02-01"


for name, fn in list(globals().items()):
    if name.startswith("test_"):
        t(fn)
print("%d tests passed" % N[0])
