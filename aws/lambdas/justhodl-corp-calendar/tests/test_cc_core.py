from datetime import date

import cc_core as C


def test_windows_cover_range():
    w = C.windows(date(2026, 12, 1), date(2026, 12, 20))
    assert w[0] == (date(2026, 12, 1), date(2026, 12, 7)) and w[-1][1] == date(2026, 12, 20) and len(w) == 3


def test_leader_order():
    rows = [{"t": "A", "sp": 0, "mcap": 9e12}, {"t": "B", "sp": 1, "mcap": 1e9}, {"t": "C", "sp": 1, "mcap": 5e11}]
    assert [r["t"] for r in sorted(rows, key=C.leader_key)] == ["C", "B", "A"]


def test_dividend_yield_annualised():
    r = C.dividend_row({"symbol": "X", "date": "2026-12-15", "dividend": 0.5, "frequency": "Quarterly"}, {"c": 100.0, "sp": 1})
    assert r["yield"] == 2.0 and r["sp"] is True


def test_split_reverse_and_days():
    s = C.split_row({"symbol": "Y", "date": "2026-12-20", "numerator": 1, "denominator": 10}, {})
    assert s["reverse"] and s["ratio"] == "1-for-10"
    d = C.by_day([{"date": "2026-12-02"}, {"date": "2026-12-01"}, {"date": "2026-12-02"}], "date")
    assert [x["n"] for x in d] == [1, 2]
