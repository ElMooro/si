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


def test_special_dividend_flagged_against_trailing_yield():
    pcar = C.dividend_row({"symbol": "PCAR", "date": "2026-12-18", "dividend": 1.8, "frequency": "Quarterly"}, {"c": 36.0}, ttm_pct=4.0)
    assert pcar["special"] is True and pcar["yield"] is None and pcar["pay_pct"] == 5.0
    reit = C.dividend_row({"symbol": "NLY", "date": "2026-12-31", "dividend": 0.75, "frequency": "Quarterly"}, {"c": 17.66}, ttm_pct=15.8)
    assert reit["special"] is False and 16 < reit["yield"] < 18
    unknown = C.dividend_row({"symbol": "Z", "date": "2026-12-31", "dividend": 2.0, "frequency": "Quarterly"}, {"c": 20.0})
    assert unknown["special"] is False and unknown["yield"] == 40.0


def test_split_listed_twice_keeps_later_date():
    rows = [{"t": "BGL", "ratio": "1-for-20", "date": "2026-12-14"}, {"t": "BGL", "ratio": "1-for-20", "date": "2026-12-15"},
            {"t": "AB", "ratio": "2-for-1", "date": "2026-12-20"}]
    out = C.dedupe_splits(rows)
    assert len(out) == 2 and next(r for r in out if r["t"] == "BGL")["date"] == "2026-12-15"
