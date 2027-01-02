"""The paper book holds each call on the side the call is on."""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[3] / "shared"))
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "source"))
import pp_ledger as pp


def pos(t, d, w=10.0, m=100.0):
    return {"ticker": t, "direction": d, "weight_pct": w, "mark": m}


def test_a_call_to_lag_is_a_short_and_no_call_is_no_position():
    assert [pp.side(x) for x in ("UP", "OUTPERFORM", "DOWN", "UNDERPERFORM", "NEUTRAL", None)] == [1, 1, -1, -1, 0, 0]
    now = {"A": 110.0, "B": 90.0, "C": 200.0}
    r, gap = pp.day_return([pos("A", "UNDERPERFORM"), pos("B", "UP"), pos("C", "NEUTRAL"), pos("D", "UP")], lambda p: p["mark"], lambda p: now.get(p["ticker"]))
    assert round(r, 6) == round(-0.01 - 0.01, 6) and round(gap, 4) == 0.3333


def test_the_record_is_worked_out_again_and_keeps_the_old_figure():
    rows = [{"date": "2026-12-01", "nav": 100, "positions": [pos("A", "UNDERPERFORM", 100)]},
            {"date": "2026-12-02", "nav": 110, "positions": [pos("A", "UNDERPERFORM", 100, 110.0), ]},
            {"date": "2026-12-05", "nav": 121, "positions": []}]
    out = pp.replay(rows, {"A": [("2026-12-01", 50.0), ("2026-12-02", 55.0), ("2026-12-04", 44.0)]})
    assert [r["nav"] for r in out] == [100.0, 90.0, 108.0] and [r["nav_before_1_3"] for r in out] == [100, 110, 121]
    again = pp.replay(out, {})      # without prices only the marks the book wrote are used
    assert again[1]["nav"] == 90.0 and again[2]["nav"] == 90.0 and again[2]["no_price_share"] == 1.0
    assert again[2]["nav_before_1_3"] == 121


def test_close_on_a_day_without_trading_is_the_last_one():
    s = [("2026-12-04", 1.0), ("2026-12-07", 2.0)]
    assert pp.close_at(s, "2026-12-06") == 1.0 and pp.close_at(s, "2026-12-07") == 2.0 and pp.close_at(s, "2026-12-01") is None


if __name__ == "__main__":
    tests = [v for k, v in sorted(globals().items()) if k.startswith("test_")]
    for t in tests: t()
    print("%d tests passed" % len(tests))
