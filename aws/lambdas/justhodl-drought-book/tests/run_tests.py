"""Pure tests of dr_build (no network)."""
import os
import sys
from datetime import date, timedelta

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "source"))
import dr_build as B  # noqa: E402


def weeks(start, n, fn):
    d = date.fromisoformat(start)
    return {(d + timedelta(days=7 * i)).isoformat(): fn(i) for i in range(n)}


def test_rows():
    w = B.rows_to_weeks([{"mapDate": "2026-12-22T00:00:00", "none": 47.5, "d0": 52.5, "d1": 32.44, "d2": 14.17, "d3": 6.39, "d4": 1.61},
                         {"mapDate": "bad"}, {"mapDate": "2026-12-15T00:00:00", "d0": "x"}])
    assert w == {"2026-12-22": [52.5, 32.44, 14.17, 6.39, 1.61]}, w
    assert B.dsci(w["2026-12-22"]) == 107.1


def test_state_row_and_streak():
    w = weeks("2025-01-07", 60, lambda i: [10 + i * 0.5, i * 0.5, 0, 0, 0])
    r = B.state_row("IA", w)
    assert r["n"] == "Iowa" and r["d1"] == 29.5 and r["c4"] == 2.0 and r["c52"] == 26.0, r
    assert r["streak"] == 58 and r["pct"] == 98.0, r


def test_belt_needs_every_state():
    a = weeks("2026-01-06", 3, lambda i: [0, 10.0, 0, 0, 0])
    b = weeks("2026-01-13", 3, lambda i: [0, 30.0, 0, 0, 0])
    s = B.belt_series({"IA": a, "IL": b}, ["IA", "IL"])
    assert list(s) == ["2026-01-13", "2026-01-20"] and s["2026-01-13"] == 20.0, s


def test_crop_test_split_and_verdict():
    belt, price = {}, {}
    for y in range(2000, 2027):
        for m in range(1, 13):
            k = "%04d-%02d" % (y, m)
            dry = y % 4 == 0 and m in (6, 7)
            belt[k] = 40.0 if dry else 5.0
            price[k] = 100.0
    for y in range(2000, 2027, 4):          # after each dry summer the price is 20% higher three months on
        for m in (9, 10):
            price["%04d-%02d" % (y, m)] = 120.0
    t = B.crop_test(belt, price)
    assert t["early"]["n"] >= 3 and t["late"]["n"] >= 3, t
    assert t["early"]["avg3m"] == 20.0 and t["verdict"] == "held up in both periods", t
    flat = B.crop_test(belt, {k: 100.0 for k in price})
    assert flat["verdict"] == "no edge", flat


def test_add_months_and_month_end():
    assert B.add_months("2026-11", 3) == "2027-02" and B.add_months("2026-02", -3) == "2025-11"
    assert B.month_end({"2026-01-06": 1, "2026-01-27": 3, "2026-02-03": 4}) == {"2026-01": 3, "2026-02": 4}


def test_build_orders_and_reads():
    nat = weeks("2000-01-04", 1400, lambda i: [50, 20 + (i % 52) * 0.3, 10, 4, 1])
    st = {a: weeks("2000-01-04", 1400, lambda i, k=k: [k, k / 2, 0, 0, 0]) for k, (_, a, _) in enumerate(B.STATES)}
    doc = B.build(nat, st, {}, {"PMAIZMTUSDM": {"2026-01": 200.0}}, date(2026, 12, 30))
    assert doc["national"]["n"] == "Lower 48 states" and doc["states"][0]["s"] == "WY", doc["states"][0]
    assert [b["b"] for b in doc["belts"]] == ["corn", "soybeans", "wheat", "cattle"]
    assert doc["years"][0]["y"] == 2000 and doc["years"][1]["chg"] is not None
    assert "lower 48" in doc["read"] and "Driest farm belt" in doc["read"], doc["read"]
    assert len(doc["series"]["d1"]["w"]) == 1400


if __name__ == "__main__":
    n = 0
    for k, f in sorted(globals().items()):
        if k.startswith("test_"):
            f()
            n += 1
    print("ok %d tests" % n)
