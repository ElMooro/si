"""Pure tests of tf_build (no network)."""
import os
import sys
from datetime import date, timedelta

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "source"))
import tf_build as B  # noqa: E402


def months(start, n):
    out, m = [], start
    for _ in range(n):
        out.append(m)
        m = B.madd(m, 1)
    return out


def crow(code, name, ms, val, rate):
    return [{"CTY_CODE": code, "CTY_NAME": name, "GEN_VAL_MO": str(val), "CAL_DUT_MO": str(val * rate(i) / 100.0), "time": m} for i, m in enumerate(ms)]


def test_groups_and_rows():
    assert B.is_group("0003", "EUROPEAN UNION") and B.is_group("1000", "NORTH AMERICA") and not B.is_group("5700", "CHINA") and not B.is_group("-", "x") and B.is_group("5XXX", "ASIA")
    assert B.table_rows([["A", "B"], ["1", "2"]]) == [{"A": "1", "B": "2"}] and B.table_rows(None) == []


def test_window_rate_and_series():
    ms = {m: [100.0, 2.0] for m in months("2020-01", 24)}
    assert B.window(ms, "2021-12", 12) == (1200.0, 24.0) and B.window(ms, "2020-06", 12) == (None, None)
    assert B.rate(1200, 24) == 2.0 and B.rate(0, 1) is None
    s = B.series(ms)
    assert s[0] == "2020-01" and s[1][0] is None and s[1][2] == 2.0


def test_build_total_first_and_changes():
    ms = months("2016-01", 120)
    rows = crow("5700", "CHINA", ms, 4e10, lambda i: 3 if i < 108 else 20) + crow("2010", "MEXICO", ms, 3e10, lambda i: 0.2) + crow("0003", "EUROPEAN UNION", ms, 5e10, lambda i: 1.5)
    prow = [{"I_COMMODITY": "85", "I_COMMODITY_SDESC": "ELECTRICAL MACHINERY", "GEN_VAL_MO": "1e10", "CAL_DUT_MO": "5e8", "time": m} for m in ms]
    doc = B.build(rows, prow, {"1947-01-01": 1.0}, {"1947-01-01": 50.0}, {}, date(2026, 1, 1))
    r = doc["rows"]
    assert r[0]["k"] == "-" and r[0]["n"] == "All countries" and r[1]["n"] == "CHINA" and doc["groups"][0]["n"] == "EUROPEAN UNION"
    cn = r[1]
    assert cn["rate3"] == 20.0 and cn["rate3_y"] == 3.0 and cn["chg"] == 17.0 and cn["rate2017"] == 3.0 and cn["imports12"] == 480.0
    assert round(r[0]["share"]) == 100 and doc["movers"]["up"][0]["n"] == "CHINA" and doc["long"] == [["1947-01-01", 2.0]]
    assert doc["products"][0]["rate"] == 5.0 and "of the value of goods it imported" in doc["read"]


def test_dts_pace():
    d = {}
    for i in range(800):
        day = (date(2024, 1, 1) + timedelta(days=i)).isoformat()
        d[day] = 100.0 if day < "2025-06-01" else 300.0
    p = B.dts_pace(d, date(2026, 3, 1))
    assert p["last"] == max(d) and p["d30"] == 9.0 and p["d30_y"] == 3.0 and p["months"][0] == ["2024-01", 3.1]


if __name__ == "__main__":
    n = 0
    for k, f in sorted(globals().items()):
        if k.startswith("test_"):
            f()
            n += 1
    print("ok %d tests" % n)
