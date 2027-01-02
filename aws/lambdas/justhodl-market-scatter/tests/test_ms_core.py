import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "source"))
import ms_core as C  # noqa: E402
import lambda_function as L  # noqa: E402


def F(fid):
    return next(f for f in C.FIELDS if f[0] == fid)


def test_returns_add_spy_back():
    # x5 is the excess over SPY in percentage points; plain return = excess + SPY's own
    assert C.value(F("ret_1w"), {"x5": 1.5}, {}, {"w": -2.0}) == -0.5
    assert C.value(F("vs_spx_3m"), {"x63": 4.0}, {}, {}) == 4.0
    assert C.value(F("ret_1w"), {"x5": 1.5}, {}, {}) is None


def test_fractions_become_percent_and_bad_multiples_drop():
    assert C.value(F("gross_margin"), {}, {"gross_margin": 0.4512}, {}) == 45.12
    assert C.value(F("pe"), {}, {"pe": -12}, {}) is None
    assert C.value(F("pe"), {}, {"pe": 5000}, {}) is None
    assert C.value(F("pe"), {}, {"pe": 31.234}, {}) == 31.23
    assert C.value(F("mcap"), {"mcap": 4.92e12}, {}, {}) == 4920


def test_median_and_sig():
    assert C.median([3, None, 1, 2]) == 2
    assert C.median([1, 2, 3, 4]) == 2.5
    assert C.median([None]) is None
    assert C.sig(123456.7) == 123500
    assert C.sig(0.0012345) == 0.001234


def test_order_leaders_then_size():
    rows = [["A", 0, 5], ["B", 0, 50], ["L2", 0, 1], ["L1", 0, 2]]
    out = C.order_rows(rows, ["L1", "L2"], 2, 0)
    assert [r[0] for r in out] == ["L1", "L2", "B", "A"]


def test_build_table():
    wide = {"as_of": "2026-12-11", "benchmark": {"h_ret": {"w": 1.0, "m": 2.0, "q": 3.0, "h": 4.0, "y": 10.0}},
            "cols": ["t", "name", "kind", "sector", "industry", "mcap", "sp", "x5", "x21", "x63", "x126", "rs", "atr"],
            "rows": [["AAA", "A Co", "stock", "Tech", "Soft", 2e9, 1, 1, 1, 1, 1, 90, 2],
                     ["BBB", "B Co", "stock", "Tech", "Soft", 3e9, 1, -1, -1, -1, -1, 10, 3],
                     ["CCC", "C Co", "stock", "Tech", "Soft", 4e9, 1, 0, 0, 0, 0, 50, 1],
                     ["TINY", "T", "stock", "Tech", "Soft", 1e8, 0, 0, 0, 0, 0, 50, 1],
                     ["ETF1", "E", "etf", "", "", 9e9, 0, 0, 0, 0, 0, 50, 1]]}
    book = {"AAA": {"pe": 20, "roe": 0.3}, "BBB": {"pe": 10, "roe": 0.1}, "CCC": {"pe": -5, "roe": 0.2}}
    doc = L.build(wide, book, ["BBB"], {"fmp-bank": "2026-12-11"}, "2026-12-14T00:00:00Z")
    ts = [r[0] for r in doc["rows"]]
    assert ts == ["BBB", "CCC", "AAA"]
    assert doc["spx"]["values"]["ret_1y"] == 10
    assert doc["spx"]["values"]["pe"] == 15
    assert doc["spx"]["values"]["roe"] == 20
    assert doc["sector_medians"]["Tech"]["n"] == 3
    i = doc["cols"].index("ret_1m")
    assert doc["rows"][0][i] == 1.0          # -1 excess + 2 SPY
