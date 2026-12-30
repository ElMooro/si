"""Pure tests of gd_build (no network)."""
import os
import sys
from datetime import date

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "source"))
import gd_build as B  # noqa: E402


def quarters(a="1947-04-01", b="2026-07-01"):
    out, y, m = [], int(a[:4]), int(a[5:7])
    while "%04d-%02d-01" % (y, m) <= b:
        out.append("%04d-%02d-01" % (y, m))
        m += 3
        if m > 12:
            y, m = y + 1, m - 12
    return out


def test_quarter_labels():
    assert B.q_of("2026-07-01") == "2026-Q3" and B.q_add("2026-Q4", 1) == "2027-Q1" and B.q_add("2026-Q1", -1) == "2025-Q4"


def series(fn):
    return {d: fn(i) for i, d in enumerate(quarters())}


def test_build_rows_stack_and_read():
    s = {c: series(lambda i, k=k: 0.5 + 0.1 * k) for k, (c, _n, _l) in enumerate(B.PARTS)}
    s["A014RY2Q224SBEA"] = series(lambda i: -0.8)
    s["A191RL1Q225SBEA"] = series(lambda i: 2.0)
    s["PB0000031Q225SBEA"] = series(lambda i: 2.5)
    s["A261RL1Q225SBEA"] = series(lambda i: 1.5)
    s[B.YOY] = series(lambda i: 2.1)
    s[B.ANNUAL] = {"%d-01-01" % y: 2.0 for y in range(1930, 2026)}
    s[B.NOW] = {"2026-10-01": 3.1}
    doc = B.build(s, date(2026, 12, 30))
    assert doc["newest"] == "2026-Q3" and doc["gdp"]["v"] == 2.0 and doc["gdp"]["yoy"] == 2.1
    assert len(doc["stack"]) == 5 and doc["rows"][0]["c"] == "DPCERY2Q224SBEA" and doc["years"][0] == [1930, 2.0]
    assert doc["gap"][-1] == ["2026-Q3", 0.5] and doc["now"][-1] == ["2026-Q4", 3.1]
    assert "inventories" in doc["read"] and "nowcast for 2026 Q4: 3.1%" in doc["read"], doc["read"]


def test_core_test_finds_a_lead():
    import math
    qs = quarters()
    core = {B.q_of(d): math.sin(i / 3.0) for i, d in enumerate(qs)}
    gdp = {}
    for i, d in enumerate(qs):
        q = B.q_of(d)
        gdp[q] = core.get(B.q_add(q, -1), 0) + 0.3 * ((i * 7919) % 13 - 6)
    t = B.core_test(gdp, core)
    assert t["verdict"] == "held up in both periods" and t["late"]["core_then_gdp"] > t["late"]["gdp_then_gdp"], t


def test_shrinking_quarter_reads_shrank():
    s = {"A191RL1Q225SBEA": {"2026-07-01": -0.6}}
    assert "shrank at a 0.6%" in B.read_line(B.quarterly(s["A191RL1Q225SBEA"]), {}, {}, {}, {}, [])


if __name__ == "__main__":
    n = 0
    for k, f in sorted(globals().items()):
        if k.startswith("test_") and callable(f):
            f()
            n += 1
    print("ok %d tests" % n)
