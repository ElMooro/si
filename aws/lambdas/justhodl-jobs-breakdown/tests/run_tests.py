"""Pure tests of jb_build (no network)."""
import os
import sys
from datetime import date

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "source"))
import jb_build as B  # noqa: E402
from jb_items import ITEMS  # noqa: E402


def months(a, b):
    out, m = [], a
    while m <= b:
        out.append(m)
        m = B.madd(m, 1)
    return out


def test_parse_bls():
    d = B.parse_bls([{"seriesID": "CES0000000001", "data": [{"year": "2026", "period": "M11", "value": "159500"}, {"year": "2026", "period": "M13", "value": "1"}, {"year": "2026", "period": "M10", "value": "-"}]}])
    assert d == {"CES0000000001": {"2026-11": 159500.0}}


def test_rows_breadth_and_read():
    ms = months("1990-01", "2026-11")
    series = {}
    for k, (c, n, sec, lv, leaf) in enumerate(ITEMS):
        grow = 1.0 if k % 3 else -0.5
        series[c] = {m: 1000 + grow * i for i, m in enumerate(ms)}
    series[B.TOTAL] = {m: 150000 + 150 * i for i, m in enumerate(ms)}
    series["LNS14000000"] = {m: 4.0 + (0.5 if m >= "2026-06" else 0) for m in ms}
    series["CES0500000003"] = {m: 20 * (1.003 ** i) for i, m in enumerate(ms)}
    old = {B.TOTAL: dict(series[B.TOTAL])}
    old[B.TOTAL]["2026-10"] = series[B.TOTAL]["2026-10"] - 40
    doc = B.build(series, old, {m: 0 for m in ms}, {}, date(2026, 12, 31))
    t = doc["rows"][0]
    assert t["c"] == B.TOTAL and t["m1"] == 150 and t["m3"] == 150 and t["y1"] == 1800
    u = [r for r in doc["other"] if r["c"] == "LNS14000000"][0]
    assert u["rise"] == 0.5 and [r for r in doc["other"] if r["c"] == "CES0500000003"][0]["yoy"] > 3.5
    b3 = doc["breadth"][-1][1]
    assert 55 < b3 < 75, b3
    assert doc["revisions"] and doc["revisions"][0]["m"] == "2026-10" and doc["revisions"][0]["by"] == 40, doc["revisions"]
    assert "US employers added +150k jobs" in doc["read"] and "Unemployment 4.5%" in doc["read"], doc["read"]
    assert doc["years"][-1]["jobs"] == 1800 or doc["years"][-1]["y"] == 2025


def test_narrow_test_finds_a_made_up_edge():
    ms = months("1990-01", "2026-12")
    series, usrec, spx = {}, {}, {}
    bad = set()
    for y in (1993, 1999, 2003, 2010, 2015, 2021):
        for k in range(14, 20):
            bad.add(B.madd("%d-01" % y, k))
    for m in ms:
        usrec[m] = 1 if m in bad else 0
    leaves = [c for c, _, _, _, leaf in ITEMS if leaf]
    for c in leaves:
        s, v = {}, 1000.0
        for m in ms:
            soon = any(B.madd(m, k) in bad for k in range(1, 9))
            v += -2 if soon else 1
            s[m] = v
        series[c] = s
    v = 100.0
    for m in ms:
        spx[m] = v
        v *= 0.97 if m in bad else 1.008
    t = B.narrow_test(B.breadth(series), usrec, spx)
    assert t["verdict"] == "held up in both periods", t
    assert t["verdict_fall"] == "held up in both periods", t


if __name__ == "__main__":
    n = 0
    for k, f in sorted(globals().items()):
        if k.startswith("test_") and callable(f):
            f()
            n += 1
    print("ok %d tests" % n)
