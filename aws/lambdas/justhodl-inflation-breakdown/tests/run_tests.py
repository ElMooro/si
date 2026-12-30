"""Pure tests of ib_build (no network)."""
import os
import sys
from datetime import date

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "source"))
import ib_build as B  # noqa: E402
from ib_items import ITEMS  # noqa: E402


def months(a, b):
    out, m = [], a
    while m <= b:
        out.append(m)
        m = B.add_months(m, 1)
    return out


def grow(rate, a="1976-01", b="2026-11", start=100.0):
    s, v = {}, start
    for m in months(a, b):
        s[m] = v
        v *= (1 + rate) ** (1 / 12.0)
    return s


def test_parse_drops_annual_and_blanks():
    d = B.parse_bls([{"seriesID": "CUUR0000SA0", "data": [{"year": "2026", "period": "M11", "value": "330.1"}, {"year": "2025", "period": "M13", "value": "320"}, {"year": "2026", "period": "M10", "value": "-"}]}])
    assert d == {"CUUR0000SA0": {"2026-11": 330.1}}, d


def test_yoy_and_annual_rate():
    s = grow(0.03)
    assert abs(B.yoy(s, "2026-11") - 3.0) < 0.01 and abs(B.ann(s, "2026-11", 3) - 3.0) < 0.01


def test_rows_order_and_breadth_and_test():
    nsa, sa = {}, {}
    for i, (c, *_r) in enumerate(ITEMS):
        nsa[c] = grow(0.01 + 0.001 * i)
        sa[c] = nsa[c]
    doc = B.build(nsa, sa, {"PCEPILFE": grow(0.02), "MEDCPIM158SFRBCLE": {m: 3.0 for m in months("1983-01", "2026-11")}}, date(2026, 12, 30))
    assert doc["rows"][0]["c"] == "SA0" and doc["rows"][1]["c"] == "SA0L1E" and doc["newest"] == "2026-11", doc["rows"][:2]
    assert doc["breadth"] and doc["breadth"][-1]["n"] >= 50 and doc["breadth"][-1]["acc"] == 0.0, doc["breadth"][-1]
    assert doc["test"]["verdict"] in ("no edge", "too few months to judge", "held up in both periods", "only the narrow side held up", "only the wide side held up")
    g = {x["id"]: x for x in doc["gauges"]}
    assert abs(g["PCEPILFE"]["yoy"] - 2.0) < 0.01 and g["MEDCPIM158SFRBCLE"]["yoy"] == 3.0
    assert doc["years"][-1]["y"] == 2025 and doc["hottest"][0]["yoy"] >= doc["hottest"][-1]["yoy"]
    assert "Consumer prices rose" in doc["read"]


def test_breadth_hot_share():
    nsa = {c: grow(0.06 if i % 2 else 0.01) for i, (c, *_r) in enumerate(ITEMS)}
    br = B.breadth(nsa)
    leaves = [i for i, (c, n, s, l, lf) in enumerate(ITEMS) if lf]
    want = round(100.0 * sum(1 for i in leaves if i % 2) / len(leaves), 1)
    assert br[-1]["hot"] == want, (br[-1], want)


def test_test_finds_a_real_lead():
    # breadth speeding up comes 6 months before core rising: a made-up world where the rule works
    rows, core, v = [], {}, 100.0
    ms = months("1978-01", "2026-11")
    for i, m in enumerate(ms):
        phase = (i // 24) % 2
        rate = 0.06 if phase else 0.02
        core[m] = v
        v *= (1 + rate) ** (1 / 12.0)
    for i, m in enumerate(ms):
        nxt = ms[min(i + 6, len(ms) - 1)]
        up = B.yoy(core, nxt) is not None and B.yoy(core, m) is not None and B.yoy(core, nxt) > B.yoy(core, m)
        rows.append({"m": m, "acc": 80.0 if up else 20.0})
    t = B.breadth_test(rows, core)
    assert t["verdict"] == "held up in both periods" and t["wide"] == t["narrow"] == "held up in both periods", t
    rows2 = [dict(r, acc=(r["acc"] if r["acc"] < 50 else 50.0)) for r in rows]
    assert B.breadth_test(rows2, core)["verdict"] == "only the narrow side held up"


if __name__ == "__main__":
    n = 0
    for k, f in sorted(globals().items()):
        if k.startswith("test_") and callable(f):
            f()
            n += 1
    print("ok %d tests" % n)
