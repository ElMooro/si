"""Pure tests of wg_build (no network)."""
import os
import sys
from datetime import date

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "source"))
import wg_build as B  # noqa: E402

HDR = "DATAFLOW,FREQ,ADJUSTMENT,REF_AREA,SECTOR,COUNTERPART_SECTOR,TRANSACTION,INSTR_ASSET,ACTIVITY,EXPENDITURE,UNIT_MEASURE,PRICE_BASE,TRANSFORMATION,TABLE_IDENTIFIER,TIME_PERIOD,OBS_VALUE\n"


def line(a, t, q, v):
    return "x,Q,Y,%s,S1,S1,B1GQ,_Z,_Z,_Z,PC,L,%s,T0102,%s,%s\n" % (a, t, q, v)


def quarters(a, b):
    out, q = [], a
    while q <= b:
        out.append(q)
        q = B.qadd(q, 1)
    return out


def months(a, b):
    out, m = [], a
    while m <= b:
        out.append(m)
        m = B.madd(m, 1)
    return out


def test_reader_and_quarter_math():
    t = HDR + line("USA", "G1", "2026-Q3", "1.06") + line("USA", "GY", "2026-Q3", "2.3") + line("USA", "GCM", "2026-Q3", "9")
    g = B.read_oecd(t, HDR + line("USA", "GY", "2026-Q3", "9.9") + line("CHN", "GY", "2026-Q3", "4.8"))
    assert g["USA"]["GY"]["2026-Q3"] == 2.3 and g["CHN"]["GY"]["2026-Q3"] == 4.8 and "GCM" not in g["USA"]
    assert B.qadd("2026-Q4", 1) == "2027-Q1" and B.qadd("2026-Q1", -1) == "2025-Q4"
    assert B.known_month("2026-Q1") == "2026-06" and B.known_month("2026-Q4") == "2027-03"
    assert B.ann(1.0) == 4.06
    assert B.month_closes([{"date": "2026-12-30", "close": 10}, {"date": "2026-12-01", "close": 9}, {"date": "2026-11-28", "close": 8}]) == {"2026-11": 8, "2026-12": 10}


def test_rows_order_and_recession():
    qs = quarters("1995-Q1", "2026-Q3")
    g = {"USA": {"G1": {q: 0.6 for q in qs}, "GY": {q: 2.4 for q in qs}}, "G20": {"G1": {q: 0.8 for q in qs}, "GY": {q: 3.2 for q in qs}},
         "RUS": {"G1": {q: 0.5 for q in qs if q < "2021-Q4"}, "GY": {q: 2.0 for q in qs if q < "2021-Q4"}},
         "DEU": {"G1": {**{q: 0.2 for q in qs}, "2026-Q2": -0.1, "2026-Q3": -0.2}, "GY": {q: 0.5 for q in qs}}, "IND": {"G1": {q: 1.8 for q in qs}, "GY": {q: 7.5 for q in qs}}}
    px = {"USA": {m: 100 + i for i, m in enumerate(months("2010-01", "2026-12"))}}
    doc = B.build(g, {"US": {"cpi": 3.7, "real": 0.2, "rate": 3.88}}, px, date(2026, 12, 31))
    assert [r["a"] for r in doc["rows"]] == ["USA", "G20", "IND", "DEU"], [r["a"] for r in doc["rows"]]
    us, de = doc["rows"][0], doc["rows"][3]
    assert us["cpi"] == 3.7 and us["stock12"] is not None and de["recession"] and doc["counts"]["recession"] == 1
    assert doc["stale"] == ["Russia"]
    assert "Germany" in doc["read"] and "Fastest: India" in doc["read"], doc["read"]


def test_growth_test_finds_a_made_up_edge():
    qs = quarters("2000-Q1", "2026-Q2")
    g, px = {}, {}
    for k in range(15):
        a = "C%02d" % k
        gy = {q: (k - 7) * 0.5 * (1 if (i // 4) % 2 else -1) for i, q in enumerate(qs)}
        g[a] = {"G1": {}, "GY": gy}
        p, v = {}, 100.0
        ms = months("2000-01", "2026-12")
        for m in ms:
            p[m] = v
            q = "%s-Q%d" % (m[:4], (int(m[5:7]) - 1) // 3 + 1)
            # the market rises when growth speeds up (looked at with the same lag the test uses)
            qq = B.qadd(q, -2)
            d = (gy.get(qq, 0) - gy.get(B.qadd(qq, -4), 0))
            v *= 1 + 0.004 * d
        px[a] = p
    t = B.growth_test(g, px)
    assert t["verdict"] == "held up in both periods" and t["late"]["gap"] > 1, t


def test_years():
    qs = quarters("1999-Q1", "2005-Q4")
    g = {"C%02d" % k: {"G1": {q: (-0.5 if q in ("2001-Q2", "2001-Q3") and k < 4 else 0.5) for q in qs}, "GY": {q: float(k) for q in qs}} for k in range(16)}
    ys = B.years(g)
    y01 = [y for y in ys if y["y"] == 2001][0]
    assert y01["rec"] == 25 and y01["mid"] == 8.0, y01


if __name__ == "__main__":
    n = 0
    for k, f in sorted(globals().items()):
        if k.startswith("test_") and callable(f):
            f()
            n += 1
    print("ok %d tests" % n)
