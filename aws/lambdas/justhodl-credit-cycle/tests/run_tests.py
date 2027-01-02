"""Pure tests of cc_build (no network)."""
import os
import sys
from datetime import date

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "source"))
import cc_build as B  # noqa: E402

HDR_G = "STRUCTURE,STRUCTURE_ID,ACTION,FREQ:Frequency,BORROWERS_CTY:Borrowers' country,TC_BORROWERS:Borrowing sector,TC_LENDERS:Lending sector,CG_DTYPE:Credit gap data type,TIME_PERIOD:Time period or range,OBS_VALUE:Observation Value\n"


def qs(start, n):
    out, p = [], start
    for _ in range(n):
        out.append(p)
        p = B.qadd(p, 1)
    return out


def gap_text(area, name, vals, start="1990-Q1"):
    s = ""
    for p, v in zip(qs(start, len(vals)), vals):
        for t, x in (("C: Credit-to-GDP gap (actual-trend)", v), ("A: Credit-to-GDP ratio (actual data)", 100 + v), ("B: Credit-to-GDP trend (HP filter)", 100.0)):
            s += 'dataflow,"BIS:WS_CREDIT_GAP(1.0): Credit-to-GDP gaps",I,Q: Quarterly,%s: %s,P: Private non-financial sector,A: All sectors,%s,%s,%s\n' % (area, name, t, p, x)
    return s


def rows_of(text):
    return B.parse_flat(text)


def test_parse_flat_codes_and_names():
    rows, names, keys = rows_of(HDR_G + gap_text("US", "United States", [1.0, 2.0]))
    assert names == {"US": "United States"} and rows[0]["CG_DTYPE"] == "C" and rows[0]["TIME_PERIOD"] == "1990-Q1" and keys[4] == "BORROWERS_CTY"
    csv_old = B.to_sdmx_csv(rows, keys)
    assert csv_old.splitlines()[0].startswith("FREQ,BORROWERS_CTY") and ",US,P,A,C,1990-Q1,1.0" in csv_old


def test_qadd_and_pack():
    assert B.qadd("1999-Q4", 1) == "2000-Q1" and B.qadd("2000-Q1", -5) == "1998-Q4"
    assert B.pack({"2000-Q1": 1.04, "2000-Q3": 2}) == ["2000-Q1", [1.0, None, 2]]


def test_slump_and_crunch():
    house = {p: 100.0 - (i * 2 if i < 10 else 0) for i, p in enumerate(qs("2000-Q1", 20))}
    assert B.slump_after(house, "2000-Q1") is True and B.slump_after(house, "2001-Q4") is False and B.slump_after(house, "2004-Q1") is None
    ratio = {p: 100.0 for p in qs("2000-Q1", 20)}
    assert B.crunch_after(ratio, "2000-Q1") is False


def test_rows_order_zone_and_signals():
    text = HDR_G + gap_text("US", "United States", [3.0] * 12) + gap_text("CN", "China", [5.0] * 4 + [12.0] * 8) + gap_text("JP", "Japan", [-4.0] * 12)
    g, names, _ = rows_of(text)
    doc = B.build(g, [], [], [], names, date(2026, 12, 30))
    assert [r["a"] for r in doc["rows"]] == ["US", "CN", "JP"], doc["rows"]
    cn = doc["rows"][1]
    assert cn["zone"] == "warn" and cn["warn_q"] == 8 and cn["gap_c4"] == 0.0 and "credit gap above 10" in cn["signals"]
    assert doc["rows"][0]["zone"] == "build" and doc["rows"][2]["zone"] == "calm" and doc["counts"]["warn"] == 1
    assert "China +12.0" in doc["read"] and doc["read"].startswith("US private credit is 3.0 points above")
    assert doc["hist"]["CN"]["gap"][0] == "1990-Q1" and doc["years"]["CN"][1992] == 12.0


def test_episodes_and_test_pool():
    vals = [0.0] * 10 + [12.0] * 6 + [0.0] * 30
    g, names, _ = rows_of(HDR_G + gap_text("ES", "Spain", vals))
    d = B.extract(g, [], [], [])
    d["house"]["ES"] = {p: (100.0 if i < 12 else 80.0) for i, p in enumerate(qs("1990-Q1", len(vals)))}
    eps = B.episodes(d)
    assert len(eps) == 1 and eps[0]["q"] == "1992-Q3" and eps[0]["slump"] is True and eps[0]["house_low"] == -20.0, eps
    t = B.test(d)
    assert t["slump_early"]["n_warn"] >= 1 and t["slump_early"]["share_warn"] is not None and t["slump_early"]["countries"] == 1


if __name__ == "__main__":
    n = 0
    for k, f in sorted(globals().items()):
        if k.startswith("test_"):
            f()
            n += 1
    print("ok %d tests" % n)
