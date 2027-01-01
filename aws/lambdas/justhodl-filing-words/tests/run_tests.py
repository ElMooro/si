"""Pure tests of fw_build (no network)."""
import os
import sys
from datetime import date

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "source"))
import fw_build as B  # noqa: E402


def test_build():
    ms = B.months(B.FIRST, "2026-12")
    base = {m: 5000 for m in ms}
    rec = {m: (400 if ("2007-06" <= m <= "2008-06" or "2019-10" <= m <= "2020-03") else 100) for m in ms}
    ai = {m: 10 + i for i, m in enumerate(ms)}
    spx, lvl = {}, 100.0
    for m in ms:
        lvl *= 0.93 if ("2008-01" <= m <= "2009-02" or "2020-02" <= m <= "2020-03") else 1.01
        spx[m] = lvl
    shil = {m: v * 0.5 for m, v in spx.items() if m < "2010-01"}
    closes = {m: v for m, v in spx.items() if m >= "2006-01"}
    counts = {"base": base, "recession": rec, "ai": ai}
    extra = {"ai": {"m": "2026-11", "sic": [["7372", 50], ["3674", 20], ["7370", 5]], "ent": [["NVIDIA CORP  (NVDA)  (CIK 0001045810)", 9]]}}
    d = B.build(counts, extra, shil, closes, date(2026, 12, 15))
    assert d["through"] == "2026-11" and d["months"][0] == "2001-01" and len(d["series"]["recession"]) == len(d["months"])
    rows = {r["id"]: r for r in d["rows"]}
    assert rows["recession"]["now"] == 20.0 and rows["recession"]["yoy"] == 0.0, rows["recession"]
    assert rows["ai"]["companies"][0] == ["Nvidia Corp", "NVDA", 9] and rows["ai"]["sectors"][0] == ["Technology", 75]
    assert rows["ai"]["rank"] == 100 and rows["ai"]["rising"] is False
    t = rows["recession"]["test"]
    assert t["early"]["on"] >= 1 and t["early"]["on_fall"] >= t["early"]["off_fall"], t
    assert rows["tariffs"]["now"] is None and rows["tariffs"]["test"]["verdict"] == "too few rising months to judge"
    assert abs(d["spx"][d["months"].index("2005-12")] - spx["2005-12"]) < 1e-6 * spx["2005-12"] + 0.01
    assert "warning words" in d["read"]


def test_helpers():
    assert B.madd("2026-12", 1) == "2027-01" and B.madd("2027-01", -1) == "2026-12"
    assert B.roll([1, 2, 3, None, 5, 6, 7]) == [None, None, 2.0, None, None, None, 6.0]
    assert B.rank([1, 2, 3, 4], 3.5) == 75 and B.rank([], 1) is None
    assert B.company("Digital World Acquisition Corp.  (DJT, DJTWW)  (CIK 0001849635)") == ("Digital World Acquisition Corp.", "DJT")
    assert B.sector("2834") == "Biotech and drugs" and B.sector(None) == "Other"
    assert len({t[0] for t in B.TERMS}) == len(B.TERMS) and all(t[3] in B.GROUPS and t[4] in ("warn", "good", "watch") for t in B.TERMS)


if __name__ == "__main__":
    n = 0
    for k, f in sorted(globals().items()):
        if k.startswith("test_") and callable(f):
            f()
            n += 1
    print("ok %d tests" % n)
