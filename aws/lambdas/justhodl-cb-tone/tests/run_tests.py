"""Pure tests of ct_words and ct_build (no network)."""
import os
import sys
from datetime import date

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "source"))
import ct_build as B  # noqa: E402
import ct_words as W  # noqa: E402


def test_count_prefers_longer_phrase():
    h, d, w = W.count("We will remove accommodation. Accommodation stays for now. Rate hikes ahead; downside risks remain. Easing.")
    assert (h, d) == (2, 3), (h, d)
    assert w == 15


def test_bank_of_takes_the_speakers_own_bank():
    assert W.bank_of("Speech by Mr X, Governor of the Bank of France, at a conference of the Federal Reserve Bank of Kansas City") == "BDF"
    assert W.bank_of("Remarks by Mr Ben S Bernanke, Chairman of the Board of Governors of the US Federal Reserve System") == "FED"
    assert W.bank_of("Address by Ms Y, Member of the Executive Board of the European Central Bank") == "ECB"
    assert W.bank_of("nothing here", "Bank of Japan: outlook", "Bank of Japan") == "BOJ" and W.bank_of("", "", "") is None


def test_score_rows_and_tone():
    rows = [{"url": "u1", "title": "t", "description": "Governor of the Bank of Canada", "date": "2022-03-10 00:00:00", "text": "tightening " * 6, "author": "A"},
            {"url": "u2", "title": "t", "description": "Governor of the Bank of Canada", "date": "2022-03-20 00:00:00", "text": "easing " * 2, "author": "A"}]
    s = B.score_rows(rows)
    assert s[0]["b"] == "BOC" and s[0]["s"] == 1.0 and s[1]["s"] is None and "text" not in s[0] and s[0]["d"] == "2022-03-10"


def test_monthly_roll_and_rate():
    sp = [{"b": "FED", "d": "2020-01-05", "h": 6, "v": 2}, {"b": "FED", "d": "2020-02-05", "h": 2, "v": 6}, {"b": "ECB", "d": "2020-02-05", "h": 3, "v": 1}]
    mon, glob = B.monthly(sp)
    assert mon["FED"]["2020-01"] == [0.5, 1, 6, 2] and mon["ECB"]["2020-02"][0] is None and glob["2020-02"] == [-0.5, 1]
    assert B.roll(mon["FED"], "2020-02") == (0.0, 2) and B.roll(mon["FED"], "2020-01")[0] is None
    assert B.rate_at({"2020-01": 1.5}, "2020-03") == 1.5 and B.madd("2020-11", 3) == "2021-02"


def test_build_test_and_table():
    sp = []
    rates = {}
    # a bank that turns hawkish before every hike and dovish before every cut
    for y in range(1998, 2026):
        for mo in range(1, 13):
            m = "%d-%02d" % (y, mo)
            cyc = (y * 12 + mo) // 24 % 2
            h, v = (4, 1) if cyc == 0 else (1, 4)
            sp += [{"b": "BOC", "d": m + "-05", "h": h, "v": v, "s": 0.6, "u": m + "a", "a": "A", "t": "T"}, {"b": "BOC", "d": m + "-15", "h": h, "v": v, "s": 0.6, "u": m + "b", "a": "A", "t": "T"}]
            rates[m] = None
    r = {}
    lvl = 2.0
    for y in range(1998, 2027):
        for mo in range(1, 13):
            m = "%d-%02d" % (y, mo)
            k = (y * 12 + mo)
            lvl += 0.25 if (k - 6) // 24 % 2 == 0 else -0.25
            r[m] = lvl
    doc = B.build(sp, {"CA": r}, date(2026, 1, 15))
    t = doc["test"]
    assert t["late"]["n"] > 50 and t["late"]["share"] >= 70 and t["verdict"] == "held up in both periods", t
    row = doc["rows"][0]
    assert row["b"] == "BOC" and row["speeches"] == len(sp) and row["rate"] is not None and doc["hist"]["BOC"][0] == "1998-01"
    assert doc["counts"]["banks"] == 1 and len(doc["recent"]) == 80 and "u" in doc["recent"][0]


if __name__ == "__main__":
    n = 0
    for k, f in sorted(globals().items()):
        if k.startswith("test_"):
            f()
            n += 1
    print("ok %d tests" % n)
