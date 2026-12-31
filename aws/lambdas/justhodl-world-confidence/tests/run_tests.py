"""Pure tests of cf_build (no network)."""
import os
import sys
from datetime import date

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "source"))
import cf_build as B  # noqa: E402


def months(a, b):
    out, m = [], a
    while m <= b:
        out.append(m)
        m = B.madd(m, 1)
    return out


def test_series_rank_and_closes():
    ms = months("2001-01", "2001-03")
    assert B.series(ms, [1, None, 3.5]) == {"2001-01": 1.0, "2001-03": 3.5}
    s = {m: float(i) for i, m in enumerate(months("2001-01", "2005-12"))}
    assert B.rank_upto(s, "2005-12") == 98 and B.rank_upto(s, "2002-01") is None
    assert B.month_closes([{"date": "2026-12-30", "close": 10}, {"date": "2026-12-02", "close": 9}]) == {"2026-12": 10}


def test_build_order_world_and_read():
    ms = months("2001-01", "2026-11")
    feats = {}
    for k, c in enumerate(["USA", "DEU", "FRA", "ITA", "ESP", "NLD", "BEL", "AUT", "SWE", "FIN", "POL", "JPN"]):
        cci = [100 + (i % 24) - k for i in range(len(ms))]
        bci = [50 - (i % 12) for i in range(len(ms))]
        feats[c] = {"cci": {"values": cci}, "bci": {"values": bci}}
    px = {"USA": {m: 100 + i for i, m in enumerate(months("2006-01", "2026-12"))}}
    doc = B.build(ms, feats, px, date(2026, 12, 31))
    assert doc["rows"][0]["c"] == "USA" and doc["rows"][0]["stock12"] is not None
    assert doc["counts"]["countries"] == 12 and len(doc["world"]) > 200
    assert "US consumer confidence ranks" in doc["read"], doc["read"]


def test_gloom_test_finds_a_made_up_edge():
    ms = months("2001-01", "2026-11")
    cci, px = {}, {}
    for k in range(14):
        c = "C%02d" % k
        import math
        s = {m: 100 + 10 * math.sin(i / (4.0 + k * 0.3)) for i, m in enumerate(ms)}
        cci[c] = s
        p, v = {}, 100.0
        for i, m in enumerate(months("2001-01", "2027-12")):
            p[m] = v
            past = s.get(B.madd(m, -2))
            v *= 1.015 if past is not None and past < 95 else (0.99 if past is not None and past > 105 else 1.0)
        px[c] = p
    t = B.gloom_test(cci, px)
    assert t["verdict"] == "held up in both periods", t
    assert t["early"]["n"] > 24 and t["late"]["n"] > 24


if __name__ == "__main__":
    n = 0
    for k, f in sorted(globals().items()):
        if k.startswith("test_") and callable(f):
            f()
            n += 1
    print("ok %d tests" % n)
