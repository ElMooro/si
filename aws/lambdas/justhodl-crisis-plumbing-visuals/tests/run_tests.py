"""Tests for justhodl-crisis-plumbing-visuals (pure logic only; test inputs are made up). Run: python run_tests.py"""
import math
import os
import sys
from datetime import date, timedelta

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "source"))
os.environ.setdefault("AWS_DEFAULT_REGION", "us-east-1")
import cpv_build as B  # noqa: E402


def days(start, n, f, step=1):
    d0 = date.fromisoformat(start)
    return [[(d0 + timedelta(days=i * step)).isoformat(), f(i)] for i in range(n)]


def packet():
    return {"generated_at": "2026-12-15T16:30:00+00:00", "measurements": {
        "WCBSL": {"quality": {"status": "unavailable"}, "observation_date": None},
        "DEXJPUS": {"quality": {"status": "stale_observation"}, "observation_date": "2026-12-04"},
        "BAMLH0A0HYM2": {"quality": {"status": "fresh"}, "observation_date": "2026-12-11"}},
        "comparisons": {"hy_ig": {"value_decimal": "281.0", "observation_date": "2026-12-11"}}}


def histories():
    n = 11300
    hy = days("1996-01-01", n, lambda i: 4 + 3 * math.sin(i / 700.0))
    ig = days("1996-01-01", n, lambda i: 1 + 0.5 * math.sin(i / 700.0))
    h = {"BAMLH0A0HYM2": hy, "BAMLC0A0CM": ig}
    for k, sid in enumerate(["STLFSI4", "NFCI", "ANFCI", "KCFSI", "NFCIRISK", "NFCICREDIT", "NFCILEVERAGE",
                             "BAMLH0A3HYC", "BAMLH0A1HYBB", "BAMLC0A4CBBB"]):
        h[sid] = days("1996-01-05", 1600, lambda i, k=k: math.sin((i + 30 * k) / 90.0), step=7)
    h["T10Y2Y"] = days("1996-01-01", n, lambda i: 1.5 * math.cos(i / 900.0))
    h["BUSLOANS"] = days("1990-01-01", 440, lambda i: 1000 * (1.004 ** i), step=31)
    h["SOFR"] = days("2018-04-02", 3000, lambda i: 2.0)
    h["IORB"] = days("2021-07-29", 1800, lambda i: 2.1)
    h["IOER"] = days("2008-12-18", 4600, lambda i: 2.05)
    return h


def test_monthly_and_yoy():
    m = B.monthly([["2020-01-01", 1], ["2020-01-15", 3], ["2021-01-03", 4], ["bad", 9], ["2021-02-01", float("nan")]])
    assert m == {"2020-01": 2.0, "2021-01": 4.0}, m
    assert B.yoy(m, "diff") == {"2021-01": 2.0}
    assert B.yoy(m, "pct") == {"2021-01": 100.0}
    assert B.yoy({"2020-01": -1.0, "2021-01": 1.0}, "pct") == {}      # no percent on a non-positive base


def test_spread_matches_same_day_only():
    left = [["2026-01-02", 4.0], ["2026-01-03", 4.1], ["2026-01-05", 4.2]]
    right = [["2026-01-02", 1.0], ["2026-01-05", 1.2]]
    assert B.daily_spread(left, right) == [["2026-01-02", 300.0], ["2026-01-05", 300.0]]


def test_merge_packet_rows_win():
    assert B.merge([["2026-01-01", 1], ["2026-01-02", 2]], [["2026-01-02", 5], ["2026-01-03", 6]]) == \
        [["2026-01-01", 1.0], ["2026-01-02", 5.0], ["2026-01-03", 6.0]]


def test_rank_and_bands():
    t = B.rank_table([1, 2, 3, 4])
    assert t[4] == 87.5 and t[1] == 12.5
    assert [B.band(x) for x in (99, 92, 80, 60, 10)] == ["high", "elevated", "watch", "normal", "calm"]


def test_build_document():
    doc = B.build(packet(), histories(), {"generated_at": "x", "n": 23, "headline": {"counts": {"normal": 16}}},
                  days("1996-01-01", 400, lambda i: 1 if 60 <= i < 69 or 145 <= i < 164 else 0, step=31),
                  "2026-12-16T00:00:00+00:00", "2026-12-16")
    assert doc["contract"] == "crisis-plumbing-visuals.v1"
    assert doc["calls_eligible"] is False and doc["forecast_eligible"] is False
    ids = {b["id"] for b in doc["series"]}
    assert "BAMLH0A0HYM2" in ids and "SOFR" in ids
    hy = next(b for b in doc["series"] if b["id"] == "BAMLH0A0HYM2")
    assert hy["first"] == "1996-01" and hy["stress"] and len(hy["months"]) == len(hy["level"]) == len(hy["yoy"])
    assert hy["yoy"][0] is None and hy["yoy"][12] is not None                     # no change before a year of data
    sofr = next(b for b in doc["series"] if b["id"] == "SOFR")
    assert "stress" not in sofr                                                    # a rate is charted, not ranked
    loans = next(b for b in doc["series"] if b["id"] == "BUSLOANS")
    assert loans["direction"] == -1 and min(loans["stress"]) >= "1996-01"
    sp = {b["id"]: b for b in doc["spreads"]}
    assert sp["hy_ig"]["latest"]["packet_value"] == "281.0"
    assert sp["hy_ig"]["first"] == "1996-01"
    assert sp["sofr_iorb"]["first"] == "2018-04" and "IOER" in sp["sofr_iorb"]["note"]
    assert abs(sp["sofr_iorb"]["level"][0] - (-5.0)) < 1e-6                       # SOFR 2.0 - IOER 2.05 = -5 bp
    assert all(-1 < v < 101 for v in sp["hy_ig"]["stress"].values())
    rd = doc["read"]
    assert rd["ranked"] == len(doc["now"]) >= 10 and rd["words"]
    assert [x["stress"] for x in doc["now"]] == sorted([x["stress"] for x in doc["now"]], reverse=True)  # most stressed first
    assert doc["breadth"][0]["m"] == "1996-01" and doc["breadth"][-1]["m"] == "2026-12"
    assert doc["recessions"] and doc["recessions"][0][0] < doc["recessions"][0][1]
    kinds = {x["id"]: x["kind"] for x in doc["late"]}
    assert kinds == {"WCBSL": "discontinued", "DEXJPUS": "late"}
    assert doc["gauges"]["n"] == 23
    import json
    json.dumps(doc, allow_nan=False)


def test_short_records_are_not_ranked():
    h = {"STLFSI4": days("2024-01-05", 100, lambda i: float(i), step=7)}
    doc = B.build({"measurements": {}}, h, None, [], "t", "2026-12-16")
    st = doc["series"][0]
    assert st.get("too_short") and "stress" not in st and doc["read"]["ranked"] == 0


if __name__ == "__main__":
    n = 0
    for name, fn in sorted(globals().items()):
        if name.startswith("test_") and callable(fn):
            fn()
            n += 1
            print("ok", name)
    print("%d tests passed" % n)
