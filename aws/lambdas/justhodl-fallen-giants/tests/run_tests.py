"""justhodl-fallen-giants: squeezes, double bottoms, the 250-week average, falls, orders read from calls and filings, growth and PEG, and one
whole run on made-up companies. Made-up numbers here only."""
import json
import math
import os
import random
import sys
from datetime import date, timedelta

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "source"))
import fg_build as B  # noqa: E402
import fg_core as C  # noqa: E402
import fg_orders as O  # noqa: E402
import lambda_function as L  # noqa: E402

near = lambda a, b, e=1e-6: abs(a - b) < e  # noqa: E731


def line(*points):
    """straight runs between (bar, close) points"""
    out = []
    for (a, x), (b, y) in zip(points, points[1:]):
        out += [x + (y - x) * i / (b - a) for i in range(b - a)]
    return out + [points[-1][1]]


def sessions(n, end="2026-12-31"):
    d, out = date.fromisoformat(end), []
    while len(out) < n:
        if d.weekday() < 5:
            out.append(d.isoformat())
        d -= timedelta(days=1)
    return out[::-1]


def test_average_bands_and_weeks():
    m = C.sma([float(i) for i in range(300)], 250)
    assert m[248] is None and near(m[249], 124.5) and near(m[299], 174.5)
    b = C.bands([10.0] * 19 + [12.0])[-1]
    sd = math.sqrt(19 * .1 ** 2 / 20 + 1.9 ** 2 / 20)
    assert near(b[0], 10.1) and near(b[1], 10.1 + 2 * sd) and near(b[2], 10.1 - 2 * sd)
    days = sessions(12)
    w = C.weekly(days, list(range(12)))
    assert [x[1] for x in w][-1] == "2026-12-31" and w[-2][1] == "2026-12-25" and w[-2][2] == 7          # the last session of each week


def test_squeeze_starts_breaks_and_stays_a_squeeze():
    random.seed(3)
    c = [100.0]
    for i in range(260):
        c.append(c[-1] * (1 + random.gauss(0, .03)) if i < 220 else c[-1] * (1 + (.002 if i % 2 else -.002)))
    assert C.squeezes(c)[-1]["open"] and C.squeezes(c)[-1]["break"] is None
    up, dn = C.squeezes(c + [c[-1] * 1.1])[-1], C.squeezes(c + [c[-1] * .9])[-1]
    assert up["way"] == 1 and dn["way"] == -1 and up["break"] == len(c) == dn["break"]
    for k in range(200, len(c)):                                                  # nothing is taken back later: today's squeeze starts are still there tomorrow
        on = [q["on"] for q in C.squeezes(c[:k])]
        assert on == [q["on"] for q in C.squeezes(c) if q["on"] < k], k


def test_double_bottom():
    c = line((0, 100), (30, 130), (50, 80), (60, 100), (72, 82), (76, 90), (82, 104))
    f = C.double_bottoms(c)
    assert len(f) == 1 and f[0]["a"] == 50 and f[0]["top"] == 60 and f[0]["b"] == 72 and f[0]["done"] == 81, f        # the first close over the middle high
    half = c[:78]
    now = C.double_now(half)
    assert now["state"] == "forming" and C.double_now(c)["state"] == "done"
    assert not C.double_bottoms(line((0, 100), (30, 130), (50, 80), (60, 100), (72, 60), (76, 70), (82, 104)))        # the second low far under the first
    assert not C.double_bottoms(line((0, 130), (50, 128), (60, 135), (72, 128), (82, 140)))                          # no fall before it


def test_long_average_and_falls():
    c = line((0, 100), (300, 200), (330, 90))
    m = C.sma(c, 250)
    run = C.below_runs(c, m)[-1]
    assert run[1] == len(c) - 1 and c[run[0]] < m[run[0]] and c[run[0] - 1] >= m[run[0] - 1]
    dn, up = C.crossings(c, m)
    assert dn == [run[0]] and not up
    f = C.fall_marks(c)
    assert len(f[.5]) == 1 and c[f[.5][0]] <= 100 < c[f[.5][0] - 1]
    assert C.lowest_since([5, 1, 4, 2]) == 1 and C.lowest_since([5, 4, 3]) is None


def test_orders_are_the_whole_companys():
    assert O.said("Thank you. Our total orders increased 12% year over year, and backlog ended at a record.")["yoy"] == 12
    assert O.said("Overall orders declined 4% versus the prior year quarter.")["yoy"] == -4
    for t in ("Data center orders grew 40% year over year in the quarter.", "Orders grew 9% sequentially.", "We expect orders to grow 10% next year.", "Revenue increased 12% year over year."):
        assert O.said(t) is None, t


def facts(tag, rows):
    return {"us-gaap": {tag: {"units": {"USD": [{"end": d, "val": v, "filed": d} for d, v in rows]}}}}


def test_backlog_from_filings():
    b = O.backlog(facts("RevenueRemainingPerformanceObligation", [("2025-09-30", 2e9), ("2026-09-30", 2.5e9)]), "2026-12-31")
    assert b["yoy"] == 25 and b["usd"] == 2.5e9
    assert O.backlog(facts("RevenueRemainingPerformanceObligation", [("2026-09-30", 2.5e9)]), "2026-12-31")["yoy"] is None
    assert O.backlog(facts("RevenueRemainingPerformanceObligation", [("2024-09-30", 2.5e9)]), "2026-12-31") is None          # too old to call today's
    o, why = B.orders("X", None, None, None)
    assert "ord" not in o and why["ord"].startswith("It gives no orders")                                                    # never filled with sales


EST = [["2025-12-31", 4.0, 90.], ["2026-12-31", 5.0, 100.], ["2027-12-31", 6.0, 110.]]


def test_growth_peg_and_blanks():
    a = B.ahead_of(EST, "2026-09-30", "2026-12-31")
    assert near(a["eg"], 20) and near(a["sg"], 10) and near(a["ntm"], 6)
    M, sc = {"eps_ttm": 5.0, "revenue_ttm": 1e9, "eps_yoy_pct": -498.0}, {"rev_ttm": 5e8, "rev_ttm_yoy": -40.0, "eps_ttm": 5.0, "quarter_end": "2026-09-30", "eps_q_yoy": -300.0}
    M["revenue_yoy_pct"] = 30.0
    o, why = B.worth("X", 100.0, 1e10, M, sc, False, EST, "2026-12-31")
    assert near(o["pe"], 20) and near(o["fpe"], 100 / 6) and near(o["peg"], 100 / 6 / 20)
    assert near(o["ps"], 10) and o["sy"] == 30                                                                               # one quarter read wrongly: the other source's year
    assert o["ey"] is None and "lost money" in why["ey"] and "from a profit to a loss" in why["eq_y"]
    o, why = B.worth("X", 100.0, 1e10, {"eps_ttm": -1.0}, {}, False, [["2026-12-31", -1.0, 1.], ["2027-12-31", 2.0, 1.]], "2026-12-31")
    assert "pe" not in o and "lost money" in why["pe"] and "peg" not in o and why["peg"]
    o, why = B.worth("X", 100.0, 1e10, {"eps_ttm": 5.0}, {}, True, EST, "2026-12-31")
    assert "bank" in why["pfcf"] and o.get("gm") is None


def test_the_day_is_joined_or_asked_again():
    d = sessions(60)
    h = dict(L.pack([(x, 100.0 + i) for i, x in enumerate(d[:50])]), at="2026-12-20")
    new = [(x, 100.0 + i) for i, x in enumerate(d)][38:]
    j = L.join(h, new)
    whole = L.pack([(x, 100.0 + i) for i, x in enumerate(d)])
    assert j["d"] == whole["d"] and j["w"] == whole["w"] and j["hi"] == list(whole["hi"]) and j["lo"] == list(whole["lo"])
    assert L.join(h, [(x, v / 2) for x, v in new]) is None                                                                   # a split: the whole record is read again


class Store:
    def __init__(self, docs):
        self.docs, self.out = docs, {}

    def get_object(self, Bucket, Key):
        import io
        if Key not in self.docs:
            raise KeyError(Key)
        return {"Body": io.BytesIO(json.dumps(self.docs[Key]).encode())}

    def put_object(self, **k):
        self.out[k["Key"]] = k


def test_a_whole_run():
    random.seed(5)
    days = sessions(1600)
    T = ["AA%s%s" % (chr(65 + i // 26), chr(65 + i % 26)) for i in range(490)] + ["BRK-B"]
    px = {}
    for t in T + [L.SPX]:
        c, r_ = 50.0, []
        for d in days:
            c *= math.exp(random.gauss(0, .015))
            r_.append((d, c))
        px[t] = r_
    L.yahoo = lambda t, whole, tries=4: px[t] if whole else px[t][-21:]
    L.calls = lambda s3, bank, names, limit=600: (0, 0)
    L.estimates = lambda bank, names, filed, today, limit=600: (bank.update({t: {"at": today, "filed": "", "y": EST} for t in names}), (len(names), 0))[1]
    n = len(T)
    docs = {"data/fundamental-census-matrix.json": {"tickers": T, "sectors": ["Industrials"] * n, "industries": ["Tools"] * n, "cols": {"eps_ttm": [5.0] * n, "revenue_ttm": [1e9] * n, "dps_ttm": [0] * n}},
            "data/stock-order.json": {"caps_musd": {t.replace("-", "."): 1000.0 + i for i, t in enumerate(T)}}, "data/sp500.json": {"index": {"total_mcap": 5e13}, "valuation": {"pe_ttm": {"agg": 22.0}}},
            "data/screen/bars/sp-d.json": {"as_of": days[-1], "names": {"BRK.B": ["Berkshire Hathaway Inc."]}, "bars": {}}}
    s = Store(docs)
    doc, files = L.run(s)
    at = doc["cols"].index
    assert doc["rows"][0][0] == "S&P 500" and doc["rows"][1][0] == "BRK-B" and doc["rows"][1][at("name")] == "Berkshire Hathaway Inc."          # the index first, then the largest
    assert doc["counts"]["members"] == n and doc["as_of"] == days[-1] and all(len(r) == len(doc["cols"]) for r in doc["rows"])
    r_ = doc["rows"][1]
    c = [x for _, x in px["BRK-B"]]
    assert near(r_[at("dn")], 100 * (c[-1] / max(c) - 1), .06) and near(r_[at("up_low")], 100 * (c[-1] / min(c) - 1), .06) and r_[at("ord")] is None and doc["why"]["BRK-B"]["ord"]
    assert set(s.out) == {L.OUT, L.BANK + "px.json.gz", L.BANK + "orders.json.gz", L.NAME % "_SPX"} | {L.NAME % t for t in T}
    assert all(s.out[L.BANK + k]["CacheControl"] == "no-store" for k in ("px.json.gz", "orders.json.gz"))
    json.loads(s.out[L.OUT]["Body"])


if __name__ == "__main__":
    names = [k for k in dir() if k.startswith("test_")]
    for k in names:
        globals()[k]()
    print("ok %d tests" % len(names))
