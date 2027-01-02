"""Offline tests for justhodl-earnings-growth's pure module (no network, no AWS). Run: python tests/run_tests.py"""
import math
import os
import random
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "source"))

import eg_build as B  # noqa: E402

TESTS = []


def test(f):
    TESTS.append(f)
    return f


def quarters(start_year, n, eps_fn, rev_fn=None, est_fn=None):
    rows = []
    for i in range(n):
        y, q = start_year + (i // 4), i % 4
        ds = "%04d-%02d-%02d" % (y, [2, 5, 8, 11][q], 5)
        e = eps_fn(i)
        rows.append([ds, e, None if est_fn is None else est_fn(i), None if rev_fn is None else rev_fn(i), None])
    return rows


@test
def classify_bands_and_sign_swings():
    assert B.classify(1.10, 1.00) == (10.0, "growing")
    assert B.classify(1.03, 1.00)[1] == "flat" and B.classify(0.97, 1.00)[1] == "flat"
    assert B.classify(0.90, 1.00) == (-10.0, "falling")
    assert B.classify(-0.5, 1.0)[1] == "falling"          # profit to loss: falling
    assert B.classify(0.5, -1.0)[1] == "growing"          # loss to profit: growing
    assert B.classify(0.10, 0.02) == (None, "growing")    # tiny base: the dollar change decides
    assert B.classify(0.03, 0.02) == (None, "flat")
    assert B.classify(None, 1.0) == (None, None)


@test
def clean_rows_keeps_reported_one_per_report():
    rows = [["2020-02-01", 1.0, 0.9], ["2020-02-10", 1.1, 0.9], ["2020-05-01", None, 1.0], ["2027-01-01", 2.0, 1.0],
            ["2020-08-01", "1.2", "1.0", 5e9, None]]
    out = B.clean_rows(rows, today="2026-12-19")
    assert [r[0] for r in out] == ["2020-02-10", "2020-08-01"], out
    assert out[1][1] == 1.2 and out[1][3] == 5e9


@test
def states_need_eight_reports_inside_the_spans():
    rows = B.clean_rows(quarters(2018, 12, lambda i: 1.0 + 0.1 * i, rev_fn=lambda i: 100.0 + i, est_fn=lambda i: 1.0 + 0.1 * i - 0.05))
    st = B.states(rows)
    assert len(st) == 5 and st[0][0] == rows[7][0]
    s = st[-1][1]
    cur, prev = sum(1.0 + 0.1 * i for i in range(8, 12)), sum(1.0 + 0.1 * i for i in range(4, 8))
    assert abs(s["ttm"] - cur) < 1e-9 and abs(s["prev"] - prev) < 1e-9
    assert s["cls"] == "growing" and abs(s["g"] - round((cur - prev) / prev * 100, 1)) < 1e-9
    assert s["beat"] is True and s["sur"] > 0 and s["rev_g"] > 0
    gap = rows[:4] + [["2021-11-05", 1.0, None, None, None]] + rows[4:6]
    assert B.states(B.clean_rows(gap)) == []              # under eight reports


@test
def stale_reads_drop_out():
    rows = B.clean_rows(quarters(2015, 10, lambda i: 1.0))
    st = B.states(rows)
    dates = [x[0] for x in st]
    assert B.state_at(st, dates, dates[-1])["cls"] == "flat"
    late = (B.d(dates[-1]) + __import__("datetime").timedelta(days=B.STALE_DAYS + 1)).isoformat()
    assert B.state_at(st, dates, late) is None
    assert B.state_at(st, dates, "2010-01-01") is None


@test
def membership_walks_the_change_list_back():
    at = B.membership({"AAA": {}, "NEW": {}}, [{"date": "2020-06-01", "addedTicker": "NEW", "removedTicker": "OLD"},
                                              {"date": "2010-01-01", "addedTicker": "AAA", "removedTicker": "GONE"}])
    assert at("2021-01-01") == {"AAA", "NEW"}
    assert at("2015-01-01") == {"AAA", "OLD"}
    assert at("2005-01-01") == {"GONE", "OLD"}


@test
def dollar_index_matches_ice_formula():
    fred = {"DEXUSEU": [["2024-01-02", 1.10]], "DEXJPUS": [["2024-01-02", 140.0]], "DEXUSUK": [["2024-01-02", 1.27]],
            "DEXCAUS": [["2024-01-02", 1.33]], "DEXSDUS": [["2024-01-02", 10.1]], "DEXSZUS": [["2024-01-02", 0.85]],
            "DEXGEUS": [["1998-06-01", 1.80]]}
    v = B.dxy_daily(fred)
    want = 50.14348112 * 1.10 ** -0.576 * 140.0 ** 0.136 * 1.27 ** -0.119 * 1.33 ** 0.091 * 10.1 ** 0.042 * 0.85 ** 0.036
    assert len(v) == 1 and abs(v[0][1] - want) < 1e-9 and 95 < want < 110
    # before the euro: the mark at its conversion rate stands in for the euro leg
    for sid in ("DEXJPUS", "DEXUSUK", "DEXCAUS", "DEXSDUS", "DEXSZUS"):
        fred[sid].append(["1998-06-01", fred[sid][0][1]])
    v2 = dict(B.dxy_daily(fred))
    eur = 1.95583 / 1.80
    want2 = want * (eur / 1.10) ** -0.576
    assert abs(v2["1998-06-01"] - want2) < 1e-9


@test
def mark_monthly_fallback_and_quarterly_margins():
    fred = {"DEXUSEU": [], "DEXJPUS": [["1998-06-01", 140.0]], "DEXUSUK": [["1998-06-01", 1.27]], "DEXCAUS": [["1998-06-01", 1.33]],
            "DEXSDUS": [["1998-06-01", 10.1]], "DEXSZUS": [["1998-06-01", 0.85]], "EXGEUS": [["1998-06-01", 1.80]]}
    v = dict(B.dxy_daily(fred))
    want = 50.14348112 * (1.95583 / 1.80) ** -0.576 * 140.0 ** 0.136 * 1.27 ** -0.119 * 1.33 ** 0.091 * 10.1 ** 0.042 * 0.85 ** 0.036
    assert abs(v["1998-06-01"] - want) < 1e-9
    earn, members, shiller, spx, fred2 = world(3, 110)
    _, hist = B.build(earn, members, [], shiller, fred2, spx, "2026-12-19")
    ms, mg = hist["months"], hist["fields"]["margin"]
    q = ms.index("2010-01")
    assert mg[q] is not None and mg[q] == mg[q + 1] == mg[q + 2] and mg[q + 3] is not None


@test
def month_helpers():
    assert B.month_add("2026-12", 1) == "2027-01" and B.month_add("2026-01", -13) == "2024-12"
    assert B.months("2026-11", "2027-02") == ["2026-11", "2026-12", "2027-01", "2027-02"]
    assert B.month_end("2024-02") == "2024-02-29"
    assert B.yoy({"2025-06": 100.0, "2026-06": 110.0}, "2026-06") == 10.000000000000009 or abs(B.yoy({"2025-06": 100.0, "2026-06": 110.0}, "2026-06") - 10) < 1e-9


def world(seed=7, n_co=140):
    rnd = random.Random(seed)
    earn, members = {}, {}
    cycle = lambda i: math.sin(i / 6.0)  # noqa: E731
    for k in range(n_co):
        t = "C%03d" % k
        base, drift, noise = rnd.uniform(0.5, 3), rnd.uniform(-0.01, 0.04), rnd.uniform(0.02, 0.1)
        level = [base]
        for i in range(1, 128):
            level.append(max(-0.5, level[-1] * (1 + drift + 0.03 * cycle(i) + noise * rnd.gauss(0, 1))))
        earn[t] = quarters(1995, 128, lambda i, L=level: round(L[i], 3), rev_fn=lambda i, L=level: 1e9 * (1 + i * 0.01),
                           est_fn=lambda i, L=level: round(L[i] * 0.97, 3))
        members[t] = {"name": t, "sector": ["Technology", "Energy", "Healthcare"][k % 3], "mc": 1e9 * (k + 1)}
    shiller, spx, fred = [], [], {}
    px, e = 600.0, 35.0
    import datetime as dt
    for m in B.months("1988-01", "2026-11"):
        e *= 1 + 0.005 + 0.01 * math.sin(int(m[:4]) * 1.3 + int(m[5:]) / 6.0)
        px *= 1 + 0.006 + 0.04 * rnd.gauss(0, 1)
        shiller.append([m, px, px * 0.02, e if m <= "2026-08" else None])
    d0 = dt.date(1990, 1, 2)
    p = 300.0
    while d0 <= dt.date(2026, 12, 18):
        if d0.weekday() < 5:
            p *= math.exp(0.0003 + 0.011 * rnd.gauss(0, 1))
            spx.append([d0.isoformat(), p])
        d0 += dt.timedelta(days=1)
    for sid, v0 in (("DEXUSEU", 1.1), ("DEXJPUS", 120.0), ("DEXUSUK", 1.5), ("DEXCAUS", 1.3), ("DEXSDUS", 8.0),
                    ("DEXSZUS", 1.2), ("DEXGEUS", 1.7)):
        rows, v = [], v0
        for m in B.months("1990-01", "2026-12"):
            v *= math.exp(0.02 * rnd.gauss(0, 1))
            rows.append([m + "-15", v])
        fred[sid] = rows
    fred["DGS10"] = [[m + "-15", 4.0 + math.sin(int(m[:4]) / 3.0)] for m in B.months("1990-01", "2026-12")]
    fred["TB3MS"] = [[m + "-01", 2.0] for m in B.months("1990-01", "2026-12")]
    fred["CP"] = [["%d-%02d-01" % (y, q), 1000 + y] for y in range(1990, 2027) for q in (1, 4, 7, 10)]
    fred["GDP"] = [["%d-%02d-01" % (y, q), 10000 + 5 * y] for y in range(1990, 2027) for q in (1, 4, 7, 10)]
    return earn, members, shiller, spx, fred


@test
def build_publishes_every_part():
    earn, members, shiller, spx, fred = world()
    doc, hist = B.build(earn, members, [], shiller, fred, spx, "2026-12-19")
    c = doc["counts"]
    assert c["n"] == c["growing"] + c["flat"] + c["falling"] and c["n"] > 100, c
    assert doc["spx"]["t"] == "S&P 500" and doc["spx"]["g"] is not None
    ranks = [r["rank"] for r in doc["companies"]]
    assert ranks == list(range(1, len(ranks) + 1))
    first_falling = next(i for i, r in enumerate(doc["companies"]) if r.get("cls") == "falling")
    assert all(r.get("cls") in ("growing", "flat") for r in doc["companies"][:first_falling])   # leaders first
    assert {s["sector"] for s in doc["sectors"]} == {"Information Technology", "Energy", "Health Care"}
    meds = [s["med_g"] for s in doc["sectors"]]
    assert meds == sorted(meds, reverse=True)
    ms, f = hist["months"], hist["fields"]
    assert ms[0] == "1990-01" and ms[-1] == "2026-12"
    i96 = ms.index("1996-12")
    assert f["net"][i96] is not None and f["dxy"][i96] is not None and f["eps_yoy"][i96] is not None
    assert f["erp"][i96] is not None and f["margin"][ms.index("1996-01")] is not None
    assert set(hist["sectors"]) == {"Information Technology", "Energy", "Health Care"}
    assert len(doc["gauges"]) == 19 and doc["gauges"][0]["id"] == "net"
    for g in doc["gauges"]:
        if g["value"] is not None and g["year_ago"] is not None:
            assert abs(g["change"] - (g["value"] - g["year_ago"])) < 0.06, g
    assert "ago" in c and sum(c["ago"].values()) <= c["n"]
    co = [r for r in doc["companies"] if r.get("dg") is not None]
    assert co and all(abs(r["dg"] - max(-500, min(500, r["g"] - r["g_ago"]))) < 0.06 for r in co)
    assert all("med_g_ago" in s_ for s_ in doc["sectors"])


@test
def tests_are_walk_forward_and_labelled():
    earn, members, shiller, spx, fred = world(11)
    doc, _ = B.build(earn, members, [], shiller, fred, spx, "2026-12-19")
    rec = doc["record"]
    assert rec["buy_hold"]["train"]["months"] == 180            # 1996-01 .. 2010-12
    ids = [g["id"] for g in rec["gauges"]]
    assert ids == [g[0] for g in B.GAUGES]
    for g in rec["gauges"]:
        assert g["verdict"] in ("edge", "risk", "none")
        if g.get("p") is not None:
            assert g["p"] in next(x[5] for x in B.GAUGES if x[0] == g["id"])
            assert g["test"]["months"] > 150
    for h in ("h6", "h12"):
        dl = doc["dxy_lead"][h]
        assert dl["verdict"] in ("leads", "no lead") and dl["train"]["n"] > 100 and dl["test"]["n"] > 50


@test
def change_on_a_year_record():
    earn, members, shiller, spx, fred = world(5)
    doc, _ = B.build(earn, members, [], shiller, fred, spx, "2026-12-19")
    yr = doc["yoy_record"]
    assert [x["id"] for x in yr["items"]] == [x[0] for x in B.YOY_ITEMS]
    assert yr["buy_hold"]["train"]["months"] == 180
    for x in yr["items"]:
        assert x["verdict"] in ("edge", "risk", "none")
        assert x.get("marks", "none") in ("price and earnings", "price", "earnings", "reverts", "contrarian", "none")
        if x.get("train"):
            assert x["train"]["rule"]["months"] >= 120 and x["test"]["rule"]["months"] > 150, (x["id"], x["train"]["rule"]["months"])
    net = next(x for x in yr["items"] if x["id"] == "net")
    assert net["change"] is not None and net["unit"] == "pts"
    dx = next(x for x in yr["items"] if x["id"] == "dxy")
    assert dx["unit"] == "%" and dx["dir"] == -1
    # yoy_change: points vs percent
    vals = {"2000-01": 10.0, "2001-01": 12.0}
    assert B.yoy_change(vals, "pts") == {"2001-01": 2.0}
    assert abs(B.yoy_change(vals, "%")["2001-01"] - 20.0) < 1e-9


@test
def signal_kinds():
    ms = B.months("2000-01", "2001-12")
    hist = {"x": {m: float(i) for i, m in enumerate(ms)}}
    assert B.signal_series(hist, "x", "above", 5, ms)["2000-07"] is True
    assert B.signal_series(hist, "x", "below", 5, ms)["2000-07"] is False
    assert B.signal_series(hist, "x", "rising", 3, ms)["2000-07"] is True and "2000-02" not in B.signal_series(hist, "x", "rising", 3, ms)
    assert B.signal_series(hist, "x", "above_avg", 12, ms)["2001-06"] is True
    p = B.perf([0.01] * 30, [0.0] * 30)
    assert p["months"] == 30 and p["worst"] == 0.0 and p["cagr"] > 12


@test
def verdict_rules():
    bh = {"cagr": 12.0, "sharpe": 1.0, "worst": -20.0}
    assert B.verdict({"cagr": 11.0, "sharpe": 1.1, "worst": -15.0}, bh) == "edge"
    assert B.verdict({"cagr": 8.0, "sharpe": 0.95, "worst": -12.0}, bh) == "risk"
    assert B.verdict({"cagr": 8.0, "sharpe": 0.7, "worst": -12.0}, bh) == "none"
    assert B.verdict(None, bh) == "none"


if __name__ == "__main__":
    ok = 0
    for f in TESTS:
        try:
            f()
            ok += 1
        except Exception as e:  # noqa: BLE001
            import traceback
            print("FAIL", f.__name__, e)
            traceback.print_exc()
    print("%d tests passed of %d" % (ok, len(TESTS)))
    sys.exit(0 if ok == len(TESTS) else 1)
